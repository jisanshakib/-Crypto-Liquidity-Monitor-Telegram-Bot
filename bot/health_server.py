"""Ultra-fast, non-blocking async HTTP health check server for Render, Railway, and external cron monitors."""

from __future__ import annotations

import asyncio
import logging
import os
import time
from typing import Any, Callable, Optional

from bot.models import utc_now_iso
from bot.watchdog import HeartbeatCallback, WatchdogSupervisor

try:
    from aiohttp import web
except ImportError:  # pragma: no cover
    web = None  # type: ignore[assignment]

logger = logging.getLogger("bot.health_server")


class HealthServer:
    """Non-blocking aiohttp server serving GET/HEAD on `/health`, `/healthz`, and `/` (<50ms).

    Always reads strictly from in-memory cached state (`PeriodicHealthMonitor.latest_snapshot`,
    `WatchdogSupervisor.get_telemetry()`, and `db.get_pool_status()`), never executing blocking
    RPC or heavy DB queries on the HTTP request path.
    """

    def __init__(
        self,
        *,
        host: str,
        port: int,
        watchdog: WatchdogSupervisor,
        db: Any,
        rpc_health_fn: Optional[Callable[[], dict[str, Any]]] = None,
        ws_health_fn: Optional[Callable[[], dict[str, Any]]] = None,
        health_monitor: Optional[Any] = None,
    ) -> None:
        self._host = host
        self._port = port
        self._watchdog = watchdog
        self._db = db
        self._rpc_health_fn = rpc_health_fn
        self._ws_health_fn = ws_health_fn
        self._health_monitor = health_monitor
        self._runner: Optional[Any] = None
        self._bg_refresh_task: Optional[asyncio.Task[Any]] = None

    def _trigger_background_refresh_if_stale(self) -> None:
        """Kick off a non-blocking background snapshot refresh if cache is empty or stale."""
        if self._health_monitor is None:
            return
        if self._bg_refresh_task is not None and not self._bg_refresh_task.done():
            return

        snap = getattr(self._health_monitor, "latest_snapshot", None)
        last_mono = float(getattr(self._health_monitor, "_latest_snapshot_mono", 0.0))
        max_age = float(getattr(self._health_monitor, "_cache_max_age", 30.0))
        is_stale = snap is None or (time.monotonic() - last_mono) > max_age
        if not is_stale:
            return

        try:
            loop = asyncio.get_running_loop()
            self._bg_refresh_task = loop.create_task(
                self._health_monitor.run_check_once(evaluate_alerts=False),
                name="health_http_bg_refresh",
            )
        except RuntimeError:
            pass

    def build_health_payload_sync(self) -> dict[str, Any]:
        """Build lightweight health JSON purely from in-memory state (zero I/O, <5ms)."""
        wd = self._watchdog.get_telemetry()
        uptime_sec = round(float(wd.get("uptime_seconds", 0.0)), 1)
        workers_summary: dict[str, Any] = {
            name: {
                "status": info.get("status", "unknown"),
                "healthy": bool(info.get("healthy", False)),
                "hb_age_sec": info.get("heartbeat_age_seconds", 0.0),
                "restarts": info.get("restart_count", 0),
            }
            for name, info in (wd.get("workers") or {}).items()
        }

        pool_status = (
            self._db.get_pool_status()
            if hasattr(self._db, "get_pool_status")
            else {"connected": True, "size": 0, "idle": 0, "max_size": 0}
        )

        snap = (
            getattr(self._health_monitor, "latest_snapshot", None)
            if self._health_monitor is not None
            else None
        )

        if snap is not None:
            db_ok = bool(snap.database.ok)
            db_summary: dict[str, Any] = {
                "ok": db_ok,
                "latency_ms": snap.database.latency_ms,
                "pool": f"{snap.database.pool_size}/{snap.database.pool_max}",
            }
            raw_status = snap.overall_status
            status_label = "ok" if raw_status == "healthy" else raw_status
            chains_compact = {
                ck: {
                    "status": ch.status,
                    "rpc_ok": f"{ch.rpc_healthy}/{ch.rpc_total}",
                    "ws_ok": f"{ch.ws_healthy}/{ch.ws_total}",
                    "cursor": ch.latest_cursor_block,
                }
                for ck, ch in snap.chains.items()
            }
            return {
                "status": status_label,
                "service": "liquidity-radar-bot",
                "uptime_sec": uptime_sec,
                "uptime_seconds": uptime_sec,
                "checked_at": snap.checked_at,
                "timestamp": utc_now_iso(),
                "database_ok": db_ok,
                "db": db_summary,
                "watchlist": {
                    "active": snap.watchlist_active,
                    "total": snap.watchlist_total,
                },
                "wallets": {
                    "active": snap.wallets_active,
                    "total": snap.wallets_total,
                },
                "subscribers": {
                    "active": snap.subscribers_active,
                    "total": snap.subscribers_total,
                },
                "alerts": snap.alerts.to_dict(),
                "chains": chains_compact,
                "workers": workers_summary,
            }

        # Fallback before first periodic health check completes: pure in-memory pool + watchdog state
        db_connected = bool(pool_status.get("connected", False))
        overall_ok = (wd.get("overall_status") == "healthy") and db_connected
        return {
            "status": "ok" if overall_ok else "degraded",
            "service": "liquidity-radar-bot",
            "uptime_sec": uptime_sec,
            "uptime_seconds": uptime_sec,
            "checked_at": None,
            "timestamp": utc_now_iso(),
            "database_ok": db_connected,
            "db": {
                "ok": db_connected,
                "pool": f"{pool_status.get('size', 0)}/{pool_status.get('max_size', 0)}",
            },
            "workers": workers_summary,
        }

    async def build_health_payload(self) -> dict[str, Any]:
        """Non-blocking async wrapper returning cached health JSON in <5ms."""
        self._trigger_background_refresh_if_stale()
        return self.build_health_payload_sync()

    def create_web_app(self) -> Any:
        """Build aiohttp web.Application supporting GET and HEAD on `/health`, `/healthz`, and `/`."""
        if web is None:
            raise RuntimeError("aiohttp is required to run the HTTP health server")

        app = web.Application()
        no_cache_headers = {"Cache-Control": "no-store, no-cache, must-revalidate"}

        async def _handle_head(_request: Any) -> Any:
            # Zero-body instant 200 OK for cron-job.org / UptimeRobot HEAD pings
            self._trigger_background_refresh_if_stale()
            return web.Response(
                status=200,
                headers={**no_cache_headers, "Content-Type": "application/json"},
            )

        async def _handle_root(_request: Any) -> Any:
            return web.json_response(
                {
                    "status": "ok",
                    "service": "liquidity-radar-bot",
                    "uptime_sec": round(self._watchdog.uptime_seconds, 1),
                    "health": "/health",
                },
                status=200,
                headers=no_cache_headers,
            )

        async def _handle_health(_request: Any) -> Any:
            payload = await self.build_health_payload()
            # Always return HTTP 200 immediately so Render / cron-job.org / UptimeRobot
            # never time out or kill the container while reporting detailed JSON telemetry.
            return web.json_response(payload, status=200, headers=no_cache_headers)

        app.router.add_route("GET", "/", _handle_root)
        app.router.add_route("HEAD", "/", _handle_head)
        app.router.add_route("GET", "/health", _handle_health)
        app.router.add_route("HEAD", "/health", _handle_head)
        app.router.add_route("GET", "/healthz", _handle_health)
        app.router.add_route("HEAD", "/healthz", _handle_head)
        return app

    async def run(self, heartbeat: HeartbeatCallback) -> None:
        """Supervised worker entry point binding cleanly to `0.0.0.0:$PORT`."""
        if web is None:
            raise RuntimeError("aiohttp is required to run the HTTP health server")

        web_conc = os.getenv("WEB_CONCURRENCY", "1").strip()
        if web_conc.isdigit() and int(web_conc) > 1:
            logger.warning(
                "WEB_CONCURRENCY > 1 detected; set WEB_CONCURRENCY=1 on Render to avoid port/polling conflicts",
                extra={"ctx": {"WEB_CONCURRENCY": web_conc}},
            )

        app = self.create_web_app()
        runner = web.AppRunner(app, access_log=None)
        await runner.setup()
        site = web.TCPSite(
            runner,
            host=self._host,
            port=self._port,
            reuse_address=True,
        )
        await site.start()
        self._runner = runner

        logger.info(
            "HTTP health server listening",
            extra={
                "ctx": {
                    "host": self._host,
                    "port": self._port,
                    "routes": ["GET/HEAD /", "GET/HEAD /health", "GET/HEAD /healthz"],
                }
            },
        )
        heartbeat("running", None)

        try:
            while True:
                heartbeat("running", None)
                await asyncio.sleep(15.0)
        finally:
            if self._bg_refresh_task is not None and not self._bg_refresh_task.done():
                self._bg_refresh_task.cancel()
                try:
                    await self._bg_refresh_task
                except asyncio.CancelledError:
                    pass
                self._bg_refresh_task = None
            await runner.cleanup()
            self._runner = None
            logger.info("HTTP health server stopped")

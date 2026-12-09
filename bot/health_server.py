"""Lightweight async HTTP health check server for Railway and external uptime monitors."""

from __future__ import annotations

import asyncio
import logging
from typing import Any, Callable, Optional

from bot.models import utc_now_iso
from bot.watchdog import HeartbeatCallback, WatchdogSupervisor

try:
    from aiohttp import web
except ImportError:  # pragma: no cover
    web = None  # type: ignore[assignment]

logger = logging.getLogger("bot.health_server")


class HealthServer:
    """Async aiohttp server exposing GET /health and GET / on Railway's $PORT."""

    def __init__(
        self,
        *,
        host: str,
        port: int,
        watchdog: WatchdogSupervisor,
        db: Any,
        rpc_health_fn: Optional[Callable[[], dict[str, Any]]] = None,
    ) -> None:
        self._host = host
        self._port = port
        self._watchdog = watchdog
        self._db = db
        self._rpc_health_fn = rpc_health_fn
        self._runner: Optional[Any] = None

    async def build_health_payload(self) -> dict[str, Any]:
        """Collect complete runtime health telemetry as a JSON-serializable dict."""
        telemetry = self._watchdog.get_telemetry()

        db_ok = False
        total_tokens = 0
        active_tokens = 0
        total_wallets = 0
        active_wallets = 0
        active_users = 0
        total_users = 0
        try:
            tokens = await self._db.list_watched_tokens()
            wallets = await self._db.list_watched_wallets()
            active_users, total_users = await self._db.count_bot_users()
            db_ok = True
            total_tokens = len(tokens)
            active_tokens = sum(1 for t in tokens if t.is_active)
            total_wallets = len(wallets)
            active_wallets = sum(1 for w in wallets if w.is_active)
        except Exception as exc:
            logger.debug("Health check DB query failed", extra={"ctx": {"error": str(exc)}})

        overall = telemetry["overall_status"]
        if not db_ok:
            overall = "degraded"

        payload: dict[str, Any] = {
            "status": overall,
            "service": "liquidity-radar-bot",
            "timestamp": utc_now_iso(),
            "uptime_seconds": telemetry["uptime_seconds"],
            "started_at": telemetry["started_at"],
            "database_ok": db_ok,
            "watchlist": {
                "total": total_tokens,
                "active": active_tokens,
            },
            "wallets": {
                "total": total_wallets,
                "active": active_wallets,
            },
            "subscribers": {
                "active": active_users,
                "total": total_users,
            },
            "workers": telemetry["workers"],
        }
        if self._rpc_health_fn is not None:
            payload["rpc_health"] = self._rpc_health_fn()
        return payload

    def create_web_app(self) -> Any:
        """Build the aiohttp web.Application with /health and / routes."""
        if web is None:
            raise RuntimeError("aiohttp is required to run the HTTP health server")

        app = web.Application()

        async def _handle_root(_request: Any) -> Any:
            return web.json_response(
                {
                    "ok": True,
                    "service": "liquidity-radar-bot",
                    "uptime_seconds": self._watchdog.uptime_seconds,
                    "health": "/health",
                },
                status=200,
            )

        async def _handle_health(_request: Any) -> Any:
            payload = await self.build_health_payload()
            # Always return HTTP 200 so Railway / external cron keeps the container alive
            # while exposing rich degraded/healthy status in the JSON body.
            return web.json_response(payload, status=200)

        app.router.add_get("/", _handle_root)
        app.router.add_get("/health", _handle_health)
        return app

    async def run(self, heartbeat: HeartbeatCallback) -> None:
        """Supervised worker entry point for the HTTP health server."""
        if web is None:
            raise RuntimeError("aiohttp is required to run the HTTP health server")

        app = self.create_web_app()
        runner = web.AppRunner(app, access_log=None)
        await runner.setup()
        site = web.TCPSite(runner, host=self._host, port=self._port)
        await site.start()
        self._runner = runner

        logger.info(
            "HTTP health server listening",
            extra={"ctx": {"host": self._host, "port": self._port, "endpoint": "/health"}},
        )
        heartbeat("running", None)

        try:
            while True:
                heartbeat("running", None)
                await asyncio.sleep(15.0)
        finally:
            await runner.cleanup()
            self._runner = None
            logger.info("HTTP health server stopped")

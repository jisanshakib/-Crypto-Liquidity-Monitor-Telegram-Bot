"""Self-healing async Watchdog / Supervisor with heartbeat tracking and exponential backoff."""

from __future__ import annotations

import asyncio
import html
import logging
import random
import time
from dataclasses import dataclass, field
from typing import Any, Awaitable, Callable, Optional

from bot.models import WorkerHeartbeat, utc_now_iso

logger = logging.getLogger("bot.watchdog")

HeartbeatCallback = Callable[[str, Optional[str]], None]
WorkerFactory = Callable[[HeartbeatCallback], Awaitable[None]]
OwnerAlertCallback = Callable[[str], Awaitable[bool]]


@dataclass
class _ManagedWorker:
    name: str
    factory: WorkerFactory
    heartbeat_timeout: float
    task: Optional[asyncio.Task[Any]] = None
    status: str = "starting"
    last_heartbeat_mono: float = field(default_factory=time.monotonic)
    last_heartbeat_iso: str = field(default_factory=utc_now_iso)
    started_at_mono: float = field(default_factory=time.monotonic)
    restart_count: int = 0
    consecutive_failures: int = 0
    last_error: Optional[str] = None
    next_restart_at: float = 0.0
    degraded_since_mono: Optional[float] = None
    last_owner_alert_mono: float = 0.0
    alerted_degraded: bool = False

    def to_heartbeat(self) -> WorkerHeartbeat:
        return WorkerHeartbeat(
            worker_name=self.name,
            status=self.status,
            last_heartbeat=self.last_heartbeat_iso,
            restart_count=self.restart_count,
            last_error=self.last_error,
        )


class WatchdogSupervisor:
    """Supervises critical background workers and auto-recovers stalled or failed tasks."""

    def __init__(
        self,
        *,
        db: Any,
        check_interval_seconds: float = 10.0,
        default_heartbeat_timeout_seconds: float = 90.0,
        persist_interval_seconds: float = 20.0,
        base_backoff_seconds: float = 2.0,
        max_backoff_seconds: float = 120.0,
        owner_alert_callback: Optional[OwnerAlertCallback] = None,
        enable_owner_alerts: bool = False,
        degraded_alert_threshold_seconds: float = 120.0,
        owner_alert_cooldown_seconds: float = 600.0,
    ) -> None:
        self._db = db
        self._check_interval = check_interval_seconds
        self._default_timeout = default_heartbeat_timeout_seconds
        self._persist_interval = persist_interval_seconds
        self._base_backoff = base_backoff_seconds
        self._max_backoff = max_backoff_seconds
        self._owner_alert_callback = owner_alert_callback
        self._enable_owner_alerts = bool(enable_owner_alerts)
        self._degraded_alert_threshold = float(degraded_alert_threshold_seconds)
        self._owner_alert_cooldown = float(owner_alert_cooldown_seconds)

        self._workers: dict[str, _ManagedWorker] = {}
        self._stopping = False
        self._started_at_mono = time.monotonic()
        self._started_at_iso = utc_now_iso()
        self._last_persist_mono = 0.0
        self._supervisor_task: Optional[asyncio.Task[Any]] = None

    def set_owner_alert_callback(self, cb: OwnerAlertCallback) -> None:
        self._owner_alert_callback = cb

    @property
    def uptime_seconds(self) -> float:
        return round(time.monotonic() - self._started_at_mono, 2)

    @property
    def started_at(self) -> str:
        return self._started_at_iso

    def register_worker(
        self,
        name: str,
        factory: WorkerFactory,
        *,
        heartbeat_timeout_seconds: Optional[float] = None,
    ) -> None:
        """Register a critical background worker to be launched and supervised."""
        timeout = (
            heartbeat_timeout_seconds
            if heartbeat_timeout_seconds is not None
            else self._default_timeout
        )
        self._workers[name] = _ManagedWorker(
            name=name,
            factory=factory,
            heartbeat_timeout=timeout,
        )

    def _make_heartbeat_cb(self, worker: _ManagedWorker) -> HeartbeatCallback:
        def _pulse(status: str = "running", error: Optional[str] = None) -> None:
            now = time.monotonic()
            worker.last_heartbeat_mono = now
            worker.last_heartbeat_iso = utc_now_iso()
            worker.status = status
            if error is not None:
                worker.last_error = error[:300]
            elif status == "running":
                worker.last_error = None
            if status == "degraded":
                if worker.degraded_since_mono is None:
                    worker.degraded_since_mono = now
            elif status == "running":
                worker.degraded_since_mono = None

        return _pulse

    async def _maybe_notify_owner(self, worker: _ManagedWorker, *, recovered: bool = False) -> None:
        """Record Watchdog degradation/recovery in structured logs; Telegram Owner alerts muted by default."""
        now = time.monotonic()
        if recovered:
            if not worker.alerted_degraded:
                return
            worker.alerted_degraded = False
            logger.info(
                "Watchdog worker recovered",
                extra={
                    "ctx": {
                        "worker": worker.name,
                        "restart_count": worker.restart_count,
                    }
                },
            )
            if not self._enable_owner_alerts or self._owner_alert_callback is None:
                return
            msg = (
                f"✅ <b>Watchdog Recovery</b>\n"
                f"Worker <code>{html.escape(worker.name)}</code> is healthy again "
                f"(total restarts: {worker.restart_count})."
            )
            try:
                await self._owner_alert_callback(msg)
            except Exception:
                pass
            return

        if (
            worker.last_owner_alert_mono > 0.0
            and (now - worker.last_owner_alert_mono) < self._owner_alert_cooldown
        ):
            return
        worker.last_owner_alert_mono = now
        worker.alerted_degraded = True
        logger.warning(
            "Watchdog worker degraded; auto-recovery active",
            extra={
                "ctx": {
                    "worker": worker.name,
                    "status": worker.status,
                    "restart_count": worker.restart_count,
                    "last_error": (worker.last_error or "Stalled or repeated restarts")[:180],
                }
            },
        )
        if not self._enable_owner_alerts or self._owner_alert_callback is None:
            return
        err_line = html.escape((worker.last_error or "Stalled or repeated restarts")[:180])
        msg = (
            f"⚠️ <b>Watchdog Worker Alert</b>\n"
            f"Worker: <code>{html.escape(worker.name)}</code>\n"
            f"Status: <b>{html.escape(worker.status.upper())}</b> (restarts={worker.restart_count})\n"
            f"Detail: <i>{err_line}</i>\n"
            f"Auto-recovery is active."
        )
        try:
            await self._owner_alert_callback(msg)
        except Exception as exc:
            logger.debug("Failed to deliver Owner Watchdog alert", extra={"ctx": {"error": str(exc)}})

    def _spawn_worker(self, worker: _ManagedWorker) -> None:
        now = time.monotonic()
        worker.status = "starting"
        worker.started_at_mono = now
        worker.last_heartbeat_mono = now
        worker.last_heartbeat_iso = utc_now_iso()
        worker.next_restart_at = 0.0
        cb = self._make_heartbeat_cb(worker)

        async def _runner() -> None:
            await worker.factory(cb)

        worker.task = asyncio.create_task(_runner(), name=f"worker:{worker.name}")
        logger.info("Spawned supervised worker", extra={"ctx": {"worker": worker.name}})

    def _schedule_restart(self, worker: _ManagedWorker, reason: str) -> None:
        worker.restart_count += 1
        worker.consecutive_failures += 1
        worker.last_error = reason[:300]
        worker.status = "restarting"

        delay = min(
            self._base_backoff * (2 ** min(worker.consecutive_failures - 1, 8)),
            self._max_backoff,
        )
        jitter = random.uniform(0.0, min(1.0, delay * 0.2))
        worker.next_restart_at = time.monotonic() + delay + jitter

        logger.warning(
            "Worker scheduled for self-healing restart",
            extra={
                "ctx": {
                    "worker": worker.name,
                    "restart_count": worker.restart_count,
                    "delay_sec": round(delay + jitter, 2),
                    "reason": worker.last_error,
                }
            },
        )

    async def start(self) -> None:
        """Start all registered workers and launch the supervisor monitoring loop."""
        self._stopping = False
        for worker in self._workers.values():
            self._spawn_worker(worker)
        await self._persist_heartbeats()
        self._supervisor_task = asyncio.create_task(
            self._supervise_loop(), name="watchdog_supervisor"
        )

    async def _supervise_once(self) -> None:
        now = time.monotonic()

        for worker in self._workers.values():
            if self._stopping:
                break

            # Handle delayed restart backoff
            if worker.task is None or worker.task.done():
                if worker.next_restart_at > 0:
                    if now >= worker.next_restart_at:
                        self._spawn_worker(worker)
                    continue

                # Task finished or crashed unexpectedly
                reason = "Worker exited unexpectedly"
                if worker.task is not None:
                    if worker.task.cancelled():
                        reason = "Worker task was cancelled unexpectedly"
                    else:
                        exc = worker.task.exception()
                        if exc is not None:
                            reason = f"{type(exc).__name__}: {exc}"
                self._schedule_restart(worker, reason)
                if worker.consecutive_failures >= 2:
                    await self._maybe_notify_owner(worker, recovered=False)
                continue

            # Worker is currently running: check heartbeat freshness
            age = now - worker.last_heartbeat_mono
            if age > worker.heartbeat_timeout:
                worker.status = "stalled"
                reason = f"Heartbeat stalled for {round(age, 1)}s (timeout {worker.heartbeat_timeout}s)"
                logger.error(
                    "Stalled worker detected; cancelling for restart",
                    extra={"ctx": {"worker": worker.name, "age_sec": round(age, 1)}},
                )
                worker.task.cancel()
                try:
                    await asyncio.wait_for(worker.task, timeout=5.0)
                except (asyncio.CancelledError, asyncio.TimeoutError, Exception):
                    pass
                worker.task = None
                self._schedule_restart(worker, reason)
                await self._maybe_notify_owner(worker, recovered=False)
                continue

            # Alert Owner if a worker remains continuously degraded beyond threshold
            if (
                worker.status == "degraded"
                and worker.degraded_since_mono is not None
                and (now - worker.degraded_since_mono) >= self._degraded_alert_threshold
            ):
                await self._maybe_notify_owner(worker, recovered=False)

            # Notify recovery & reset backoff streak once healthy
            if worker.status == "running":
                if worker.alerted_degraded:
                    await self._maybe_notify_owner(worker, recovered=True)
                if worker.consecutive_failures > 0 and (now - worker.started_at_mono) >= 300.0:
                    worker.consecutive_failures = 0

        if now - self._last_persist_mono >= self._persist_interval:
            await self._persist_heartbeats()

    async def _supervise_loop(self) -> None:
        try:
            while not self._stopping:
                await asyncio.sleep(self._check_interval)
                if self._stopping:
                    break
                try:
                    await self._supervise_once()
                except Exception as exc:
                    logger.error(
                        "Watchdog supervisor iteration error",
                        extra={"ctx": {"error": str(exc)}},
                    )
        except asyncio.CancelledError:
            pass

    async def _persist_heartbeats(self) -> None:
        self._last_persist_mono = time.monotonic()
        if self._db is None:
            return
        for worker in self._workers.values():
            try:
                await self._db.upsert_worker_heartbeat(worker.to_heartbeat())
            except Exception as exc:
                logger.debug(
                    "Failed to persist worker heartbeat to Supabase",
                    extra={"ctx": {"worker": worker.name, "error": str(exc)}},
                )

    async def stop_all(self) -> None:
        """Gracefully cancel supervisor and every managed worker."""
        self._stopping = True
        if self._supervisor_task is not None and not self._supervisor_task.done():
            self._supervisor_task.cancel()
            try:
                await self._supervisor_task
            except asyncio.CancelledError:
                pass

        tasks: list[asyncio.Task[Any]] = []
        for worker in self._workers.values():
            worker.status = "stopped"
            if worker.task is not None and not worker.task.done():
                worker.task.cancel()
                tasks.append(worker.task)

        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)

        await self._persist_heartbeats()
        logger.info("All supervised workers stopped cleanly")

    def get_telemetry(self) -> dict[str, Any]:
        """Return live worker health telemetry for `/health` and Telegram status views."""
        now = time.monotonic()
        workers_dict: dict[str, Any] = {}
        overall_healthy = True

        for name, worker in self._workers.items():
            age = round(max(0.0, now - worker.last_heartbeat_mono), 1)
            is_ok = worker.status in ("running", "starting") and age <= worker.heartbeat_timeout
            if not is_ok:
                overall_healthy = False
            workers_dict[name] = {
                "status": worker.status,
                "healthy": is_ok,
                "last_heartbeat": worker.last_heartbeat_iso,
                "heartbeat_age_seconds": age,
                "restart_count": worker.restart_count,
                "last_error": worker.last_error,
            }

        return {
            "overall_status": "healthy" if overall_healthy else "degraded",
            "uptime_seconds": self.uptime_seconds,
            "started_at": self.started_at,
            "worker_count": len(workers_dict),
            "workers": workers_dict,
        }

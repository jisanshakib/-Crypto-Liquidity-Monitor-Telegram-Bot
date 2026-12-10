"""Crisp, timeout-bounded Periodic Health Check & System Diagnostics engine."""

from __future__ import annotations

import asyncio
import html
import logging
import time
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Awaitable, Callable, Optional

from bot.models import ChainConfig, utc_now_iso
from bot.watchdog import HeartbeatCallback, WatchdogSupervisor

logger = logging.getLogger("bot.health_monitor")

OwnerAlertCallback = Callable[[str], Awaitable[bool]]
DictProvider = Callable[[], dict[str, Any]]


def _esc(val: Any) -> str:
    return html.escape(str(val or ""), quote=False)


def _iso_age_seconds(iso_str: Optional[str]) -> Optional[float]:
    if not iso_str:
        return None
    try:
        dt = datetime.fromisoformat(iso_str.replace("Z", "+00:00"))
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return round(max(0.0, (datetime.now(timezone.utc) - dt).total_seconds()), 1)
    except Exception:
        return None


@dataclass
class DatabaseHealth:
    ok: bool = False
    latency_ms: float = 0.0
    pool_size: int = 0
    pool_idle: int = 0
    pool_max: int = 0
    error: Optional[str] = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "ok": self.ok,
            "latency_ms": self.latency_ms,
            "pool": {
                "size": self.pool_size,
                "idle": self.pool_idle,
                "max_size": self.pool_max,
            },
            "error": self.error,
        }


@dataclass
class ChainHealth:
    chain: str
    name: str
    status: str  # "healthy" | "idle" | "degraded" | "down"
    active_tokens: int = 0
    active_wallets: int = 0
    rpc_healthy: int = 0
    rpc_cooling: int = 0
    rpc_total: int = 0
    fastest_rpc_ms: Optional[float] = None
    ws_healthy: int = 0
    ws_cooling: int = 0
    ws_total: int = 0
    tokens_block: int = 0
    wallets_block: int = 0
    latest_cursor_block: int = 0
    cursor_age_seconds: Optional[float] = None
    issue: Optional[str] = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "chain": self.chain,
            "name": self.name,
            "status": self.status,
            "active_tokens": self.active_tokens,
            "active_wallets": self.active_wallets,
            "rpc": {
                "healthy": self.rpc_healthy,
                "cooling_down": self.rpc_cooling,
                "total": self.rpc_total,
                "fastest_ema_ms": self.fastest_rpc_ms,
            },
            "ws": {
                "healthy": self.ws_healthy,
                "cooling_down": self.ws_cooling,
                "total": self.ws_total,
            },
            "cursor": {
                "tokens_block": self.tokens_block,
                "wallets_block": self.wallets_block,
                "latest_block": self.latest_cursor_block,
                "age_seconds": self.cursor_age_seconds,
            },
            "issue": self.issue,
        }


@dataclass
class AlertDeliveryHealth:
    status: str = "healthy"  # "healthy" | "degraded"
    queue_depth: int = 0
    total_delivered: int = 0
    total_failed: int = 0
    rate_limit_hits: int = 0
    consecutive_failures: int = 0
    last_delivery_at: Optional[str] = None
    last_error: Optional[str] = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "status": self.status,
            "queue_depth": self.queue_depth,
            "total_delivered": self.total_delivered,
            "total_failed": self.total_failed,
            "rate_limit_hits": self.rate_limit_hits,
            "consecutive_failures": self.consecutive_failures,
            "last_delivery_at": self.last_delivery_at,
            "last_error": self.last_error,
        }


@dataclass
class HealthSnapshot:
    """Complete point-in-time operational health snapshot."""

    overall_status: str  # "healthy" | "degraded" | "critical"
    checked_at: str
    check_duration_ms: float
    uptime_seconds: float
    started_at: str
    database: DatabaseHealth
    chains: dict[str, ChainHealth] = field(default_factory=dict)
    workers: dict[str, dict[str, Any]] = field(default_factory=dict)
    alerts: AlertDeliveryHealth = field(default_factory=AlertDeliveryHealth)
    watchlist_total: int = 0
    watchlist_active: int = 0
    wallets_total: int = 0
    wallets_active: int = 0
    subscribers_active: int = 0
    subscribers_total: int = 0
    rpc_health: dict[str, Any] = field(default_factory=dict)
    ws_health: dict[str, Any] = field(default_factory=dict)
    degraded_components: list[str] = field(default_factory=list)
    timed_out: bool = False

    def to_http_payload(self) -> dict[str, Any]:
        """Serialize to a clean, backwards-compatible JSON payload for `GET /health`."""
        return {
            "status": self.overall_status,
            "service": "liquidity-radar-bot",
            "timestamp": utc_now_iso(),
            "checked_at": self.checked_at,
            "check_duration_ms": self.check_duration_ms,
            "timed_out": self.timed_out,
            "uptime_seconds": self.uptime_seconds,
            "started_at": self.started_at,
            "database_ok": self.database.ok,
            "database": self.database.to_dict(),
            "watchlist": {
                "total": self.watchlist_total,
                "active": self.watchlist_active,
            },
            "wallets": {
                "total": self.wallets_total,
                "active": self.wallets_active,
            },
            "subscribers": {
                "active": self.subscribers_active,
                "total": self.subscribers_total,
            },
            "alerts": self.alerts.to_dict(),
            "chains": {ck: ch.to_dict() for ck, ch in self.chains.items()},
            "workers": self.workers,
            "degraded_components": list(self.degraded_components),
            "rpc_health": self.rpc_health,
            "ws_health": self.ws_health,
        }


def format_system_health_html(snap: HealthSnapshot) -> str:
    """Format a crisp, scannable System Health snapshot for Telegram `🩺 System Health`."""
    if snap.overall_status == "healthy":
        badge = "🟢 HEALTHY"
    elif snap.overall_status == "critical":
        badge = "🔴 CRITICAL"
    else:
        badge = "🟡 DEGRADED"

    uptime_min = round(snap.uptime_seconds / 60.0, 1)
    checked_short = snap.checked_at[:19].replace("T", " ") + " UTC" if snap.checked_at else "N/A"

    db = snap.database
    db_icon = "🟢" if db.ok else "🔴"
    db_line = (
        f"{db_icon} <b>PostgreSQL:</b> {'Connected' if db.ok else 'Unreachable'} "
        f"({db.latency_ms:.0f}ms · pool {db.pool_size}/{db.pool_max})"
    )
    if db.error:
        db_line += f"\n   └ <i>{_esc(db.error[:70])}</i>"

    al = snap.alerts
    al_icon = "🟢" if al.status == "healthy" else "🟡"
    al_line = (
        f"{al_icon} <b>Alerts:</b> queue={al.queue_depth} · "
        f"sent={al.total_delivered} · 429s={al.rate_limit_hits}"
    )
    if al.last_error and al.status != "healthy":
        al_line += f"\n   └ <i>{_esc(al.last_error[:60])}</i>"

    lines = [
        "🩺 <b>System Health &amp; Diagnostics</b>",
        "━━━━━━━━━━━━━━━━━━",
        f"📡 <b>Status:</b> {badge}  ·  ⏱️ <b>Uptime:</b> {uptime_min}m",
        f"🕒 <b>Last Check:</b> <code>{_esc(checked_short)}</code> ({snap.check_duration_ms:.0f}ms)",
        db_line,
        al_line,
        f"📋 <b>Tracked:</b> {snap.watchlist_active}/{snap.watchlist_total} tokens · "
        f"{snap.wallets_active}/{snap.wallets_total} wallets · "
        f"{snap.subscribers_active}/{snap.subscribers_total} users",
    ]

    if snap.chains:
        lines.append("")
        lines.append("<b>⛓️ Chains, Endpoints &amp; Cursors:</b>")
        for ch in snap.chains.values():
            c_icon = {
                "healthy": "🟢",
                "idle": "⚪",
                "degraded": "🟡",
                "down": "🔴",
            }.get(ch.status, "🟡")
            fast_str = f"{ch.fastest_rpc_ms:.0f}ms" if ch.fastest_rpc_ms is not None else "—"
            cool_rpc = f" ({ch.rpc_cooling} cool)" if ch.rpc_cooling else ""
            cool_ws = f" ({ch.ws_cooling} cool)" if ch.ws_cooling else ""
            if ch.latest_cursor_block > 0:
                age_part = f", {int(ch.cursor_age_seconds)}s ago" if ch.cursor_age_seconds is not None else ""
                blk_str = f"#{ch.latest_cursor_block:,}{age_part}"
            else:
                blk_str = "idle"
            lines.append(
                f"{c_icon} <b>{_esc(ch.name)}</b>: "
                f"RPC {ch.rpc_healthy}/{ch.rpc_total}{cool_rpc} [{fast_str}] · "
                f"WS {ch.ws_healthy}/{ch.ws_total}{cool_ws} · <code>{blk_str}</code>"
            )
            if ch.issue:
                lines.append(f"   └ <i>{_esc(ch.issue[:70])}</i>")

    if snap.workers:
        lines.append("")
        lines.append("<b>🤖 Supervised Workers:</b>")
        for name, info in sorted(snap.workers.items()):
            w_icon = "🟢" if info.get("healthy") else "🔴"
            err = f" · <i>{_esc(str(info['last_error'])[:42])}</i>" if info.get("last_error") else ""
            lines.append(
                f"{w_icon} <code>{_esc(name)}</code>: {_esc(info.get('status', 'unknown'))} "
                f"(hb {info.get('heartbeat_age_seconds', 0)}s, r={info.get('restart_count', 0)}){err}"
            )

    if snap.timed_out:
        lines.append("")
        lines.append("⚠️ <i>Health cycle hit timeout ceiling; partial probe results shown.</i>")

    return "\n".join(lines)


class PeriodicHealthMonitor:
    """Non-blocking, timeout-bounded Cron Health Monitor with zero-false-alarm alerting."""

    def __init__(
        self,
        *,
        chains: dict[str, ChainConfig],
        db: Any,
        watchdog: WatchdogSupervisor,
        rpc_health_fn: Optional[DictProvider] = None,
        ws_health_fn: Optional[DictProvider] = None,
        alert_telemetry_fn: Optional[DictProvider] = None,
        owner_alert_callback: Optional[OwnerAlertCallback] = None,
        enable_owner_alerts: bool = False,
        interval_seconds: float = 60.0,
        per_probe_timeout_seconds: float = 3.0,
        cycle_timeout_seconds: float = 8.0,
        consecutive_failure_threshold: int = 2,
        alert_cooldown_seconds: float = 600.0,
        cache_max_age_seconds: float = 30.0,
    ) -> None:
        self._chains = chains
        self._db = db
        self._watchdog = watchdog
        self._rpc_health_fn = rpc_health_fn
        self._ws_health_fn = ws_health_fn
        self._alert_telemetry_fn = alert_telemetry_fn
        self._owner_alert_callback = owner_alert_callback
        self._enable_owner_alerts = bool(enable_owner_alerts)

        self._interval = max(5.0, float(interval_seconds))
        self._probe_timeout = max(0.2, float(per_probe_timeout_seconds))
        self._cycle_timeout = max(self._probe_timeout, float(cycle_timeout_seconds))
        self._failure_threshold = max(1, int(consecutive_failure_threshold))
        self._alert_cooldown = max(1.0, float(alert_cooldown_seconds))
        self._cache_max_age = max(1.0, float(cache_max_age_seconds))

        self._latest_snapshot: Optional[HealthSnapshot] = None
        self._latest_snapshot_mono: float = 0.0
        self._check_lock = asyncio.Lock()

        # Zero-false-alarm state per component key
        self._failure_streaks: dict[str, int] = {}
        self._alerted_components: dict[str, str] = {}  # component_key -> last alert reason
        self._last_alert_mono: dict[str, float] = {}

    def set_owner_alert_callback(self, cb: OwnerAlertCallback) -> None:
        self._owner_alert_callback = cb

    def set_alert_telemetry_fn(self, fn: DictProvider) -> None:
        self._alert_telemetry_fn = fn

    @property
    def latest_snapshot(self) -> Optional[HealthSnapshot]:
        return self._latest_snapshot

    async def get_snapshot(self, *, force_refresh: bool = False) -> HealthSnapshot:
        """Return a fresh cached snapshot instantaneously or run a bounded check."""
        now = time.monotonic()
        if (
            not force_refresh
            and self._latest_snapshot is not None
            and (now - self._latest_snapshot_mono) <= self._cache_max_age
        ):
            return self._latest_snapshot
        return await self.run_check_once(evaluate_alerts=False)

    async def _probe_database(self) -> DatabaseHealth:
        started = time.monotonic()
        pool_info = (
            self._db.get_pool_status()
            if hasattr(self._db, "get_pool_status")
            else {"size": 0, "idle": 0, "max_size": 0}
        )
        try:
            ok = await asyncio.wait_for(self._db.ping(), timeout=self._probe_timeout)
            latency_ms = round((time.monotonic() - started) * 1000.0, 1)
            return DatabaseHealth(
                ok=bool(ok),
                latency_ms=latency_ms,
                pool_size=int(pool_info.get("size", 0)),
                pool_idle=int(pool_info.get("idle", 0)),
                pool_max=int(pool_info.get("max_size", 0)),
                error=None if ok else "Database ping returned False",
            )
        except asyncio.TimeoutError:
            latency_ms = round((time.monotonic() - started) * 1000.0, 1)
            return DatabaseHealth(
                ok=False,
                latency_ms=latency_ms,
                pool_size=int(pool_info.get("size", 0)),
                pool_idle=int(pool_info.get("idle", 0)),
                pool_max=int(pool_info.get("max_size", 0)),
                error=f"DB ping timed out after {self._probe_timeout:.1f}s",
            )
        except Exception as exc:
            latency_ms = round((time.monotonic() - started) * 1000.0, 1)
            return DatabaseHealth(
                ok=False,
                latency_ms=latency_ms,
                pool_size=int(pool_info.get("size", 0)),
                pool_idle=int(pool_info.get("idle", 0)),
                pool_max=int(pool_info.get("max_size", 0)),
                error=str(exc)[:140],
            )

    async def _probe_inventory_and_cursors(
        self,
    ) -> tuple[list[Any], list[Any], tuple[int, int], dict[tuple[str, str], dict[str, Any]]]:
        async def _safe(coro: Awaitable[Any], default: Any) -> Any:
            try:
                return await asyncio.wait_for(coro, timeout=self._probe_timeout)
            except Exception:
                return default

        cursor_coro = (
            self._db.list_chain_cursor_details()
            if hasattr(self._db, "list_chain_cursor_details")
            else self._db.list_chain_cursors()
        )
        tokens, wallets, user_counts, raw_cursors = await asyncio.gather(
            _safe(self._db.list_watched_tokens(), []),
            _safe(self._db.list_watched_wallets(), []),
            _safe(self._db.count_bot_users(), (0, 0)),
            _safe(cursor_coro, {}),
        )
        # Normalize cursor details even if mock DB only returns int blocks
        cursor_details: dict[tuple[str, str], dict[str, Any]] = {}
        for k, v in (raw_cursors or {}).items():
            if isinstance(v, dict):
                cursor_details[k] = v
            else:
                cursor_details[k] = {"last_block": int(v or 0), "updated_at": None}
        return tokens, wallets, user_counts, cursor_details

    def _evaluate_chain(
        self,
        ck: str,
        chain: ChainConfig,
        *,
        tokens: list[Any],
        wallets: list[Any],
        cursor_details: dict[tuple[str, str], dict[str, Any]],
        rpc_health: dict[str, Any],
        ws_health: dict[str, Any],
        workers: dict[str, dict[str, Any]],
    ) -> ChainHealth:
        """Compute isolated operational health for a single EVM chain without false alarms."""
        active_toks = sum(1 for t in tokens if t.chain.lower() == ck and t.is_active)
        active_wals = sum(1 for w in wallets if w.chain.lower() == ck and w.is_active)
        is_active = (active_toks + active_wals) > 0

        rpc_eps = rpc_health.get(ck, [])
        rpc_total = len(rpc_eps)
        rpc_ok = sum(1 for e in rpc_eps if e.get("healthy"))
        rpc_cool = rpc_total - rpc_ok
        latencies = [
            float(e["ema_latency_ms"])
            for e in rpc_eps
            if e.get("healthy") and float(e.get("ema_latency_ms") or 0.0) > 0.0
        ]
        fastest_ms = round(min(latencies), 1) if latencies else None

        ws_eps = ws_health.get(ck, [])
        ws_total = len(ws_eps)
        ws_ok = sum(1 for e in ws_eps if e.get("healthy"))
        ws_cool = ws_total - ws_ok

        tok_cur = cursor_details.get((ck, "tokens"), {})
        wal_cur = cursor_details.get((ck, "wallets"), {})
        tok_blk = int(tok_cur.get("last_block") or 0)
        wal_blk = int(wal_cur.get("last_block") or 0)
        latest_blk = max(tok_blk, wal_blk)

        ages = [
            age
            for age in (
                _iso_age_seconds(tok_cur.get("updated_at")),
                _iso_age_seconds(wal_cur.get("updated_at")),
            )
            if age is not None
        ]
        cursor_age = min(ages) if ages else None

        poller_info = workers.get(f"poller_{ck}")
        ws_worker_info = workers.get(f"ws_{ck}")

        issue: Optional[str] = None
        if rpc_total > 0 and rpc_ok == 0:
            status = "down"
            issue = "All HTTP RPC endpoints cooling down"
        elif not is_active:
            status = "idle"
        elif poller_info and not poller_info.get("healthy", True):
            status = "degraded"
            issue = f"poller_{ck} {poller_info.get('status', 'unhealthy')}"
        elif ws_worker_info and not ws_worker_info.get("healthy", True):
            status = "degraded"
            issue = f"ws_{ck} {ws_worker_info.get('status', 'unhealthy')}"
        elif rpc_cool > 0:
            status = "degraded"
            issue = f"{rpc_cool}/{rpc_total} RPC endpoints cooling down"
        elif ws_total > 0 and ws_ok == 0:
            status = "degraded"
            issue = "All WebSocket endpoints cooling down (polling fallback active)"
        else:
            status = "healthy"

        return ChainHealth(
            chain=ck,
            name=chain.name,
            status=status,
            active_tokens=active_toks,
            active_wallets=active_wals,
            rpc_healthy=rpc_ok,
            rpc_cooling=rpc_cool,
            rpc_total=rpc_total,
            fastest_rpc_ms=fastest_ms,
            ws_healthy=ws_ok,
            ws_cooling=ws_cool,
            ws_total=ws_total,
            tokens_block=tok_blk,
            wallets_block=wal_blk,
            latest_cursor_block=latest_blk,
            cursor_age_seconds=cursor_age,
            issue=issue,
        )

    def _read_alert_health(self) -> AlertDeliveryHealth:
        if self._alert_telemetry_fn is None:
            return AlertDeliveryHealth()
        try:
            raw = self._alert_telemetry_fn()
            q_depth = int(raw.get("queue_depth", 0))
            consec_fail = int(raw.get("consecutive_failures", 0))
            status = "degraded" if (q_depth >= 50 or consec_fail >= 5) else "healthy"
            return AlertDeliveryHealth(
                status=status,
                queue_depth=q_depth,
                total_delivered=int(raw.get("total_delivered", 0)),
                total_failed=int(raw.get("total_failed", 0)),
                rate_limit_hits=int(raw.get("rate_limit_hits", 0)),
                consecutive_failures=consec_fail,
                last_delivery_at=raw.get("last_delivery_at"),
                last_error=raw.get("last_error"),
            )
        except Exception as exc:
            return AlertDeliveryHealth(status="degraded", last_error=str(exc)[:120])

    async def _collect_snapshot(self) -> HealthSnapshot:
        started = time.monotonic()
        db_health, inv_result = await asyncio.gather(
            self._probe_database(),
            self._probe_inventory_and_cursors(),
        )
        tokens, wallets, user_counts, cursor_details = inv_result
        wd_tel = self._watchdog.get_telemetry()
        workers = wd_tel.get("workers") or {}

        rpc_health = self._rpc_health_fn() if self._rpc_health_fn is not None else {}
        ws_health = self._ws_health_fn() if self._ws_health_fn is not None else {}
        alert_health = self._read_alert_health()

        chains_health: dict[str, ChainHealth] = {}
        degraded_components: list[str] = []

        if not db_health.ok:
            degraded_components.append("database")
        if alert_health.status != "healthy":
            degraded_components.append("alerts")

        for ck, chain in self._chains.items():
            try:
                ch = self._evaluate_chain(
                    ck,
                    chain,
                    tokens=tokens,
                    wallets=wallets,
                    cursor_details=cursor_details,
                    rpc_health=rpc_health,
                    ws_health=ws_health,
                    workers=workers,
                )
            except Exception as exc:
                ch = ChainHealth(
                    chain=ck,
                    name=chain.name,
                    status="degraded",
                    issue=f"Health probe error: {str(exc)[:80]}",
                )
            chains_health[ck] = ch
            if ch.status in ("degraded", "down"):
                degraded_components.append(f"chain:{ck}")

        for w_name, w_info in workers.items():
            if not w_info.get("healthy", True):
                degraded_components.append(f"worker:{w_name}")

        if not db_health.ok or any(ch.status == "down" for ch in chains_health.values()):
            overall = "critical"
        elif degraded_components:
            overall = "degraded"
        else:
            overall = "healthy"

        duration_ms = round((time.monotonic() - started) * 1000.0, 1)
        return HealthSnapshot(
            overall_status=overall,
            checked_at=utc_now_iso(),
            check_duration_ms=duration_ms,
            uptime_seconds=float(wd_tel.get("uptime_seconds", 0.0)),
            started_at=str(wd_tel.get("started_at", utc_now_iso())),
            database=db_health,
            chains=chains_health,
            workers=workers,
            alerts=alert_health,
            watchlist_total=len(tokens),
            watchlist_active=sum(1 for t in tokens if t.is_active),
            wallets_total=len(wallets),
            wallets_active=sum(1 for w in wallets if w.is_active),
            subscribers_active=int(user_counts[0]) if user_counts else 0,
            subscribers_total=int(user_counts[1]) if user_counts else 0,
            rpc_health=rpc_health,
            ws_health=ws_health,
            degraded_components=degraded_components,
            timed_out=False,
        )

    async def _evaluate_owner_alerts(self, snap: HealthSnapshot) -> None:
        """Track sustained degradation/recovery in structured logs; Telegram Owner alerts muted by default."""
        now = time.monotonic()
        current_issues: dict[str, str] = {}

        if not snap.database.ok:
            current_issues["database"] = snap.database.error or "Database unreachable"
        if snap.alerts.status != "healthy":
            current_issues["alerts"] = (
                snap.alerts.last_error or f"Alert queue depth={snap.alerts.queue_depth}"
            )
        for ck, ch in snap.chains.items():
            if ch.status in ("degraded", "down"):
                current_issues[f"chain:{ck}"] = ch.issue or f"Chain {ck} is {ch.status}"
        for w_name, w_info in snap.workers.items():
            if not w_info.get("healthy", True):
                current_issues[f"worker:{w_name}"] = (
                    w_info.get("last_error") or f"Worker status={w_info.get('status')}"
                )

        # 1. Track consecutive failure streaks and detect sustained degradation
        newly_alerting: list[tuple[str, str]] = []
        for comp, reason in current_issues.items():
            streak = self._failure_streaks.get(comp, 0) + 1
            self._failure_streaks[comp] = streak
            last_sent = self._last_alert_mono.get(comp)
            if streak >= self._failure_threshold and (
                last_sent is None or (now - last_sent) >= self._alert_cooldown
            ):
                self._last_alert_mono[comp] = now
                self._alerted_components[comp] = reason
                newly_alerting.append((comp, reason))

        # 2. Detect recoveries for components that were previously degraded
        recovered: list[str] = []
        for comp in list(self._failure_streaks.keys()):
            if comp not in current_issues:
                self._failure_streaks.pop(comp, None)
                if comp in self._alerted_components:
                    self._alerted_components.pop(comp, None)
                    recovered.append(comp)

        if newly_alerting:
            logger.warning(
                "Periodic health check detected sustained degradation",
                extra={
                    "ctx": {
                        "overall_status": snap.overall_status,
                        "components": {c: r[:140] for c, r in newly_alerting},
                    }
                },
            )
            if self._enable_owner_alerts and self._owner_alert_callback is not None:
                bullet_lines = [
                    f"• <code>{_esc(comp)}</code>: {_esc(reason[:140])}"
                    for comp, reason in newly_alerting
                ]
                msg = (
                    f"⚠️ <b>Periodic Health Check Alert ({snap.overall_status.upper()})</b>\n"
                    f"Sustained degradation detected (≥{self._failure_threshold} consecutive checks):\n"
                    + "\n".join(bullet_lines)
                    + "\n\nUse /health for the full diagnostic snapshot."
                )
                try:
                    await self._owner_alert_callback(msg)
                except Exception as exc:
                    logger.debug(
                        "Failed to send health check alert to Owner",
                        extra={"ctx": {"error": str(exc)}},
                    )

        if recovered:
            logger.info(
                "Periodic health check detected component recovery",
                extra={
                    "ctx": {
                        "overall_status": snap.overall_status,
                        "recovered": sorted(recovered),
                    }
                },
            )
            if self._enable_owner_alerts and self._owner_alert_callback is not None:
                rec_list = ", ".join(f"<code>{_esc(c)}</code>" for c in sorted(recovered))
                msg = (
                    f"✅ <b>Health Restored</b>\n"
                    f"Recovered component(s): {rec_list}\n"
                    f"Overall status: <b>{_esc(snap.overall_status.upper())}</b>"
                )
                try:
                    await self._owner_alert_callback(msg)
                except Exception:
                    pass

    async def run_check_once(self, *, evaluate_alerts: bool = True) -> HealthSnapshot:
        """Run one strictly timeout-bounded health check cycle and cache the resulting snapshot."""
        async with self._check_lock:
            started = time.monotonic()
            try:
                snap = await asyncio.wait_for(
                    self._collect_snapshot(), timeout=self._cycle_timeout
                )
            except asyncio.TimeoutError:
                wd_tel = self._watchdog.get_telemetry()
                duration_ms = round((time.monotonic() - started) * 1000.0, 1)
                snap = HealthSnapshot(
                    overall_status="degraded",
                    checked_at=utc_now_iso(),
                    check_duration_ms=duration_ms,
                    uptime_seconds=float(wd_tel.get("uptime_seconds", 0.0)),
                    started_at=str(wd_tel.get("started_at", utc_now_iso())),
                    database=DatabaseHealth(
                        ok=False,
                        latency_ms=duration_ms,
                        error=f"Overall health cycle timed out after {self._cycle_timeout:.1f}s",
                    ),
                    workers=wd_tel.get("workers") or {},
                    alerts=self._read_alert_health(),
                    degraded_components=["health_cycle_timeout"],
                    timed_out=True,
                )
                logger.warning(
                    "Periodic health check hit cycle timeout ceiling",
                    extra={"ctx": {"timeout_s": self._cycle_timeout}},
                )

            self._latest_snapshot = snap
            self._latest_snapshot_mono = time.monotonic()

            if evaluate_alerts:
                await self._evaluate_owner_alerts(snap)
            return snap

    async def run(self, heartbeat: HeartbeatCallback) -> None:
        """Supervised periodic cron worker entry point."""
        heartbeat("running", None)
        while True:
            try:
                snap = await self.run_check_once(evaluate_alerts=True)
                if snap.overall_status == "healthy":
                    heartbeat("running", None)
                else:
                    heartbeat(
                        "running",
                        f"{snap.overall_status}: {', '.join(snap.degraded_components[:3])}",
                    )
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                heartbeat("degraded", str(exc)[:180])
                logger.warning(
                    "Periodic health check worker error",
                    extra={"ctx": {"error": str(exc)}},
                )
            await asyncio.sleep(self._interval)

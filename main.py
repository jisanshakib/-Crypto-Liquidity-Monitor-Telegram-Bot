"""Application entry point wiring Postgres, Web3 Radar, Telegram Admin, Watchdog, and Health HTTP."""

from __future__ import annotations

import asyncio
import logging
import signal
import sys
from typing import Optional

from bot.config import Settings
from bot.database import PostgresDatabase
from bot.health_monitor import PeriodicHealthMonitor
from bot.health_server import HealthServer
from bot.logging_config import setup_logging
from bot.models import LiquidityAlert, WalletAlert
from bot.nfxcf_monitor import NfxcfParticipantMonitor, PostgresNfxcfStore
from bot.price_engine import PriceEngine
from bot.telegram_admin import TelegramAdminBot
from bot.watchdog import WatchdogSupervisor
from bot.web3_monitor import Web3LiquidityMonitor

logger = logging.getLogger("bot.main")


async def run_application(settings: Optional[Settings] = None) -> None:
    """Bootstrap all services, register workers with Watchdog, and await shutdown signal."""
    cfg = settings or Settings.from_env()
    setup_logging(level=cfg.log_level, log_format=cfg.log_format)

    logger.info(
        "Starting Multi-Token Crypto Liquidity Monitor Bot",
        extra={
            "ctx": {
                "chains": list(cfg.chains.keys()),
                "port": cfg.port,
                "admin_id": cfg.admin_id,
            }
        },
    )

    # 1. Initialize PostgreSQL asyncpg pool (direct or Supabase pooler via DATABASE_URL)
    db = PostgresDatabase(
        database_url=cfg.database_url,
        min_size=cfg.db_pool_min_size,
        max_size=cfg.db_pool_max_size,
        command_timeout=cfg.db_command_timeout_seconds,
    )
    try:
        await db.connect()
        bot_cfg = await db.ensure_bot_config(
            admin_id=cfg.admin_id,
            default_alert_chat_id=cfg.alert_chat_id,
            default_min_usd=cfg.default_min_usd,
            priority_outgoing_enabled=cfg.priority_outgoing_enabled,
            priority_outgoing_min_usd=cfg.priority_outgoing_min_usd,
            public_notifications_enabled=cfg.public_notifications_enabled,
        )
        logger.info(
            "PostgreSQL connection pool verified and bot_config loaded",
            extra={
                "ctx": {
                    "alert_chat_id": bot_cfg.alert_chat_id,
                    "default_min_usd": bot_cfg.default_min_usd,
                }
            },
        )
    except Exception as exc:
        logger.error(
            "Failed to initialize PostgreSQL pool or bot_config (verify DATABASE_URL and schema)",
            extra={"ctx": {"error": str(exc)}},
        )
        # Continue startup so /health stays reachable and the pool can auto-connect when DB recovers

    # 2. Initialize Price Engine & Watchdog Supervisor
    price_engine = PriceEngine(
        chains=cfg.chains,
        cache_ttl_seconds=cfg.price_cache_ttl_seconds,
        coingecko_api_key=cfg.coingecko_api_key,
    )
    await price_engine.start()

    watchdog = WatchdogSupervisor(
        db=db,
        check_interval_seconds=cfg.watchdog_check_interval_seconds,
        default_heartbeat_timeout_seconds=cfg.watchdog_heartbeat_timeout_seconds,
        persist_interval_seconds=cfg.watchdog_persist_interval_seconds,
        base_backoff_seconds=cfg.watchdog_base_backoff_seconds,
        max_backoff_seconds=cfg.watchdog_max_backoff_seconds,
        enable_owner_alerts=cfg.enable_internal_system_alerts,
    )

    # Late-bound alert dispatch proxy connecting Web3Monitor -> TelegramAdminBot
    telegram_bot_ref: list[TelegramAdminBot] = []

    async def _dispatch_alert(alert: LiquidityAlert) -> bool:
        if not telegram_bot_ref:
            return False
        return await telegram_bot_ref[0].send_liquidity_alert(alert)

    async def _dispatch_wallet_alert(alert: WalletAlert) -> bool:
        if not telegram_bot_ref:
            return False
        return await telegram_bot_ref[0].send_wallet_alert(alert)

    # 3. Initialize Web3 Monitor, Telegram Admin Bot, and Health Server
    monitor = Web3LiquidityMonitor(
        chains=cfg.chains,
        db=db,
        price_engine=price_engine,
        alert_callback=_dispatch_alert,
        wallet_alert_callback=_dispatch_wallet_alert,
        poll_interval_seconds=cfg.poll_interval_seconds,
        ws_ping_interval_seconds=cfg.ws_ping_interval_seconds,
        ws_ping_timeout_seconds=cfg.ws_ping_timeout_seconds,
        rpc_timeout_seconds=cfg.rpc_timeout_seconds,
        rpc_cooldown_seconds=cfg.rpc_cooldown_seconds,
        max_catchup_blocks=cfg.max_catchup_blocks,
        confirmation_blocks=cfg.confirmation_blocks,
        reserve_delta_fallback_enabled=cfg.reserve_delta_fallback_enabled,
    )
    await monitor.start()

    telegram_bot = TelegramAdminBot(
        settings=cfg,
        db=db,
        monitor=monitor,
        watchdog=watchdog,
    )
    telegram_bot_ref.append(telegram_bot)

    # Internal Watchdog & periodic health Telegram alerts are muted by default
    # (all self-healing, retries, circuit breakers, and structured console logs remain active).
    owner_alert_cb = (
        telegram_bot.send_owner_alert if cfg.enable_internal_system_alerts else None
    )
    if owner_alert_cb is not None:
        watchdog.set_owner_alert_callback(owner_alert_cb)

    # Periodic non-blocking Cron Health Monitor (single source of truth for /health & Telegram)
    health_monitor = PeriodicHealthMonitor(
        chains=cfg.chains,
        db=db,
        watchdog=watchdog,
        rpc_health_fn=monitor.get_rpc_health,
        ws_health_fn=monitor.get_ws_health,
        alert_telemetry_fn=telegram_bot.get_delivery_telemetry,
        owner_alert_callback=owner_alert_cb,
        enable_owner_alerts=cfg.enable_internal_system_alerts,
        interval_seconds=cfg.health_check_interval_seconds,
        per_probe_timeout_seconds=cfg.health_check_probe_timeout_seconds,
        cycle_timeout_seconds=cfg.health_check_cycle_timeout_seconds,
        consecutive_failure_threshold=cfg.health_check_failure_threshold,
        alert_cooldown_seconds=cfg.health_check_alert_cooldown_seconds,
    )
    telegram_bot.set_health_monitor(health_monitor)

    # Isolated nFXCF (Plume FALX) Participant Counter subsystem (standalone tables, RPC pool, worker)
    nfxcf_monitor: Optional[NfxcfParticipantMonitor] = None
    if cfg.nfxcf_enabled:
        eth_cfg = cfg.chains.get("ethereum")
        extra_eth_rpcs = list(cfg.nfxcf_eth_rpc_urls) + (list(eth_cfg.rpc_urls) if eth_cfg else [])
        nfxcf_monitor = NfxcfParticipantMonitor(
            store=PostgresNfxcfStore(db),
            rpc_urls=extra_eth_rpcs,
            scheduled_send_callback=telegram_bot.send_nfxcf_scheduled_update,
            poll_interval_seconds=cfg.nfxcf_poll_interval_seconds,
            chunk_size=cfg.nfxcf_chunk_size,
            rpc_timeout_seconds=cfg.rpc_timeout_seconds,
            rpc_cooldown_seconds=cfg.rpc_cooldown_seconds,
        )
        await nfxcf_monitor.start()
        telegram_bot.set_nfxcf_monitor(nfxcf_monitor)

    health_server = HealthServer(
        host=cfg.host,
        port=cfg.port,
        watchdog=watchdog,
        db=db,
        rpc_health_fn=monitor.get_rpc_health,
        ws_health_fn=monitor.get_ws_health,
        health_monitor=health_monitor,
    )

    async def _db_retention_worker(heartbeat: Any) -> None:
        """Periodic cleanup pruning expired rows older than DB_RETENTION_DAYS (always >72h)."""
        interval_sec = max(3600.0, cfg.db_cleanup_interval_hours * 3600.0)
        next_run = 0.0
        while True:
            now = asyncio.get_running_loop().time()
            if now >= next_run:
                try:
                    await db.prune_old_events(retention_days=cfg.db_retention_days)
                    heartbeat("running", None)
                except Exception as exc:
                    heartbeat("degraded", str(exc)[:180])
                    logger.warning(
                        "DB retention cleanup failed; will retry next cycle",
                        extra={"ctx": {"error": str(exc)}},
                    )
                next_run = now + interval_sec
            else:
                heartbeat("running", None)
            await asyncio.sleep(30.0)

    # 4. Register all critical workers with the Watchdog Supervisor
    watchdog.register_worker(
        "http_health_server",
        health_server.run,
        heartbeat_timeout_seconds=60.0,
    )
    watchdog.register_worker(
        "telegram_bot",
        telegram_bot.run,
        heartbeat_timeout_seconds=cfg.watchdog_heartbeat_timeout_seconds,
    )
    watchdog.register_worker(
        "db_retention_cleanup",
        _db_retention_worker,
        heartbeat_timeout_seconds=120.0,
    )
    watchdog.register_worker(
        "health_check_cron",
        health_monitor.run,
        heartbeat_timeout_seconds=max(
            90.0, cfg.health_check_interval_seconds * 2.5
        ),
    )
    if nfxcf_monitor is not None:
        watchdog.register_worker(
            "nfxcf_counter",
            nfxcf_monitor.run,
            heartbeat_timeout_seconds=180.0,
        )

    for chain_key in cfg.chains:
        # Capture loop variable cleanly via default argument
        watchdog.register_worker(
            f"ws_{chain_key}",
            lambda hb, ck=chain_key: monitor.run_ws_listener(ck, hb),
            heartbeat_timeout_seconds=cfg.watchdog_heartbeat_timeout_seconds,
        )
        watchdog.register_worker(
            f"poller_{chain_key}",
            lambda hb, ck=chain_key: monitor.run_block_poller(ck, hb),
            heartbeat_timeout_seconds=max(
                cfg.watchdog_heartbeat_timeout_seconds, cfg.poll_interval_seconds * 6
            ),
        )

    # 5. Setup graceful shutdown event for SIGINT & SIGTERM
    stop_event = asyncio.Event()
    loop = asyncio.get_running_loop()

    def _request_shutdown(sig_name: str) -> None:
        if not stop_event.is_set():
            logger.info("Received shutdown signal", extra={"ctx": {"signal": sig_name}})
            stop_event.set()

    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, _request_shutdown, sig.name)
        except NotImplementedError:
            # Windows ProactorEventLoop does not support add_signal_handler
            signal.signal(sig, lambda _s, _f, name=sig.name: _request_shutdown(name))

    # 6. Launch all supervised workers and wait until shutdown
    await watchdog.start()
    logger.info("All workers launched under Watchdog supervision")

    try:
        await stop_event.wait()
    finally:
        logger.info("Shutting down gracefully...")
        await watchdog.stop_all()
        if nfxcf_monitor is not None:
            await nfxcf_monitor.close()
        await monitor.close()
        await price_engine.close()
        await db.close()
        logger.info("Shutdown complete")


def main() -> None:
    try:
        asyncio.run(run_application())
    except KeyboardInterrupt:
        pass
    except ValueError as exc:
        print(f"Configuration error: {exc}", file=sys.stderr)
        sys.exit(1)


if __name__ == "__main__":
    main()

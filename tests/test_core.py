"""Comprehensive unit and async integration tests for Liquidity Radar Bot."""

from __future__ import annotations

import asyncio
import os
import ssl
import unittest
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from decimal import Decimal
from typing import Any
from unittest.mock import patch

import bot.database as database_module
from bot.abis import TOPIC_MINT_V2, TOPIC_PAIR_CREATED
from bot.config import Settings, build_default_chains
from bot.database import (
    InMemoryDatabase,
    LRUDedupCache,
    PostgresDatabase,
    normalize_postgres_dsn,
    prepare_asyncpg_connection_params,
)
from bot.health_server import HealthServer
from bot.models import LiquidityAlert, LiquiditySnapshot, ProcessedEvent, WatchedToken, WorkerHeartbeat
from bot.price_engine import (
    PriceEngine,
    calculate_added_liquidity_usd,
    calculate_pool_liquidity_usd,
    raw_to_human,
)
from bot.telegram_admin import (
    TelegramAdminBot,
    format_liquidity_alert_html,
    format_live_liquidity_summary_html,
)
from bot.watchdog import WatchdogSupervisor
from bot.web3_monitor import (
    RPCFailoverPool,
    Web3LiquidityMonitor,
    decode_abi_string_or_bytes32,
    decode_get_reserves,
    decode_latest_round_data,
    decode_mint_log,
    decode_pair_created_log,
    encode_address_word,
    encode_get_pair_calldata,
    is_valid_evm_address,
)


def _encode_abi_string(text: str) -> str:
    raw = text.encode("utf-8")
    offset = (32).to_bytes(32, "big")
    length = len(raw).to_bytes(32, "big")
    padded = raw + b"\x00" * ((32 - len(raw) % 32) % 32)
    return "0x" + (offset + length + padded).hex()


def _encode_uint256(val: int) -> str:
    return val.to_bytes(32, "big").hex()


class TestAbiAndAddressUtils(unittest.TestCase):
    def test_valid_and_invalid_addresses(self) -> None:
        self.assertTrue(is_valid_evm_address("0xbb4CdB9CBd36B01bD1cBaEBF2De08d9173bc095c"))
        self.assertFalse(is_valid_evm_address("0x1234"))
        self.assertFalse(is_valid_evm_address("not-an-address"))

    def test_decode_standard_string_and_legacy_bytes32(self) -> None:
        encoded = _encode_abi_string("PEPE")
        self.assertEqual(decode_abi_string_or_bytes32(encoded), "PEPE")

        # Legacy bytes32 (like MakerDAO MKR)
        bytes32_mkr = "0x" + (b"MKR" + b"\x00" * 29).hex()
        self.assertEqual(decode_abi_string_or_bytes32(bytes32_mkr), "MKR")

    def test_encode_get_pair_and_decode_reserves(self) -> None:
        tok_a = "0x1111111111111111111111111111111111111111"
        tok_b = "0x2222222222222222222222222222222222222222"
        calldata = encode_get_pair_calldata(tok_a, tok_b)
        self.assertTrue(calldata.startswith("0xe6a43905"))
        self.assertEqual(len(calldata), 10 + 64 + 64)

        res_hex = "0x" + _encode_uint256(500 * 10**18) + _encode_uint256(10 * 10**18) + _encode_uint256(1700000000)
        r0, r1, ts = decode_get_reserves(res_hex)
        self.assertEqual(r0, 500 * 10**18)
        self.assertEqual(r1, 10 * 10**18)
        self.assertEqual(ts, 1700000000)

    def test_decode_chainlink_and_event_logs(self) -> None:
        # Chainlink answer = 600.00 USD with 8 decimals
        cl_hex = (
            "0x"
            + _encode_uint256(1)
            + _encode_uint256(600 * 10**8)
            + _encode_uint256(100)
            + _encode_uint256(200)
            + _encode_uint256(1)
        )
        _, answer, _, _, _ = decode_latest_round_data(cl_hex)
        self.assertEqual(answer, 600 * 10**8)

        tok0 = "0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
        tok1 = "0xbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
        pair = "0xcccccccccccccccccccccccccccccccccccccccc"
        pair_log = {
            "topics": [
                TOPIC_PAIR_CREATED,
                "0x" + encode_address_word(tok0),
                "0x" + encode_address_word(tok1),
            ],
            "data": "0x" + encode_address_word(pair) + _encode_uint256(42),
        }
        d0, d1, dp = decode_pair_created_log(pair_log)
        self.assertEqual(d0.lower(), tok0)
        self.assertEqual(d1.lower(), tok1)
        self.assertEqual(dp.lower(), pair)

        mint_log = {
            "topics": [TOPIC_MINT_V2, "0x" + encode_address_word(tok0)],
            "data": "0x" + _encode_uint256(1_000_000) + _encode_uint256(2_500_000),
        }
        sender, a0, a1 = decode_mint_log(mint_log)
        self.assertEqual(sender.lower(), tok0)
        self.assertEqual(a0, 1_000_000)
        self.assertEqual(a1, 2_500_000)


class TestPriceAndLiquidityMath(unittest.IsolatedAsyncioTestCase):
    async def test_stablecoin_and_chainlink_oracle_fallback(self) -> None:
        chains = build_default_chains()

        async def mock_chainlink(chain_key: str, _feed: str) -> Decimal:
            return Decimal("650.0") if chain_key == "bsc" else Decimal("3200.0")

        engine = PriceEngine(chains=chains, onchain_oracle_fn=mock_chainlink)
        # Stablecoin USDT on BSC -> instant $1.00
        usdt_bsc = "0x55d398326f99059fF775485246999027B3197955"
        self.assertEqual(await engine.get_quote_token_price_usd("bsc", usdt_bsc), Decimal("1.0"))

        # Disable HTTP providers so Chainlink fallback handles native BNB
        async def _none(*_args: Any, **_kwargs: Any) -> None:
            return None

        engine._fetch_defillama_price = _none  # type: ignore[method-assign]
        engine._fetch_coingecko_price = _none  # type: ignore[method-assign]
        bnb_price = await engine.get_native_price_usd("bsc")
        self.assertEqual(bnb_price, Decimal("650.0"))

    def test_pool_and_added_liquidity_valuation(self) -> None:
        # Pool: 1,000,000 TOKEN + 10 BNB @ $600/BNB => $6,000 quote side => $12,000 total pool
        total_usd, tok_price = calculate_pool_liquidity_usd(
            token_reserve_human=Decimal("1000000"),
            quote_reserve_human=Decimal("10"),
            quote_price_usd=Decimal("600"),
        )
        self.assertEqual(total_usd, Decimal("12000"))
        self.assertEqual(tok_price, Decimal("0.006"))

        # Mint: 250,000 TOKEN + 2.5 BNB added => $1,500 + $1,500 = $3,000 added liquidity
        added_usd = calculate_added_liquidity_usd(
            added_token_human=Decimal("250000"),
            added_quote_human=Decimal("2.5"),
            quote_price_usd=Decimal("600"),
            implied_token_price_usd=tok_price,
        )
        self.assertEqual(added_usd, Decimal("3000.0"))

        # Raw to human conversion
        self.assertEqual(raw_to_human(1_500_000, 6), Decimal("1.5"))


class TestDeduplicationAndMonitorPipeline(unittest.IsolatedAsyncioTestCase):
    async def test_lru_and_db_deduplication(self) -> None:
        lru = LRUDedupCache(max_size=2)
        lru.add("0xabc", 1)
        lru.add("0xdef", 2)
        self.assertTrue(lru.contains("0xABC", 1))
        lru.add("0xghi", 3)  # evicts oldest (0xdef, 2) because (0xabc, 1) was touched
        self.assertFalse(lru.contains("0xdef", 2))

        db = InMemoryDatabase()
        ev = ProcessedEvent(
            tx_hash="0x" + "1" * 64,
            log_index=5,
            chain="bsc",
            token_address="0x" + "a" * 40,
            pair_address="0x" + "b" * 40,
            added_native=2.0,
            added_usd=2400.0,
            total_pool_usd=12000.0,
        )
        self.assertTrue(await db.claim_event_if_new(ev))
        self.assertFalse(await db.claim_event_if_new(ev))

    async def test_pair_created_and_mint_pipeline_end_to_end(self) -> None:
        chains = build_default_chains()
        db = InMemoryDatabase(admin_id=999, alert_chat_id=999)
        alerts: list[LiquidityAlert] = []

        async def _capture_alert(alert: LiquidityAlert) -> bool:
            alerts.append(alert)
            return True

        async def _mock_chainlink(_chain: str, _feed: str) -> Decimal:
            return Decimal("600")

        price_engine = PriceEngine(chains=chains, onchain_oracle_fn=_mock_chainlink)

        async def _none(*_a: Any, **_k: Any) -> None:
            return None

        price_engine._fetch_defillama_price = _none  # type: ignore[method-assign]
        price_engine._fetch_coingecko_price = _none  # type: ignore[method-assign]

        monitor = Web3LiquidityMonitor(
            chains=chains,
            db=db,
            price_engine=price_engine,
            alert_callback=_capture_alert,
        )

        token_addr = "0x1111111111111111111111111111111111111111"
        wbnb_addr = chains["bsc"].wrapped_native
        pair_addr = "0x9999999999999999999999999999999999999999"
        factory_addr = chains["bsc"].factories[0].factory_address

        saved = await db.upsert_watched_token(
            WatchedToken(
                chain="bsc",
                token_address=token_addr,
                symbol="RADAR",
                name="Radar Token",
                decimals=18,
                pair_address=None,
                dex_name=None,
                min_usd_threshold=1000.0,
                is_active=True,
                last_checked_block=100,
            )
        )

        # Mock on-chain eth_call responses for pair token0/token1/getReserves + Chainlink feed
        async def _mock_eth_call(_chain_key: str, _to: str, calldata: str) -> str:
            if calldata == "0x0dfe1681":  # token0()
                return "0x" + encode_address_word(token_addr)
            if calldata == "0xd21220a7":  # token1()
                return "0x" + encode_address_word(wbnb_addr)
            if calldata == "0x0902f1ac":  # getReserves() -> 1M RADAR + 10 WBNB
                return (
                    "0x"
                    + _encode_uint256(1_000_000 * 10**18)
                    + _encode_uint256(10 * 10**18)
                    + _encode_uint256(1700000000)
                )
            if calldata == "0x313ce567":  # Chainlink decimals() -> 8
                return "0x" + _encode_uint256(8)
            if calldata == "0xfeaf968c":  # Chainlink latestRoundData() -> $600 BNB
                return (
                    "0x"
                    + _encode_uint256(1)
                    + _encode_uint256(600 * 10**8)
                    + _encode_uint256(100)
                    + _encode_uint256(200)
                    + _encode_uint256(1)
                )
            return "0x"

        async def _mock_block(_chain_key: str) -> int:
            return 105

        monitor._eth_call = _mock_eth_call  # type: ignore[method-assign]
        monitor.get_latest_block = _mock_block  # type: ignore[method-assign]

        # 1. Process PairCreated event
        pair_log = {
            "address": factory_addr,
            "topics": [
                TOPIC_PAIR_CREATED,
                "0x" + encode_address_word(token_addr),
                "0x" + encode_address_word(wbnb_addr),
            ],
            "data": "0x" + encode_address_word(pair_addr) + _encode_uint256(1),
            "transactionHash": "0x" + "a" * 64,
            "logIndex": "0x0",
            "blockNumber": "0x65",
        }
        watched = await db.list_watched_tokens(chain="bsc", active_only=True)
        await monitor._process_log(chains["bsc"], pair_log, watched)

        self.assertEqual(len(alerts), 1)
        self.assertEqual(alerts[0].event_type, "PAIR_CREATED")
        updated = await db.get_watched_token_by_id(saved.id or 1)
        assert updated is not None
        self.assertEqual((updated.pair_address or "").lower(), pair_addr)

        # 2. Process Mint below threshold ($600 total added < $1,000 threshold) -> suppressed
        small_mint = {
            "address": pair_addr,
            "topics": [TOPIC_MINT_V2, "0x" + encode_address_word(token_addr)],
            "data": "0x" + _encode_uint256(50_000 * 10**18) + _encode_uint256(5 * 10**17),
            "transactionHash": "0x" + "b" * 64,
            "logIndex": "0x1",
            "blockNumber": "0x66",
        }
        watched = await db.list_watched_tokens(chain="bsc", active_only=True)
        await monitor._process_log(chains["bsc"], small_mint, watched)
        self.assertEqual(len(alerts), 1)

        # 3. Process Mint above threshold (2 WBNB + 200k RADAR = $2,400 added >= $1,000)
        big_mint = {
            "address": pair_addr,
            "topics": [TOPIC_MINT_V2, "0x" + encode_address_word(token_addr)],
            "data": "0x" + _encode_uint256(200_000 * 10**18) + _encode_uint256(2 * 10**18),
            "transactionHash": "0x" + "c" * 64,
            "logIndex": "0x2",
            "blockNumber": "0x67",
        }
        await monitor._process_log(chains["bsc"], big_mint, watched)
        self.assertEqual(len(alerts), 2)
        self.assertEqual(alerts[1].event_type, "LIQUIDITY_ADDED")
        self.assertEqual(alerts[1].added_usd, Decimal("2400"))

        # 4. Replay exact same Mint log (simulating WS + Poller overlap) -> deduplicated!
        await monitor._process_log(chains["bsc"], big_mint, watched)
        self.assertEqual(len(alerts), 2)


class TestWatchdogAndHealthServer(unittest.IsolatedAsyncioTestCase):
    async def test_watchdog_restarts_crashed_and_stalled_workers(self) -> None:
        db = InMemoryDatabase()
        watchdog = WatchdogSupervisor(
            db=db,
            check_interval_seconds=0.05,
            default_heartbeat_timeout_seconds=0.15,
            persist_interval_seconds=0.05,
            base_backoff_seconds=0.05,
            max_backoff_seconds=0.1,
        )

        crash_attempts = 0
        stall_attempts = 0

        async def flaky_worker(hb: Any) -> None:
            nonlocal crash_attempts
            crash_attempts += 1
            hb("running", None)
            if crash_attempts == 1:
                raise RuntimeError("Simulated crash")
            while True:
                hb("running", None)
                await asyncio.sleep(0.04)

        async def stalling_worker(hb: Any) -> None:
            nonlocal stall_attempts
            stall_attempts += 1
            if stall_attempts == 1:
                # Never sends another heartbeat -> should trigger stall recovery
                await asyncio.sleep(10.0)
            while True:
                hb("running", None)
                await asyncio.sleep(0.04)

        watchdog.register_worker("flaky", flaky_worker, heartbeat_timeout_seconds=0.2)
        watchdog.register_worker("staller", stalling_worker, heartbeat_timeout_seconds=0.12)

        await watchdog.start()
        try:
            await asyncio.sleep(0.55)
            tel = watchdog.get_telemetry()
            self.assertGreaterEqual(crash_attempts, 2)
            self.assertGreaterEqual(stall_attempts, 2)
            self.assertGreaterEqual(tel["workers"]["flaky"]["restart_count"], 1)
            self.assertGreaterEqual(tel["workers"]["staller"]["restart_count"], 1)

            # Verify health payload generation
            health_server = HealthServer(
                host="127.0.0.1",
                port=8080,
                watchdog=watchdog,
                db=db,
            )
            payload = await health_server.build_health_payload()
            self.assertEqual(payload["service"], "liquidity-radar-bot")
            self.assertTrue(payload["database_ok"])
            self.assertIn("flaky", payload["workers"])
            self.assertIn("staller", payload["workers"])
        finally:
            await watchdog.stop_all()

        # Heartbeats persisted to DB
        stored_hbs = await db.list_worker_heartbeats()
        self.assertEqual(len(stored_hbs), 2)


class TestAdminGatingAndFormatting(unittest.TestCase):
    def test_strict_admin_gating(self) -> None:
        settings = Settings(
            telegram_bot_token="dummy",
            admin_id=12345678,
            alert_chat_id=12345678,
            database_url="postgresql://postgres:pass@localhost:5432/postgres",
        )
        db = InMemoryDatabase(admin_id=12345678)
        price_engine = PriceEngine(chains=settings.chains)
        watchdog = WatchdogSupervisor(db=db)

        async def _noop(_a: LiquidityAlert) -> bool:
            return True

        monitor = Web3LiquidityMonitor(
            chains=settings.chains,
            db=db,
            price_engine=price_engine,
            alert_callback=_noop,
        )
        bot = TelegramAdminBot(
            settings=settings, db=db, monitor=monitor, watchdog=watchdog
        )
        self.assertTrue(bot.is_admin(12345678))
        self.assertFalse(bot.is_admin(99999999))
        self.assertFalse(bot.is_admin(None))

    def test_html_alert_and_summary_escaping(self) -> None:
        alert = LiquidityAlert(
            event_type="LIQUIDITY_ADDED",
            chain="bsc",
            chain_name="BNB Smart Chain",
            token_address="0x1111111111111111111111111111111111111111",
            token_symbol="<RADAR&1>",
            token_name="Test <Token>",
            dex_name="PancakeSwap V2",
            pair_address="0x2222222222222222222222222222222222222222",
            quote_symbol="WBNB",
            added_quote_amount=Decimal("5.5"),
            added_token_amount=Decimal("100000"),
            added_usd=Decimal("6600.00"),
            total_pool_usd=Decimal("125000.00"),
            tx_hash="0x" + "f" * 64,
            log_index=3,
            block_number=42000000,
            explorer_url="https://bscscan.com",
            dexscreener_chain="bsc",
            min_usd_threshold=1000.0,
        )
        rendered = format_liquidity_alert_html(alert)
        self.assertIn("&lt;RADAR&amp;1&gt;", rendered)
        self.assertIn("$6,600.00", rendered)
        self.assertIn("$125,000.00", rendered)
        self.assertIn("https://bscscan.com/tx/", rendered)

        snap = LiquiditySnapshot(
            chain="bsc",
            token_address="0x1111111111111111111111111111111111111111",
            symbol="RADAR",
            name="Radar Token",
            decimals=18,
            pair_address="0x2222222222222222222222222222222222222222",
            dex_name="PancakeSwap V2",
            quote_symbol="WBNB",
            token_reserve=Decimal("1000000"),
            quote_reserve=Decimal("100"),
            quote_price_usd=Decimal("600"),
            token_price_usd=Decimal("0.06"),
            total_liquidity_usd=Decimal("120000"),
            block_number=42000000,
        )
        summary = format_live_liquidity_summary_html([snap], {}, build_default_chains())
        self.assertIn("$120,000.00", summary)
        self.assertIn("100.0000 WBNB", summary)

    def test_rpc_failover_pool_ordering(self) -> None:
        pool = RPCFailoverPool(
            chain_key="bsc",
            rpc_urls=["https://rpc1.example", "https://rpc2.example"],
            cooldown_seconds=60.0,
        )
        ep1 = pool._endpoints[0]
        pool._mark_failure(ep1, "HTTP 429")
        ordered = pool._ordered_candidates()
        self.assertEqual(ordered[0].url, "https://rpc2.example")
        self.assertEqual(ordered[1].url, "https://rpc1.example")
        summary = pool.get_health_summary()
        self.assertFalse(summary[0]["healthy"])
        self.assertTrue(summary[1]["healthy"])


class TestPostgresConfigAndDatabase(unittest.IsolatedAsyncioTestCase):
    def test_settings_from_env_uses_database_url_solely(self) -> None:
        env = {
            "TELEGRAM_BOT_TOKEN": "123:token",
            "ADMIN_ID": "42",
            "DATABASE_URL": "postgresql://postgres.ref:secret@aws-0-us-east-1.pooler.supabase.com:6543/postgres",
        }
        with patch.dict(os.environ, env, clear=True):
            cfg = Settings.from_env()
        self.assertEqual(cfg.admin_id, 42)
        self.assertEqual(cfg.alert_chat_id, 42)
        self.assertEqual(
            cfg.database_url,
            "postgresql://postgres.ref:secret@aws-0-us-east-1.pooler.supabase.com:6543/postgres",
        )

    def test_settings_from_env_fallback_to_supabase_db_url_and_scheme_norm(self) -> None:
        env = {
            "TELEGRAM_BOT_TOKEN": "123:token",
            "ADMIN_ID": "42",
            "SUPABASE_DB_URL": "postgres://postgres:secret@db.ref.supabase.co:5432/postgres",
        }
        with patch.dict(os.environ, env, clear=True):
            cfg = Settings.from_env()
        self.assertEqual(
            cfg.database_url,
            "postgresql://postgres:secret@db.ref.supabase.co:5432/postgres",
        )

    def test_settings_from_env_rejects_https_url_as_database_url(self) -> None:
        env = {
            "TELEGRAM_BOT_TOKEN": "123:token",
            "ADMIN_ID": "42",
            "DATABASE_URL": "https://ref.supabase.co",
        }
        with patch.dict(os.environ, env, clear=True):
            with self.assertRaises(ValueError):
                Settings.from_env()

    def test_prepare_asyncpg_connection_params_ssl_and_pgbouncer(self) -> None:
        # Supabase transaction pooler defaults to ssl="require" and strips pgbouncer=true
        dsn, ssl_arg = prepare_asyncpg_connection_params(
            "postgres://postgres.ref:pw@aws-0-ap-southeast-1.pooler.supabase.com:6543/postgres?pgbouncer=true&sslmode=require"
        )
        self.assertTrue(dsn.startswith("postgresql://"))
        self.assertNotIn("pgbouncer=", dsn)
        self.assertNotIn("sslmode=", dsn)
        self.assertEqual(ssl_arg, "require")

        # Localhost defaults to plaintext
        _, local_ssl = prepare_asyncpg_connection_params(
            "postgresql://postgres:pw@localhost:5432/postgres"
        )
        self.assertFalse(local_ssl)

        # Explicit sslmode=disable overrides remote default
        _, disabled_ssl = prepare_asyncpg_connection_params(
            "postgresql://postgres:pw@db.example.com:5432/postgres?sslmode=disable"
        )
        self.assertFalse(disabled_ssl)

        # Explicit sslmode=verify-full returns SSLContext
        _, verified_ssl = prepare_asyncpg_connection_params(
            "postgresql://postgres:pw@db.example.com:5432/postgres?sslmode=verify-full"
        )
        self.assertIsInstance(verified_ssl, ssl.SSLContext)
        self.assertEqual(normalize_postgres_dsn("postgres://u:p@h/db"), "postgresql://u:p@h/db")

    async def test_postgres_database_pool_operations_dedup_and_retry(self) -> None:
        captured_pool_kwargs: dict[str, Any] = {}
        executed_queries: list[tuple[str, tuple[Any, ...]]] = []
        claimed_events: set[tuple[str, int]] = set()
        ping_attempts = 0

        class _FakeConn:
            async def fetchval(self, sql: str, *args: Any) -> Any:
                nonlocal ping_attempts
                executed_queries.append((sql, args))
                if sql.strip() == "SELECT 1":
                    ping_attempts += 1
                    if ping_attempts == 1:
                        raise OSError("transient connection drop")
                    return 1
                if "FROM public.processed_events" in sql:
                    return 1 if (args[0], args[1]) in claimed_events else None
                return 0

            async def fetchrow(self, sql: str, *args: Any) -> Any:
                executed_queries.append((sql, args))
                if "INSERT INTO public.processed_events" in sql:
                    key = (args[0], args[1])
                    if key in claimed_events:
                        return None
                    claimed_events.add(key)
                    return {"id": 1}
                if "INSERT INTO public.watched_tokens" in sql:
                    now = datetime.now(timezone.utc)
                    return {
                        "id": 7,
                        "chain": args[0],
                        "token_address": args[1],
                        "symbol": args[2],
                        "name": args[3],
                        "decimals": args[4],
                        "pair_address": args[5],
                        "dex_name": args[6],
                        "min_usd_threshold": args[7],
                        "is_active": args[8],
                        "last_checked_block": args[9],
                        "created_at": now,
                        "updated_at": now,
                    }
                return None

            async def fetch(self, sql: str, *args: Any) -> list[Any]:
                executed_queries.append((sql, args))
                return []

            async def execute(self, sql: str, *args: Any) -> str:
                executed_queries.append((sql, args))
                return "OK"

        class _FakePool:
            def __init__(self) -> None:
                self._closed = False
                self.closed_called = False

            @asynccontextmanager
            async def acquire(self) -> Any:
                yield _FakeConn()

            async def close(self) -> None:
                self._closed = True
                self.closed_called = True

        fake_pool = _FakePool()

        class _FakeAsyncpg:
            @staticmethod
            async def create_pool(**kwargs: Any) -> _FakePool:
                captured_pool_kwargs.update(kwargs)
                return fake_pool

        with patch.object(database_module, "asyncpg", _FakeAsyncpg):
            db = PostgresDatabase(
                "postgresql://postgres.ref:pw@aws-0-us-east-1.pooler.supabase.com:6543/postgres",
                min_size=1,
                max_size=5,
                command_timeout=12.0,
            )
            await db.connect()

            # Verify PgBouncer / Supavisor compatibility
            self.assertEqual(captured_pool_kwargs["statement_cache_size"], 0)
            self.assertEqual(captured_pool_kwargs["ssl"], "require")
            self.assertEqual(captured_pool_kwargs["min_size"], 1)
            self.assertEqual(captured_pool_kwargs["max_size"], 5)

            # Retry works transparently on transient OSError
            self.assertTrue(await db.ping())
            self.assertEqual(ping_attempts, 2)

            # Upsert watched token
            saved = await db.upsert_watched_token(
                WatchedToken(
                    chain="bsc",
                    token_address="0x1111111111111111111111111111111111111111",
                    symbol="RADAR",
                    name="Radar Token",
                    decimals=18,
                    min_usd_threshold=500.0,
                )
            )
            self.assertEqual(saved.id, 7)

            # Column whitelist rejects arbitrary SQL column injection
            with self.assertRaises(ValueError):
                await db.update_watched_token(7, malicious_col="DROP TABLE")

            # Batch block update & worker heartbeat upsert
            await db.update_last_checked_block([7, 8], 123456)
            await db.upsert_worker_heartbeat(WorkerHeartbeat(worker_name="ws_bsc", status="running"))

            # Atomic deduplication on (tx_hash, log_index)
            ev = ProcessedEvent(
                tx_hash="0x" + "9" * 64,
                log_index=2,
                chain="bsc",
                token_address="0x" + "1" * 40,
                pair_address="0x" + "2" * 40,
                added_native=3.0,
                added_usd=1800.0,
                total_pool_usd=9000.0,
            )
            self.assertTrue(await db.claim_event_if_new(ev))
            self.assertFalse(await db.claim_event_if_new(ev))

            await db.close()
            self.assertTrue(fake_pool.closed_called)


if __name__ == "__main__":
    unittest.main()

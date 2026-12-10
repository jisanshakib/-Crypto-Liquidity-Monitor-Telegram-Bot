"""Comprehensive unit and async integration tests for Liquidity Radar Bot."""

from __future__ import annotations

import asyncio
import os
import ssl
import unittest
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from typing import Any, Optional
from unittest.mock import patch

import bot.database as database_module
from bot.abis import TOPIC_MINT_V2, TOPIC_PAIR_CREATED, TOPIC_TRANSFER
from bot.cache import TTLCache
from bot.config import Settings, build_default_chains
from bot.database import (
    InMemoryDatabase,
    LRUDedupCache,
    PostgresDatabase,
    normalize_postgres_dsn,
    prepare_asyncpg_connection_params,
)
from bot.health_monitor import PeriodicHealthMonitor, format_system_health_html
from bot.health_server import HealthServer
from bot.models import (
    LiquidityAlert,
    LiquiditySnapshot,
    ProcessedEvent,
    WalletAlert,
    WalletEvent,
    WatchedToken,
    WatchedWallet,
    WorkerHeartbeat,
)
from bot.price_engine import (
    PriceEngine,
    calculate_added_liquidity_usd,
    calculate_pool_liquidity_usd,
    meets_usd_threshold,
    raw_to_human,
    to_decimal,
)
from bot.telegram_admin import (
    PRIORITY_CRITICAL,
    PRIORITY_NORMAL,
    TelegramAdminBot,
    format_liquidity_alert_html,
    format_live_liquidity_summary_html,
    format_priority_outgoing_alert_html,
    format_wallet_inflow_alert_html,
)
from bot.watchdog import WatchdogSupervisor
from bot.web3_monitor import (
    RPCError,
    RPCFailoverPool,
    Web3LiquidityMonitor,
    decode_abi_string_or_bytes32,
    decode_get_reserves,
    decode_latest_round_data,
    decode_mint_log,
    decode_pair_created_log,
    decode_transfer_log,
    encode_address_word,
    encode_get_pair_calldata,
    encode_topic_address,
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


class TestAdminGatingAndFormatting(unittest.IsolatedAsyncioTestCase):
    def _make_bot(self, owner_id: int = 12345678, alert_chat_id: int = -100999) -> tuple[TelegramAdminBot, InMemoryDatabase]:
        settings = Settings(
            telegram_bot_token="dummy",
            admin_id=owner_id,
            alert_chat_id=alert_chat_id,
            database_url="postgresql://postgres:pass@localhost:5432/postgres",
        )
        db = InMemoryDatabase(admin_id=owner_id, alert_chat_id=alert_chat_id)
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
        return bot, db

    async def test_role_hierarchy_owner_admin_and_regular_user(self) -> None:
        owner_id = 1001
        delegated_id = 2002
        regular_id = 3003
        bot, db = self._make_bot(owner_id=owner_id, alert_chat_id=owner_id)

        # Initial roles: only Owner has admin & owner access
        self.assertTrue(bot.is_owner(owner_id))
        self.assertFalse(bot.is_owner(delegated_id))
        self.assertFalse(bot.is_owner(regular_id))
        self.assertTrue(await bot.is_admin(owner_id))
        self.assertFalse(await bot.is_admin(delegated_id))
        self.assertFalse(await bot.is_admin(regular_id))
        self.assertFalse(await bot.is_admin(None))
        self.assertEqual(await bot.get_user_role(owner_id), "owner")
        self.assertEqual(await bot.get_user_role(regular_id), "user")

        # Owner adds delegated Admin
        await db.add_bot_admin(user_id=delegated_id, added_by=owner_id, label="Alice")
        self.assertTrue(await bot.is_admin(delegated_id))
        self.assertFalse(bot.is_owner(delegated_id))
        self.assertEqual(await bot.get_user_role(delegated_id), "admin")

        # Verify Owner-only gate rejects delegated Admin, while Admin gate accepts delegated Admin
        class _DummyUser:
            def __init__(self, uid: int) -> None:
                self.id = uid

        class _DummyQuery:
            def __init__(self) -> None:
                self.answers: list[tuple[str, bool]] = []

            async def answer(self, text: str = "", show_alert: bool = False) -> None:
                self.answers.append((text, show_alert))

        class _DummyUpdate:
            def __init__(self, uid: int) -> None:
                self.effective_user = _DummyUser(uid)
                self.callback_query = _DummyQuery()
                self.effective_message = None

        delegated_update = _DummyUpdate(delegated_id)
        self.assertFalse(await bot._deny_if_not_admin(delegated_update))
        self.assertTrue(await bot._deny_if_not_owner(delegated_update))
        self.assertTrue(delegated_update.callback_query.answers)

        regular_update = _DummyUpdate(regular_id)
        self.assertTrue(await bot._deny_if_not_admin(regular_update))

        owner_update = _DummyUpdate(owner_id)
        self.assertFalse(await bot._deny_if_not_owner(owner_update))

        # Revoking delegated Admin immediately removes admin privileges
        self.assertTrue(await db.remove_bot_admin(delegated_id))
        self.assertFalse(await bot.is_admin(delegated_id))
        self.assertEqual(await bot.get_user_role(delegated_id), "user")

    async def test_public_user_opt_in_and_broadcast_dedup_and_forbidden_handling(self) -> None:
        owner_id = 1001
        bot, db = self._make_bot(owner_id=owner_id, alert_chat_id=owner_id)

        # Register 3 users: Owner DM (duplicates alert_chat_id), active user, and a user who blocks bot
        await db.upsert_bot_user(chat_id=owner_id, username="owner", first_name="Owner", is_active=True)
        await db.upsert_bot_user(chat_id=5001, username="alice", first_name="Alice", is_active=True)
        await db.upsert_bot_user(chat_id=5002, username="blocked_bob", first_name="Bob", is_active=True)
        await db.upsert_bot_user(chat_id=5003, username="paused_carol", first_name="Carol", is_active=False)

        active_count, total_count = await db.count_bot_users()
        self.assertEqual(active_count, 3)
        self.assertEqual(total_count, 4)

        sent_chats: list[int] = []

        class _FakeTelegramBot:
            async def send_message(self, *, chat_id: int, text: str, **_kwargs: Any) -> None:
                if chat_id == 5002:
                    raise Exception("Forbidden: bot was blocked by the user")
                sent_chats.append(chat_id)

        class _FakeApp:
            bot = _FakeTelegramBot()

        bot._app = _FakeApp()

        alert = LiquidityAlert(
            event_type="LIQUIDITY_ADDED",
            chain="bsc",
            chain_name="BNB Smart Chain",
            token_address="0x1111111111111111111111111111111111111111",
            token_symbol="RADAR",
            token_name="Radar Token",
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

        ok = await bot.send_liquidity_alert(alert)
        self.assertTrue(ok)
        # Owner DM sent only ONCE (deduplicated against alert_chat_id), 5001 delivered, 5003 skipped
        self.assertEqual(sorted(sent_chats), [owner_id, 5001])

        # Blocked user 5002 was automatically deactivated in bot_users
        bob = await db.get_bot_user(5002)
        assert bob is not None
        self.assertFalse(bob.is_active)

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
        self.assertIn("NEW LIQUIDITY ADDED", rendered)
        self.assertIn("BNB Smart Chain", rendered)
        self.assertIn("Test &lt;Token&gt;", rendered)
        self.assertIn("$&lt;RADAR&amp;1&gt;", rendered)
        self.assertIn("$6,600.00", rendered)
        self.assertIn("5.5000 WBNB", rendered)
        self.assertIn("$125,000.00", rendered)
        self.assertIn("PancakeSwap V2", rendered)
        self.assertIn("https://bscscan.com/tx/", rendered)
        self.assertIn("https://dexscreener.com/bsc/", rendered)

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


class TestWalletMonitoringPriorityAndHistory(unittest.IsolatedAsyncioTestCase):
    def test_builtin_chain_tokens_and_env_overrides(self) -> None:
        cake = "0x0E09FaBB73Bd3Ade0a17ECC321fD13a19e81cE82"
        link = "0x514910771AF9Ca656af840dff83E8264EcF986CA"
        env = {
            "BSC_EXTRA_TOKENS": f"CAKE:{cake}:18",
            "EXTRA_TOKENS_JSON": (
                f'[{{"chain":"ethereum","address":"{link}","symbol":"LINK","name":"Chainlink","decimals":18}}]'
            ),
        }
        with patch.dict(os.environ, env, clear=False):
            chains = build_default_chains()

        # BSC built-in Native + Stablecoins + BSC_EXTRA_TOKENS
        bsc_assets = chains["bsc"].builtin_tokens
        self.assertIn("NATIVE", bsc_assets)
        self.assertEqual(bsc_assets["NATIVE"].symbol, "BNB")
        self.assertIn("0x55d398326f99059ff775485246999027b3197955", bsc_assets)  # USDT
        self.assertIn("0x8ac76a51cc950d9822d68b83fe1ad97b32cd580d", bsc_assets)  # USDC
        self.assertIn(cake.lower(), bsc_assets)
        self.assertEqual(bsc_assets[cake.lower()].symbol, "CAKE")

        # Ethereum EXTRA_TOKENS_JSON
        eth_assets = chains["ethereum"].builtin_tokens
        self.assertIn("NATIVE", eth_assets)
        self.assertIn(link.lower(), eth_assets)
        self.assertEqual(eth_assets[link.lower()].symbol, "LINK")

    async def test_wallet_inflow_priority_outgoing_dedup_and_native_deltas(self) -> None:
        chains = build_default_chains()
        db = InMemoryDatabase(admin_id=100, alert_chat_id=100)
        await db.update_bot_config(priority_outgoing_enabled=True, priority_outgoing_min_usd=500.0)

        wallet_alerts: list[WalletAlert] = []

        async def _capture_wallet_alert(a: WalletAlert) -> bool:
            wallet_alerts.append(a)
            return True

        async def _noop_liq(_a: LiquidityAlert) -> bool:
            return True

        async def _mock_chainlink(_c: str, _f: str) -> Decimal:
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
            alert_callback=_noop_liq,
            wallet_alert_callback=_capture_wallet_alert,
        )

        # Mock Chainlink eth_call for BNB=$600
        async def _mock_eth_call(_c: str, _to: str, calldata: str) -> str:
            if calldata == "0x313ce567":
                return "0x" + _encode_uint256(8)
            if calldata == "0xfeaf968c":
                return (
                    "0x"
                    + _encode_uint256(1)
                    + _encode_uint256(600 * 10**8)
                    + _encode_uint256(1)
                    + _encode_uint256(2)
                    + _encode_uint256(1)
                )
            return "0x"

        monitor._eth_call = _mock_eth_call  # type: ignore[method-assign]

        target_wallet = "0x3333333333333333333333333333333333333333"
        counterparty = "0x4444444444444444444444444444444444444444"
        usdt_bsc = "0x55d398326f99059fF775485246999027B3197955"

        await db.upsert_watched_wallet(
            WatchedWallet(
                chain="bsc",
                wallet_address=target_wallet,
                label="Treasury",
                target_tokens=["ALL"],
                min_usd_threshold=1000.0,
                priority_outgoing_enabled=True,
                is_active=True,
                last_checked_block=500,
            )
        )
        wallets = await db.list_watched_wallets(chain="bsc", active_only=True)

        # 1. Incoming USDT below $1,000 threshold ($200) -> stored in history, no alert
        small_in = {
            "address": usdt_bsc,
            "topics": [
                TOPIC_TRANSFER,
                encode_topic_address(counterparty),
                encode_topic_address(target_wallet),
            ],
            "data": "0x" + _encode_uint256(200 * 10**18),
            "transactionHash": "0x" + "1" * 64,
            "logIndex": "0x0",
            "blockNumber": "0x200",
        }
        await monitor._handle_wallet_transfer_log(chains["bsc"], small_in, wallets)
        self.assertEqual(len(wallet_alerts), 0)

        # 2. Incoming USDT >= $1,000 threshold ($1,500) -> triggers IN alert
        big_in = {
            "address": usdt_bsc,
            "topics": [
                TOPIC_TRANSFER,
                encode_topic_address(counterparty),
                encode_topic_address(target_wallet),
            ],
            "data": "0x" + _encode_uint256(1500 * 10**18),
            "transactionHash": "0x" + "2" * 64,
            "logIndex": "0x1",
            "blockNumber": "0x201",
        }
        await monitor._handle_wallet_transfer_log(chains["bsc"], big_in, wallets)
        self.assertEqual(len(wallet_alerts), 1)
        self.assertEqual(wallet_alerts[0].direction, "IN")
        self.assertFalse(wallet_alerts[0].is_priority_outgoing)
        self.assertEqual(wallet_alerts[0].amount_usd, Decimal("1500.0"))

        # Replay duplicate -> deduplicated!
        await monitor._handle_wallet_transfer_log(chains["bsc"], big_in, wallets)
        self.assertEqual(len(wallet_alerts), 1)

        # 3. Outgoing USDT >= $500 priority threshold ($800) -> triggers PRIORITY OUTGOING alert
        prio_out = {
            "address": usdt_bsc,
            "topics": [
                TOPIC_TRANSFER,
                encode_topic_address(target_wallet),
                encode_topic_address(counterparty),
            ],
            "data": "0x" + _encode_uint256(800 * 10**18),
            "transactionHash": "0x" + "3" * 64,
            "logIndex": "0x2",
            "blockNumber": "0x202",
        }
        await monitor._handle_wallet_transfer_log(chains["bsc"], prio_out, wallets)
        self.assertEqual(len(wallet_alerts), 2)
        self.assertEqual(wallet_alerts[1].direction, "OUT")
        self.assertTrue(wallet_alerts[1].is_priority_outgoing)
        self.assertEqual(wallet_alerts[1].amount_usd, Decimal("800.0"))

        # 4. Native BNB balance delta: baseline 10 BNB -> 12 BNB (+2 BNB = $1,200 IN) -> 10.5 BNB (-1.5 BNB = $900 PRIORITY OUT)
        balances = [10 * 10**18, 12 * 10**18, 105 * 10**17]

        async def _mock_balance(_c: str, _addr: str) -> int:
            return balances.pop(0)

        monitor.get_native_balance = _mock_balance  # type: ignore[method-assign]
        await monitor._check_wallet_native_balances(chains["bsc"], wallets, 520)  # baseline
        await monitor._check_wallet_native_balances(chains["bsc"], wallets, 521)  # +2 BNB ($1,200)
        await monitor._check_wallet_native_balances(chains["bsc"], wallets, 522)  # -1.5 BNB ($900)
        self.assertEqual(len(wallet_alerts), 4)
        self.assertEqual(wallet_alerts[2].direction, "IN")
        self.assertEqual(wallet_alerts[2].token_symbol, "BNB")
        self.assertEqual(wallet_alerts[3].direction, "OUT")
        self.assertTrue(wallet_alerts[3].is_priority_outgoing)

    async def test_priority_outgoing_broadcasts_to_owner_subadmins_and_users(self) -> None:
        owner_id = 1001
        sub_admin_id = 2002
        user_a = 3001
        blocked_user = 3002

        settings = Settings(
            telegram_bot_token="dummy",
            admin_id=owner_id,
            alert_chat_id=-100777,
            database_url="postgresql://postgres:pass@localhost:5432/postgres",
        )
        db = InMemoryDatabase(admin_id=owner_id, alert_chat_id=-100777)
        await db.add_bot_admin(user_id=sub_admin_id, added_by=owner_id, label="SubAdmin")
        await db.upsert_bot_user(chat_id=user_a, username="user_a", first_name="A", is_active=True)
        await db.upsert_bot_user(
            chat_id=blocked_user, username="blocked", first_name="B", is_active=True
        )
        await db.upsert_bot_user(
            chat_id=sub_admin_id, username="subadmin", first_name="S", is_active=True
        )  # overlap to verify deduplication

        price_engine = PriceEngine(chains=settings.chains)
        watchdog = WatchdogSupervisor(db=db)

        async def _noop(_a: LiquidityAlert) -> bool:
            return True

        monitor = Web3LiquidityMonitor(
            chains=settings.chains, db=db, price_engine=price_engine, alert_callback=_noop
        )
        bot = TelegramAdminBot(settings=settings, db=db, monitor=monitor, watchdog=watchdog)

        delivered_chats: list[int] = []

        class _FakeBot:
            async def send_message(self, *, chat_id: int, text: str, **_kw: Any) -> None:
                if chat_id == blocked_user:
                    raise Exception("Forbidden: bot was blocked by the user")
                delivered_chats.append(chat_id)

        class _FakeApp:
            bot = _FakeBot()

        bot._app = _FakeApp()

        prio_alert = WalletAlert(
            direction="OUT",
            is_priority_outgoing=True,
            chain="bsc",
            chain_name="BNB Smart Chain",
            wallet_address="0x3333333333333333333333333333333333333333",
            wallet_label="Treasury <Main>",
            counterparty="0x4444444444444444444444444444444444444444",
            token_symbol="USDT",
            token_name="USDT Stablecoin",
            token_address="0x55d398326f99059fF775485246999027B3197955",
            amount=Decimal("2500"),
            amount_usd=Decimal("2500"),
            threshold_usd=500.0,
            tx_hash="0x" + "e" * 64,
            log_index=0,
            block_number=42000100,
            block_timestamp="2026-12-09T12:00:00+00:00",
            explorer_url="https://bscscan.com",
        )
        ok = await bot.send_wallet_alert(prio_alert)
        self.assertTrue(ok)
        # Delivered once each to alert_chat_id (-100777), Owner (1001), Sub-Admin (2002), and User A (3001)
        self.assertEqual(sorted(delivered_chats), [-100777, owner_id, sub_admin_id, user_a])

        # Blocked user auto-deactivated
        b_user = await db.get_bot_user(blocked_user)
        assert b_user is not None
        self.assertFalse(b_user.is_active)

        # Verify Priority Outgoing & Inflow HTML templates escape properly
        prio_html = format_priority_outgoing_alert_html(prio_alert)
        self.assertIn("PRIORITY OUTGOING ALERT", prio_html)
        self.assertIn("Treasury &lt;Main&gt;", prio_html)
        self.assertIn("$2,500.00", prio_html)
        self.assertIn("https://bscscan.com/tx/", prio_html)

        inflow_html = format_wallet_inflow_alert_html(prio_alert)
        self.assertIn("TARGET TOKEN INCREASE", inflow_html)

    async def test_decode_transfer_log_and_history_system_removed(self) -> None:
        wallet_addr = "0x3333333333333333333333333333333333333333"
        other_addr = "0x4444444444444444444444444444444444444444"

        # Verify decode_transfer_log helper directly
        frm, to, val = decode_transfer_log(
            {
                "topics": [
                    TOPIC_TRANSFER,
                    encode_topic_address(other_addr),
                    encode_topic_address(wallet_addr),
                ],
                "data": "0x" + _encode_uint256(12345),
            }
        )
        self.assertEqual(frm.lower(), other_addr)
        self.assertEqual(to.lower(), wallet_addr)
        self.assertEqual(val, 12345)

        # Verify 24h/48h/72h wallet history APIs & UI buttons are completely removed
        import bot.telegram_admin as tg_mod

        self.assertFalse(hasattr(Web3LiquidityMonitor, "fetch_wallet_window_report"))
        self.assertFalse(hasattr(Web3LiquidityMonitor, "estimate_block_for_timestamp"))
        self.assertFalse(hasattr(InMemoryDatabase, "list_wallet_events_since"))
        self.assertFalse(hasattr(InMemoryDatabase, "get_wallet_window_counts"))
        self.assertFalse(hasattr(PostgresDatabase, "list_wallet_events_since"))
        self.assertFalse(hasattr(PostgresDatabase, "get_wallet_window_counts"))
        self.assertFalse(hasattr(tg_mod, "format_wallet_window_report_html"))

        settings = Settings(
            telegram_bot_token="dummy",
            admin_id=1001,
            alert_chat_id=1001,
            database_url="postgresql://postgres:pass@localhost:5432/postgres",
        )
        db = InMemoryDatabase(admin_id=1001, alert_chat_id=1001)
        saved_w = await db.upsert_watched_wallet(
            WatchedWallet(
                id=None,
                chain="bsc",
                wallet_address=wallet_addr,
                label="Vault",
                target_tokens=["ALL"],
                min_usd_threshold=500.0,
            )
        )
        pe = PriceEngine(chains=settings.chains)

        async def _noop(_a: LiquidityAlert) -> bool:
            return True

        w3 = Web3LiquidityMonitor(chains=settings.chains, db=db, price_engine=pe, alert_callback=_noop)
        bot = TelegramAdminBot(
            settings=settings, db=db, monitor=w3, watchdog=WatchdogSupervisor(db=db)
        )

        class _Btn:
            def __init__(self, text: str, callback_data: str = "") -> None:
                self.text = text
                self.callback_data = callback_data

        class _Markup:
            def __init__(self, rows: list[list[Any]]) -> None:
                self.inline_keyboard = rows

        with patch.object(tg_mod, "InlineKeyboardButton", _Btn), patch.object(
            tg_mod, "InlineKeyboardMarkup", _Markup
        ):
            assert saved_w.id is not None
            detail_text, detail_kb = await bot._build_wallet_detail_view(saved_w.id, 0)
            all_buttons = [b for row in detail_kb.inline_keyboard for b in row]
            all_cb = [b.callback_data for b in all_buttons]
            all_labels = [b.text for b in all_buttons]
            self.assertNotIn("24 Hours", " ".join(all_labels))
            self.assertNotIn("48 Hours", " ".join(all_labels))
            self.assertNotIn("72 Hours", " ".join(all_labels))
            self.assertFalse(any(cb.startswith("wal:tx:") for cb in all_cb))
            self.assertNotIn("Select a time window", detail_text)


class TestOptimizationsAccuracyAndIsolation(unittest.IsolatedAsyncioTestCase):
    def test_ttl_cache_eviction_and_expiration(self) -> None:
        cache: TTLCache[str, int] = TTLCache(max_size=2, ttl_seconds=0.05)
        cache.set("a", 1)
        cache.set("b", 2)
        self.assertEqual(cache.get("a"), 1)  # refreshes "a" as MRU
        cache.set("c", 3)  # evicts LRU "b"
        self.assertIsNone(cache.get("b"))
        self.assertEqual(cache.get("a"), 1)
        self.assertEqual(cache.get("c"), 3)
        cache.invalidate("a")
        self.assertIsNone(cache.get("a"))

    def test_exact_decimal_threshold_and_safety(self) -> None:
        # Binary float would round 999.99999999999999 up to 1000.0; Decimal stays exact!
        just_below = Decimal("999.9999999999999999")
        self.assertFalse(meets_usd_threshold(just_below, 1000.0))
        self.assertTrue(meets_usd_threshold(Decimal("1000.0000000000000000"), 1000.0))
        self.assertEqual(to_decimal("NaN"), Decimal("0"))
        self.assertEqual(to_decimal("Infinity"), Decimal("0"))
        self.assertEqual(to_decimal("1234.5678"), Decimal("1234.5678"))

    async def test_reorg_confirmation_buffer_and_concurrent_fault_isolation(self) -> None:
        chains = build_default_chains()
        db = InMemoryDatabase()
        price_engine = PriceEngine(chains=chains)

        async def _noop(_a: LiquidityAlert) -> bool:
            return True

        monitor = Web3LiquidityMonitor(
            chains=chains,
            db=db,
            price_engine=price_engine,
            alert_callback=_noop,
            confirmation_blocks=3,
        )

        # Register 1 watched token and 2 native wallets (1 fails RPC, 1 succeeds)
        tok = await db.upsert_watched_token(
            WatchedToken(
                chain="bsc",
                token_address="0x1111111111111111111111111111111111111111",
                symbol="TKN",
                name="Token",
                decimals=18,
                pair_address="0x2222222222222222222222222222222222222222",
                is_active=True,
                last_checked_block=100,
            )
        )
        bad_wallet = "0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
        good_wallet = "0xbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
        await db.upsert_watched_wallet(
            WatchedWallet(
                chain="bsc",
                wallet_address=bad_wallet,
                target_tokens=["NATIVE"],
                min_usd_threshold=100.0,
                is_active=True,
                last_checked_block=100,
            )
        )
        await db.upsert_watched_wallet(
            WatchedWallet(
                chain="bsc",
                wallet_address=good_wallet,
                target_tokens=["NATIVE"],
                min_usd_threshold=100.0,
                is_active=True,
                last_checked_block=100,
            )
        )

        async def _mock_block(_c: str) -> int:
            return 110

        async def _mock_logs(*_a: Any, **_k: Any) -> list[Any]:
            return []

        async def _mock_balance(_c: str, addr: str) -> int:
            if addr.lower() == bad_wallet:
                raise RuntimeError("Simulated malformed RPC error on bad wallet")
            return 5 * 10**18

        monitor.get_latest_block = _mock_block  # type: ignore[method-assign]
        monitor._get_logs_adaptive = _mock_logs  # type: ignore[method-assign]
        monitor.get_native_balance = _mock_balance  # type: ignore[method-assign]
        monitor._reserve_delta_fallback = False

        safe_head = await monitor.poll_chain_once("bsc")
        # Latest block 110 with confirmation_blocks=3 -> safe_head must be 107
        self.assertEqual(safe_head, 107)

        updated_tok = await db.get_watched_token_by_id(tok.id or 1)
        assert updated_tok is not None
        self.assertEqual(updated_tok.last_checked_block, 107)

        # Good wallet baseline was recorded despite bad_wallet raising an error!
        self.assertEqual(monitor._last_known_native_balances[("bsc", good_wallet)], 5 * 10**18)

    async def test_adaptive_log_chunk_splitting_and_concurrency(self) -> None:
        chains = build_default_chains()
        chains["bsc"].max_log_block_range = 50
        db = InMemoryDatabase()
        price_engine = PriceEngine(chains=chains)

        async def _noop(_a: LiquidityAlert) -> bool:
            return True

        monitor = Web3LiquidityMonitor(
            chains=chains, db=db, price_engine=price_engine, alert_callback=_noop
        )

        calls: list[tuple[int, int]] = []

        async def _mock_rpc(method: str, params: list[Any]) -> list[dict[str, Any]]:
            self.assertEqual(method, "eth_getLogs")
            f = params[0]
            s = int(f["fromBlock"], 16)
            e = int(f["toBlock"], 16)
            calls.append((s, e))
            if e - s > 25:
                from bot.web3_monitor import RPCError

                raise RPCError("block range limit exceeded")
            return [{"blockNumber": hex(s)}]

        monitor._rpc_pools["bsc"].rpc_call = _mock_rpc  # type: ignore[method-assign]
        logs = await monitor._get_logs_adaptive(
            chains["bsc"], 1, 100, ["0x1111111111111111111111111111111111111111"], [TOPIC_TRANSFER], max_concurrency=4
        )
        # Split [1..50] -> [1..25], [26..50] and [51..100] -> [51..75], [76..100]
        self.assertEqual(len(logs), 4)
        self.assertGreaterEqual(len(calls), 6)

    def test_rpc_circuit_breaker_and_fastest_endpoint_ranking(self) -> None:
        pool = RPCFailoverPool(
            chain_key="bsc",
            rpc_urls=["https://slow.rpc", "https://fast.rpc", "https://dead.rpc"],
            cooldown_seconds=35.0,
        )
        slow_ep, fast_ep, dead_ep = pool._endpoints
        pool._mark_success(slow_ep, latency_ms=850.0)
        pool._mark_success(fast_ep, latency_ms=45.0)
        pool._mark_failure(dead_ep, "HTTP 429 rate limited", is_rate_limit=True)

        ranked = pool._ordered_candidates()
        # Fastest healthy first, slower healthy second, open-circuit dead endpoint last
        self.assertEqual([e.url for e in ranked], ["https://fast.rpc", "https://slow.rpc", "https://dead.rpc"])
        summary = {item["url"]: item for item in pool.get_health_summary()}
        self.assertEqual(summary["https://fast.rpc"]["circuit_state"], "closed")
        self.assertEqual(summary["https://dead.rpc"]["circuit_state"], "open")
        self.assertGreater(summary["https://dead.rpc"]["cooldown_remaining_s"], 30.0)

    async def test_chain_cursors_db_retention_and_count_sql_helpers(self) -> None:
        db = InMemoryDatabase()
        await db.set_chain_cursor("bsc", "tokens", 5000)
        await db.set_chain_cursor("bsc", "tokens", 4500)  # monotonic GREATEST semantics
        self.assertEqual(await db.get_chain_cursor("bsc", "tokens"), 5000)

        now = datetime.now(timezone.utc)
        old_ts = (now - timedelta(days=12)).isoformat()
        mid_ts = (now - timedelta(hours=60)).isoformat()  # Inside 72h window!
        fresh_ts = now.isoformat()

        await db.claim_wallet_event_if_new(
            WalletEvent(
                event_key="old_1",
                tx_hash="0x" + "1" * 64,
                log_index=0,
                chain="bsc",
                wallet_address="0x3333333333333333333333333333333333333333",
                direction="OUT",
                token_symbol="USDT",
                amount=500.0,
                amount_usd=500.0,
                block_number=10,
                block_timestamp=old_ts,
            )
        )
        await db.claim_wallet_event_if_new(
            WalletEvent(
                event_key="mid_1",
                tx_hash="0x" + "2" * 64,
                log_index=0,
                chain="bsc",
                wallet_address="0x3333333333333333333333333333333333333333",
                direction="OUT",
                token_symbol="USDT",
                amount=250.0,
                amount_usd=250.0,
                block_number=20,
                block_timestamp=mid_ts,
            )
        )
        await db.claim_wallet_event_if_new(
            WalletEvent(
                event_key="fresh_1",
                tx_hash="0x" + "3" * 64,
                log_index=0,
                chain="bsc",
                wallet_address="0x3333333333333333333333333333333333333333",
                direction="IN",
                token_symbol="USDT",
                amount=50.0,
                amount_usd=50.0,
                block_number=30,
                block_timestamp=fresh_ts,
            )
        )

        # Even if retention_days=1 is requested, floor of 4 days protects recent deduplication events!
        _, del_wal = await db.prune_old_events(retention_days=1)
        self.assertEqual(del_wal, 1)  # Only 12-day-old row deleted; 60h & fresh rows preserved!
        self.assertEqual(len(db._wallet_events), 2)
        self.assertNotIn("old_1", db._wallet_events)
        self.assertIn("mid_1", db._wallet_events)
        self.assertIn("fresh_1", db._wallet_events)

    async def test_priority_alert_queue_ordering_and_watchdog_owner_alerts(self) -> None:
        settings = Settings(
            telegram_bot_token="dummy",
            admin_id=1001,
            alert_chat_id=1001,
            database_url="postgresql://postgres:pass@localhost:5432/postgres",
        )
        db = InMemoryDatabase(admin_id=1001, alert_chat_id=1001)
        owner_notices: list[str] = []

        async def _capture_owner_alert(msg: str) -> bool:
            owner_notices.append(msg)
            return True

        watchdog = WatchdogSupervisor(
            db=db,
            check_interval_seconds=0.05,
            default_heartbeat_timeout_seconds=0.12,
            base_backoff_seconds=0.05,
            max_backoff_seconds=0.1,
            owner_alert_callback=_capture_owner_alert,
            owner_alert_cooldown_seconds=60.0,
        )

        attempts = 0

        async def _stalling_then_healthy(hb: Any) -> None:
            nonlocal attempts
            attempts += 1
            if attempts == 1:
                await asyncio.sleep(10.0)  # triggers stall -> Owner alert
            while True:
                hb("running", None)
                await asyncio.sleep(0.03)

        watchdog.register_worker("ws_bsc", _stalling_then_healthy, heartbeat_timeout_seconds=0.1)
        await watchdog.start()
        try:
            await asyncio.sleep(0.45)
        finally:
            await watchdog.stop_all()

        # Watchdog silently recovered stalled worker (attempts >= 2) WITHOUT spamming Owner in Telegram!
        self.assertGreaterEqual(attempts, 2)
        self.assertEqual(len(owner_notices), 0)
        tel = watchdog.get_telemetry()
        self.assertGreaterEqual(tel["workers"]["ws_bsc"]["restart_count"], 1)

        # Verify Priority Alert Queue delivers PRIORITY_CRITICAL ahead of PRIORITY_NORMAL
        price_engine = PriceEngine(chains=settings.chains)

        async def _noop(_a: LiquidityAlert) -> bool:
            return True

        monitor = Web3LiquidityMonitor(
            chains=settings.chains, db=db, price_engine=price_engine, alert_callback=_noop
        )
        bot = TelegramAdminBot(settings=settings, db=db, monitor=monitor, watchdog=watchdog)

        delivered_order: list[str] = []

        class _FakeBot:
            async def send_message(self, *, chat_id: int, text: str, **_kw: Any) -> None:
                delivered_order.append(text)

        class _FakeApp:
            bot = _FakeBot()

        bot._app = _FakeApp()
        bot.enqueue_priority_broadcast(
            priority=PRIORITY_NORMAL,
            recipients=[(1001, False)],
            html_body="NORMAL_ALERT",
            log_event="test",
            log_ctx={},
        )
        bot.enqueue_priority_broadcast(
            priority=PRIORITY_CRITICAL,
            recipients=[(1001, False)],
            html_body="CRITICAL_PRIORITY_OUTGOING",
            log_event="test",
            log_ctx={},
        )

        worker = asyncio.create_task(bot._run_alert_queue_worker())
        await asyncio.wait_for(bot._alert_queue.join(), timeout=2.0)
        worker.cancel()
        try:
            await worker
        except asyncio.CancelledError:
            pass

        self.assertEqual(delivered_order, ["CRITICAL_PRIORITY_OUTGOING", "NORMAL_ALERT"])


class TestPeriodicHealthCheckSystem(unittest.IsolatedAsyncioTestCase):
    async def test_per_chain_isolation_zero_false_alarms_and_recovery_alert(self) -> None:
        chains = {k: v for k, v in build_default_chains().items() if k in ("bsc", "base", "ethereum")}
        db = InMemoryDatabase(admin_id=1001, alert_chat_id=1001)
        # Active token on bsc and base; ethereum stays idle (0 active tokens/wallets)
        await db.upsert_watched_token(
            WatchedToken(
                chain="bsc",
                token_address="0x1111111111111111111111111111111111111111",
                symbol="BSC1",
                name="BSC One",
                is_active=True,
                last_checked_block=5000,
            )
        )
        await db.upsert_watched_token(
            WatchedToken(
                chain="base",
                token_address="0x2222222222222222222222222222222222222222",
                symbol="BASE1",
                name="Base One",
                is_active=True,
                last_checked_block=9000,
            )
        )
        await db.set_chain_cursor("bsc", "tokens", 5000)
        await db.set_chain_cursor("base", "tokens", 9000)

        watchdog = WatchdogSupervisor(db=db)
        owner_alerts: list[str] = []

        async def _capture_owner(msg: str) -> bool:
            owner_alerts.append(msg)
            return True

        rpc_state = {
            "bsc": [{"url": "https://bsc1", "healthy": True, "ema_latency_ms": 60.0}],
            "base": [{"url": "https://base1", "healthy": True, "ema_latency_ms": 45.0}],
            "ethereum": [{"url": "https://eth1", "healthy": True, "ema_latency_ms": 80.0}],
        }
        ws_state = {
            "bsc": [{"url": "wss://bsc1", "healthy": True}],
            "base": [{"url": "wss://base1", "healthy": True}],
            "ethereum": [{"url": "wss://eth1", "healthy": True}],
        }

        hm = PeriodicHealthMonitor(
            chains=chains,
            db=db,
            watchdog=watchdog,
            rpc_health_fn=lambda: rpc_state,
            ws_health_fn=lambda: ws_state,
            alert_telemetry_fn=lambda: {
                "queue_depth": 0,
                "total_delivered": 12,
                "total_failed": 0,
                "rate_limit_hits": 1,
                "consecutive_failures": 0,
            },
            owner_alert_callback=_capture_owner,
            consecutive_failure_threshold=2,
            alert_cooldown_seconds=300.0,
        )

        # 1. All healthy: bsc & base healthy, ethereum idle (no false alarms!)
        snap1 = await hm.run_check_once(evaluate_alerts=True)
        self.assertEqual(snap1.overall_status, "healthy")
        self.assertEqual(snap1.chains["bsc"].status, "healthy")
        self.assertEqual(snap1.chains["base"].status, "healthy")
        self.assertEqual(snap1.chains["ethereum"].status, "idle")
        self.assertEqual(len(owner_alerts), 0)

        # 2. Simulate brief 1-cycle outage on bsc only -> base stays healthy, NO Owner alert yet
        rpc_state["bsc"] = [{"url": "https://bsc1", "healthy": False, "ema_latency_ms": 0.0}]
        snap2 = await hm.run_check_once(evaluate_alerts=True)
        self.assertEqual(snap2.chains["bsc"].status, "down")
        self.assertEqual(snap2.chains["base"].status, "healthy")  # isolated!
        self.assertEqual(snap2.overall_status, "critical")
        self.assertEqual(len(owner_alerts), 0)  # zero false alarm on single transient check!

        # 3. 2nd consecutive failed check -> sustained degradation tracked silently (muted in Telegram!)
        snap3 = await hm.run_check_once(evaluate_alerts=True)
        self.assertEqual(snap3.overall_status, "critical")
        self.assertIn("chain:bsc", hm._alerted_components)
        self.assertEqual(len(owner_alerts), 0)

        # 4. 3rd check still down -> still muted in Telegram
        await hm.run_check_once(evaluate_alerts=True)
        self.assertEqual(len(owner_alerts), 0)

        # 5. bsc recovers -> internal state clears cleanly and still muted in Telegram!
        rpc_state["bsc"] = [{"url": "https://bsc1", "healthy": True, "ema_latency_ms": 55.0}]
        snap_rec = await hm.run_check_once(evaluate_alerts=True)
        self.assertEqual(snap_rec.overall_status, "healthy")
        self.assertNotIn("chain:bsc", hm._alerted_components)
        self.assertEqual(len(owner_alerts), 0)

        # Verify Telegram HTML summary & HTTP /health cached JSON payload
        html_view = format_system_health_html(snap_rec)
        self.assertIn("System Health &amp; Diagnostics", html_view)
        self.assertIn("Last Check:", html_view)
        self.assertIn("#5,000", html_view)
        self.assertIn("55ms", html_view)

        hs = HealthServer(host="127.0.0.1", port=8080, watchdog=watchdog, db=db, health_monitor=hm)
        http_payload = await hs.build_health_payload()
        self.assertEqual(http_payload["status"], "ok")
        self.assertIn("uptime_sec", http_payload)
        self.assertIn("db", http_payload)
        self.assertTrue(http_payload["db"]["ok"])
        self.assertTrue(http_payload["database_ok"])
        self.assertIn("checked_at", http_payload)
        self.assertIn("chains", http_payload)
        self.assertIn("alerts", http_payload)
        self.assertIn("workers", http_payload)
        self.assertEqual(http_payload["alerts"]["total_delivered"], 12)

    async def test_health_server_non_blocking_under_50ms_and_supports_get_head_routes(self) -> None:
        import bot.health_server as hs_module

        db = InMemoryDatabase()

        async def _blocking_db(*_a: Any, **_k: Any) -> Any:
            await asyncio.sleep(10.0)
            return []

        db.ping = _blocking_db  # type: ignore[method-assign]
        db.list_watched_tokens = _blocking_db  # type: ignore[method-assign]
        watchdog = WatchdogSupervisor(db=db)
        hm = PeriodicHealthMonitor(
            chains={"bsc": build_default_chains()["bsc"]},
            db=db,
            watchdog=watchdog,
            per_probe_timeout_seconds=0.2,
            cycle_timeout_seconds=0.4,
        )
        hs = HealthServer(host="0.0.0.0", port=10000, watchdog=watchdog, db=db, health_monitor=hm)

        # Cold-start ping must NOT block on DB or RPC and must complete well under 50ms
        t0 = asyncio.get_running_loop().time()
        payload = await hs.build_health_payload()
        elapsed_ms = (asyncio.get_running_loop().time() - t0) * 1000.0
        self.assertLess(elapsed_ms, 50.0)
        self.assertEqual(payload["status"], "ok")
        self.assertIn("uptime_sec", payload)
        self.assertIn("db", payload)
        self.assertIn("workers", payload)

        # Clean up any triggered background refresh task
        if hs._bg_refresh_task is not None:
            hs._bg_refresh_task.cancel()
            try:
                await hs._bg_refresh_task
            except asyncio.CancelledError:
                pass

        # Verify GET and HEAD routes are registered for /, /health, and /healthz
        registered_routes: list[tuple[str, str]] = []

        class _FakeRouter:
            def add_route(self, method: str, path: str, handler: Any) -> None:
                registered_routes.append((method, path))

        class _FakeApp:
            def __init__(self) -> None:
                self.router = _FakeRouter()

        class _FakeWeb:
            Application = _FakeApp

            @staticmethod
            def Response(**kwargs: Any) -> dict[str, Any]:
                return kwargs

            @staticmethod
            def json_response(data: Any, **kwargs: Any) -> dict[str, Any]:
                return {"data": data, **kwargs}

        with patch.object(hs_module, "web", _FakeWeb):
            hs.create_web_app()

        for expected in [
            ("GET", "/"),
            ("HEAD", "/"),
            ("GET", "/health"),
            ("HEAD", "/health"),
            ("GET", "/healthz"),
            ("HEAD", "/healthz"),
        ]:
            self.assertIn(expected, registered_routes)

    async def test_health_check_strict_timeout_protection_never_hangs(self) -> None:
        chains = {"bsc": build_default_chains()["bsc"]}
        db = InMemoryDatabase()

        async def _hanging_ping() -> bool:
            await asyncio.sleep(10.0)
            return True

        db.ping = _hanging_ping  # type: ignore[method-assign]
        watchdog = WatchdogSupervisor(db=db)
        hm = PeriodicHealthMonitor(
            chains=chains,
            db=db,
            watchdog=watchdog,
            rpc_health_fn=lambda: {"bsc": [{"url": "https://bsc1", "healthy": True, "ema_latency_ms": 40.0}]},
            ws_health_fn=lambda: {"bsc": [{"url": "wss://bsc1", "healthy": True}]},
            per_probe_timeout_seconds=0.15,
            cycle_timeout_seconds=0.5,
        )

        started = asyncio.get_running_loop().time()
        snap = await hm.run_check_once(evaluate_alerts=False)
        elapsed = asyncio.get_running_loop().time() - started

        # Must finish promptly well under 1s despite 10s hanging DB ping!
        self.assertLess(elapsed, 0.8)
        self.assertFalse(snap.database.ok)
        self.assertIn("timed out", (snap.database.error or "").lower())
        self.assertEqual(snap.overall_status, "critical")
        # Chain probe still succeeded cleanly in isolation
        self.assertEqual(snap.chains["bsc"].rpc_healthy, 1)

    async def test_internal_system_alerts_muted_by_default_while_recovery_runs_silently(self) -> None:
        """Confirm Watchdog, PeriodicHealthMonitor, and send_owner_alert stay silent in Telegram by default."""
        settings = Settings(
            telegram_bot_token="dummy",
            admin_id=1001,
            alert_chat_id=1001,
            database_url="postgresql://postgres:pass@localhost:5432/postgres",
        )
        self.assertFalse(settings.enable_internal_system_alerts)

        db = InMemoryDatabase(admin_id=1001, alert_chat_id=1001)
        watchdog = WatchdogSupervisor(
            db=db,
            check_interval_seconds=0.05,
            default_heartbeat_timeout_seconds=0.1,
            base_backoff_seconds=0.04,
            max_backoff_seconds=0.08,
        )
        price_engine = PriceEngine(chains=settings.chains)

        async def _noop(_a: LiquidityAlert) -> bool:
            return True

        monitor = Web3LiquidityMonitor(
            chains=settings.chains, db=db, price_engine=price_engine, alert_callback=_noop
        )
        bot = TelegramAdminBot(settings=settings, db=db, monitor=monitor, watchdog=watchdog)

        sent_messages: list[tuple[int, str]] = []

        class _FakeBot:
            async def send_message(self, *, chat_id: int, text: str, **_kw: Any) -> None:
                sent_messages.append((chat_id, text))

        class _FakeApp:
            bot = _FakeBot()

        bot._app = _FakeApp()

        # 1. Direct call to send_owner_alert must NOT deliver anything to ADMIN_ID
        delivered = await bot.send_owner_alert("⚠️ Watchdog Worker Alert")
        self.assertFalse(delivered)
        self.assertEqual(len(sent_messages), 0)

        # 2. Wire callback anyway -> Watchdog still auto-recovers crashing worker silently with 0 Telegram messages
        watchdog.set_owner_alert_callback(bot.send_owner_alert)
        runs = 0

        async def _crash_twice_then_recover(hb: Any) -> None:
            nonlocal runs
            runs += 1
            if runs <= 2:
                raise RuntimeError("transient worker error")
            while True:
                hb("running", None)
                await asyncio.sleep(0.03)

        watchdog.register_worker("poller_bsc", _crash_twice_then_recover, heartbeat_timeout_seconds=0.2)
        await watchdog.start()
        try:
            await asyncio.sleep(0.45)
        finally:
            await watchdog.stop_all()

        self.assertGreaterEqual(runs, 3)
        self.assertGreaterEqual(watchdog.get_telemetry()["workers"]["poller_bsc"]["restart_count"], 2)
        self.assertEqual(len(sent_messages), 0)

        # 3. PeriodicHealthMonitor detects sustained DB/RPC outage & recovery silently with 0 Telegram messages
        db_ok = False

        async def _flaky_ping() -> bool:
            return db_ok

        db.ping = _flaky_ping  # type: ignore[method-assign]
        hm = PeriodicHealthMonitor(
            chains={"bsc": settings.chains["bsc"]},
            db=db,
            watchdog=WatchdogSupervisor(db=db),
            rpc_health_fn=lambda: {"bsc": [{"url": "https://bsc1", "healthy": False}]},
            owner_alert_callback=bot.send_owner_alert,
            consecutive_failure_threshold=2,
        )
        await hm.run_check_once(evaluate_alerts=True)
        snap_down = await hm.run_check_once(evaluate_alerts=True)
        self.assertEqual(snap_down.overall_status, "critical")
        self.assertIn("database", hm._alerted_components)

        db_ok = True
        hm._rpc_health_fn = lambda: {"bsc": [{"url": "https://bsc1", "healthy": True, "ema_latency_ms": 30.0}]}
        snap_ok = await hm.run_check_once(evaluate_alerts=True)
        self.assertEqual(snap_ok.overall_status, "healthy")
        self.assertEqual(len(sent_messages), 0)


class TestStrictTargetTokenAndWindowAccuracy(unittest.IsolatedAsyncioTestCase):
    async def test_strict_target_token_filtering_incoming_outgoing_and_native(self) -> None:
        chains = build_default_chains()
        bsc = chains["bsc"]
        db = InMemoryDatabase(admin_id=100, alert_chat_id=100)
        await db.update_bot_config(priority_outgoing_enabled=True, priority_outgoing_min_usd=500.0)

        wallet_alerts: list[WalletAlert] = []

        async def _capture_wallet_alert(a: WalletAlert) -> bool:
            wallet_alerts.append(a)
            return True

        async def _noop_liq(_a: LiquidityAlert) -> bool:
            return True

        async def _mock_chainlink(_c: str, _f: str) -> Decimal:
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
            alert_callback=_noop_liq,
            wallet_alert_callback=_capture_wallet_alert,
        )

        # Mock Chainlink eth_call for BNB=$600
        async def _mock_eth_call(_c: str, _to: str, calldata: str) -> str:
            if calldata == "0x313ce567":
                return "0x" + _encode_uint256(8)
            if calldata == "0xfeaf968c":
                return (
                    "0x"
                    + _encode_uint256(1)
                    + _encode_uint256(600 * 10**8)
                    + _encode_uint256(1)
                    + _encode_uint256(2)
                    + _encode_uint256(1)
                )
            return "0x"

        monitor._eth_call = _mock_eth_call  # type: ignore[method-assign]

        now_ts = int(datetime.now(timezone.utc).timestamp())

        async def _mock_blk_ts(_c: str, _blk: int) -> int:
            return now_ts

        monitor.get_block_timestamp = _mock_blk_ts  # type: ignore[method-assign]

        usdt_bsc = "0x55d398326f99059fF775485246999027B3197955"
        usdc_bsc = "0x8AC76a51cc950d9822D68b83fE1Ad97B32Cd580d"
        counterparty = "0x9999999999999999999999999999999999999999"

        w_usdt_addr = "0x1111111111111111111111111111111111111111"
        w_usdt_sym = "0x2222222222222222222222222222222222222222"
        w_native = "0x3333333333333333333333333333333333333333"
        w_empty = "0x4444444444444444444444444444444444444444"

        await db.upsert_watched_wallet(
            WatchedWallet(
                chain="bsc",
                wallet_address=w_usdt_addr,
                label="USDT-Only-Addr",
                target_tokens=[usdt_bsc],  # mixed-case contract address
                min_usd_threshold=1000.0,
                priority_outgoing_enabled=True,
                is_active=True,
                last_checked_block=100,
            )
        )
        await db.upsert_watched_wallet(
            WatchedWallet(
                chain="bsc",
                wallet_address=w_usdt_sym,
                label="USDT-Only-Symbol",
                target_tokens=["USDT"],  # symbol form
                min_usd_threshold=1000.0,
                priority_outgoing_enabled=True,
                is_active=True,
                last_checked_block=100,
            )
        )
        await db.upsert_watched_wallet(
            WatchedWallet(
                chain="bsc",
                wallet_address=w_native,
                label="Native-Only",
                target_tokens=["NATIVE"],
                min_usd_threshold=1000.0,
                priority_outgoing_enabled=True,
                is_active=True,
                last_checked_block=100,
            )
        )
        await db.upsert_watched_wallet(
            WatchedWallet(
                chain="bsc",
                wallet_address=w_empty,
                label="Empty-Targets",
                target_tokens=[],  # must NOT silently default to ALL
                min_usd_threshold=100.0,
                priority_outgoing_enabled=True,
                is_active=True,
                last_checked_block=100,
            )
        )
        wallets = await db.list_watched_wallets(chain="bsc", active_only=True)

        # 1. Send huge $5,000 USDC IN and $5,000 USDC OUT for EVERY wallet -> MUST BE COMPLETELY IGNORED
        for idx, w_addr in enumerate([w_usdt_addr, w_usdt_sym, w_native, w_empty]):
            usdc_in = {
                "address": usdc_bsc,
                "topics": [
                    TOPIC_TRANSFER,
                    encode_topic_address(counterparty),
                    encode_topic_address(w_addr),
                ],
                "data": "0x" + _encode_uint256(5000 * 10**18),
                "transactionHash": f"0x{'a' * 62}{idx:02x}",
                "logIndex": "0x0",
                "blockNumber": "0x100",
            }
            usdc_out = {
                "address": usdc_bsc,
                "topics": [
                    TOPIC_TRANSFER,
                    encode_topic_address(w_addr),
                    encode_topic_address(counterparty),
                ],
                "data": "0x" + _encode_uint256(5000 * 10**18),
                "transactionHash": f"0x{'b' * 62}{idx:02x}",
                "logIndex": "0x1",
                "blockNumber": "0x101",
            }
            await monitor._handle_wallet_transfer_log(bsc, usdc_in, wallets)
            await monitor._handle_wallet_transfer_log(bsc, usdc_out, wallets)

        self.assertEqual(len(wallet_alerts), 0)
        for w_addr in [w_usdt_addr, w_usdt_sym, w_native, w_empty]:
            evs = [
                ev
                for ev in db._wallet_events.values()
                if ev.chain.lower() == "bsc" and ev.wallet_address.lower() == w_addr.lower()
            ]
            self.assertEqual(len(evs), 0)

        # 2. Native BNB delta (+5 BNB = $3,000 IN, -5 BNB = $3,000 OUT) -> ONLY w_native triggers!
        bal_seq = {
            w_usdt_addr.lower(): [10 * 10**18, 15 * 10**18, 10 * 10**18],
            w_usdt_sym.lower(): [10 * 10**18, 15 * 10**18, 10 * 10**18],
            w_native.lower(): [10 * 10**18, 15 * 10**18, 10 * 10**18],
            w_empty.lower(): [10 * 10**18, 15 * 10**18, 10 * 10**18],
        }

        async def _mock_balance(_c: str, addr: str) -> int:
            return bal_seq[addr.lower()].pop(0)

        monitor.get_native_balance = _mock_balance  # type: ignore[method-assign]
        await monitor._check_wallet_native_balances(bsc, wallets, 300)  # baseline
        await monitor._check_wallet_native_balances(bsc, wallets, 301)  # +5 BNB ($3,000 IN)
        await monitor._check_wallet_native_balances(bsc, wallets, 302)  # -5 BNB ($3,000 OUT)

        self.assertEqual(len(wallet_alerts), 2)
        self.assertTrue(all(a.wallet_address.lower() == w_native.lower() for a in wallet_alerts))
        self.assertEqual([a.direction for a in wallet_alerts], ["IN", "OUT"])
        self.assertTrue(wallet_alerts[1].is_priority_outgoing)

        # 3. Send $1,500 USDT IN & $800 USDT OUT to all 4 wallets -> ONLY w_usdt_addr & w_usdt_sym trigger!
        for idx, w_addr in enumerate([w_usdt_addr, w_usdt_sym, w_native, w_empty]):
            usdt_in = {
                "address": usdt_bsc,
                "topics": [
                    TOPIC_TRANSFER,
                    encode_topic_address(counterparty),
                    encode_topic_address(w_addr),
                ],
                "data": "0x" + _encode_uint256(1500 * 10**18),
                "transactionHash": f"0x{'c' * 62}{idx:02x}",
                "logIndex": "0x0",
                "blockNumber": "0x150",
            }
            usdt_out = {
                "address": usdt_bsc,
                "topics": [
                    TOPIC_TRANSFER,
                    encode_topic_address(w_addr),
                    encode_topic_address(counterparty),
                ],
                "data": "0x" + _encode_uint256(800 * 10**18),
                "transactionHash": f"0x{'d' * 62}{idx:02x}",
                "logIndex": "0x1",
                "blockNumber": "0x151",
            }
            await monitor._handle_wallet_transfer_log(bsc, usdt_in, wallets)
            await monitor._handle_wallet_transfer_log(bsc, usdt_out, wallets)

        # Total alerts = 2 (native) + 2 (w_usdt_addr) + 2 (w_usdt_sym) = 6
        self.assertEqual(len(wallet_alerts), 6)
        usdt_alerts = [a for a in wallet_alerts if a.token_symbol == "USDT"]
        self.assertEqual(len(usdt_alerts), 4)
        self.assertEqual(
            {a.wallet_address.lower() for a in usdt_alerts},
            {w_usdt_addr.lower(), w_usdt_sym.lower()},
        )
        self.assertEqual(sum(1 for a in usdt_alerts if a.direction == "IN"), 2)
        self.assertEqual(sum(1 for a in usdt_alerts if a.is_priority_outgoing), 2)

        # Replay duplicate USDT IN -> deduplicated (still 6 alerts)
        dup_log = {
            "address": usdt_bsc,
            "topics": [
                TOPIC_TRANSFER,
                encode_topic_address(counterparty),
                encode_topic_address(w_usdt_addr),
            ],
            "data": "0x" + _encode_uint256(1500 * 10**18),
            "transactionHash": f"0x{'c' * 62}00",
            "logIndex": "0x0",
            "blockNumber": "0x150",
        }
        await monitor._handle_wallet_transfer_log(bsc, dup_log, wallets)
        self.assertEqual(len(wallet_alerts), 6)

    async def test_block_timestamp_persisted_with_cache_and_fallback(self) -> None:
        chains = build_default_chains()
        bsc = chains["bsc"]
        db = InMemoryDatabase()
        price_engine = PriceEngine(chains=chains)

        async def _noop(_a: Any) -> bool:
            return True

        monitor = Web3LiquidityMonitor(
            chains=chains,
            db=db,
            price_engine=price_engine,
            alert_callback=_noop,
            wallet_alert_callback=_noop,
        )

        # Mock underlying RPC pool eth_getBlockByNumber to verify _block_ts_cache prevents duplicate calls
        historical_ts = int((datetime.now(timezone.utc) - timedelta(hours=30)).timestamp())
        rpc_calls = 0

        async def _fake_rpc_call(method: str, params: list[Any]) -> Any:
            nonlocal rpc_calls
            if method == "eth_getBlockByNumber":
                rpc_calls += 1
                if params[0] == hex(50000):
                    return {"timestamp": hex(historical_ts)}
                raise RPCError("temporary rpc failure")
            return None

        monitor._rpc_pools["bsc"].rpc_call = _fake_rpc_call  # type: ignore[method-assign]

        wallet_addr = "0x5555555555555555555555555555555555555555"
        counterparty = "0x6666666666666666666666666666666666666666"
        usdt_bsc = "0x55d398326f99059fF775485246999027B3197955"
        w = WatchedWallet(
            id=1,
            chain="bsc",
            wallet_address=wallet_addr,
            target_tokens=[usdt_bsc],
            min_usd_threshold=100.0,
            is_active=True,
        )

        # Two logs in the SAME block 50000 -> only ONE eth_getBlockByNumber call (second hits cache!)
        for idx in (0, 1):
            log = {
                "address": usdt_bsc,
                "topics": [
                    TOPIC_TRANSFER,
                    encode_topic_address(counterparty),
                    encode_topic_address(wallet_addr),
                ],
                "data": "0x" + _encode_uint256(250 * 10**18),
                "transactionHash": f"0x{'e' * 63}{idx}",
                "logIndex": hex(idx),
                "blockNumber": hex(50000),
            }
            await monitor._handle_wallet_transfer_log(bsc, log, [w])

        self.assertEqual(rpc_calls, 1)
        stored_50000 = [
            ev
            for ev in db._wallet_events.values()
            if ev.wallet_address.lower() == wallet_addr.lower() and ev.block_number == 50000
        ]
        self.assertEqual(len(stored_50000), 2)
        expected_iso = datetime.fromtimestamp(historical_ts, tz=timezone.utc).isoformat()
        self.assertTrue(all(ev.block_timestamp == expected_iso for ev in stored_50000))

        # Failing block lookup gracefully falls back to current UTC
        fallback_log = {
            "address": usdt_bsc,
            "topics": [
                TOPIC_TRANSFER,
                encode_topic_address(counterparty),
                encode_topic_address(wallet_addr),
            ],
            "data": "0x" + _encode_uint256(300 * 10**18),
            "transactionHash": "0x" + "f" * 64,
            "logIndex": "0x0",
            "blockNumber": hex(50001),
        }
        await monitor._handle_wallet_transfer_log(bsc, fallback_log, [w])
        stored_50001 = [
            ev
            for ev in db._wallet_events.values()
            if ev.wallet_address.lower() == wallet_addr.lower() and ev.block_number == 50001
        ]
        self.assertEqual(len(stored_50001), 1)
        fb_dt = datetime.fromisoformat(str(stored_50001[0].block_timestamp))
        self.assertLess((datetime.now(timezone.utc) - fb_dt).total_seconds(), 60.0)

    async def test_audit_fixes_asyncpg_record_cursor_retention_and_length_cap(self) -> None:
        # 1. PostgresDatabase.list_chain_cursor_details must work with asyncpg.Record (no .get() method!)
        now_dt = datetime.now(timezone.utc)

        class _StrictAsyncpgRecord:
            def __init__(self, data: dict[str, Any]) -> None:
                self._data = data

            def __getitem__(self, key: str) -> Any:
                return self._data[key]

        class _CursorConn:
            async def fetch(self, _sql: str, *_args: Any) -> list[Any]:
                return [
                    _StrictAsyncpgRecord(
                        {
                            "chain": "ethereum",
                            "watcher_type": "wallets",
                            "last_block": 21_500_123,
                            "updated_at": now_dt,
                        }
                    )
                ]

        class _CursorPool:
            _closed = False

            @asynccontextmanager
            async def acquire(self) -> Any:
                yield _CursorConn()

        pg_db = PostgresDatabase("postgresql://postgres:pass@localhost:5432/postgres")
        pg_db._pool = _CursorPool()
        details = await pg_db.list_chain_cursor_details()
        self.assertIn(("ethereum", "wallets"), details)
        self.assertEqual(details[("ethereum", "wallets")]["last_block"], 21_500_123)
        self.assertEqual(details[("ethereum", "wallets")]["updated_at"], now_dt.isoformat())

        # 2. poll_wallets_once & poll_chain_once must NOT advance block cursor when eth_getLogs fails
        chains = build_default_chains()
        db = InMemoryDatabase()
        price_engine = PriceEngine(chains=chains)

        async def _noop(_a: Any) -> bool:
            return True

        monitor = Web3LiquidityMonitor(
            chains=chains, db=db, price_engine=price_engine, alert_callback=_noop
        )
        usdt_bsc = "0x55d398326f99059fF775485246999027B3197955"
        saved_w = await db.upsert_watched_wallet(
            WatchedWallet(
                chain="bsc",
                wallet_address="0x1234567890123456789012345678901234567890",
                target_tokens=[usdt_bsc],
                last_checked_block=1000,
                is_active=True,
            )
        )
        saved_t = await db.upsert_watched_token(
            WatchedToken(
                chain="bsc",
                token_address="0x1111111111111111111111111111111111111111",
                symbol="TEST",
                name="Test Token",
                pair_address="0x2222222222222222222222222222222222222222",
                last_checked_block=1000,
                is_active=True,
            )
        )

        async def _failing_logs(*_a: Any, **_kw: Any) -> list[dict[str, Any]]:
            raise RPCError("Transient 429 during poll")

        async def _mock_head(_c: str) -> int:
            return 1050

        monitor.get_latest_block = _mock_head  # type: ignore[method-assign]
        monitor._get_logs_adaptive = _failing_logs  # type: ignore[method-assign]
        monitor._reserve_delta_fallback = False
        await monitor.poll_chain_once("bsc")

        # Cursors MUST stay at 1000 so next poll cycle retries blocks 1001..1050!
        w_after = await db.get_watched_wallet_by_id(saved_w.id or 1)
        t_after = await db.get_watched_token_by_id(saved_t.id or 1)
        assert w_after is not None and t_after is not None
        self.assertEqual(w_after.last_checked_block, 1000)
        self.assertEqual(t_after.last_checked_block, 1000)
        self.assertEqual(await db.get_chain_cursor("bsc", "wallets"), 0)
        self.assertEqual(await db.get_chain_cursor("bsc", "tokens"), 0)

        # 3. WatchedWallet.from_dict preserves explicit empty target_tokens=[] while None -> ["ALL"]
        w_empty = WatchedWallet.from_dict(
            {"chain": "bsc", "wallet_address": "0x" + "1" * 40, "target_tokens": []}
        )
        w_none = WatchedWallet.from_dict(
            {"chain": "bsc", "wallet_address": "0x" + "1" * 40, "target_tokens": None}
        )
        self.assertEqual(w_empty.target_tokens, [])
        self.assertEqual(w_none.target_tokens, ["ALL"])

        # 4. format_live_liquidity_summary_html caps message safely below Telegram's 4096-char limit
        many_snaps = [
            LiquiditySnapshot(
                chain="bsc",
                token_address=f"0x{i:040x}",
                symbol=f"TOK{i}",
                name=f"Token {i}",
                decimals=18,
                pair_address=f"0x{(i + 100):040x}",
                dex_name="PancakeSwap V2",
                quote_symbol="WBNB",
                quote_reserve=Decimal("10"),
                token_reserve=Decimal("100000"),
                total_liquidity_usd=Decimal("1000"),
                token_price_usd=Decimal("0.01"),
            )
            for i in range(45)
        ]
        summary_html = format_live_liquidity_summary_html(many_snaps, {}, chains)
        self.assertLessEqual(len(summary_html), 4096)
        self.assertIn("more token(s)", summary_html)
        self.assertIn("$45,000.00", summary_html)


class TestAlertDeliveryResilience(unittest.IsolatedAsyncioTestCase):
    async def test_dedup_released_when_alert_delivery_fails_and_retried_cleanly(self) -> None:
        """If alert callback fails or returns False, dedup claim is released so next poll retries."""
        chains = build_default_chains()
        bsc = chains["bsc"]
        db = InMemoryDatabase(admin_id=100, alert_chat_id=100)
        await db.update_bot_config(priority_outgoing_enabled=True, priority_outgoing_min_usd=100.0)

        wallet_attempts = 0
        delivered_wallet_alerts: list[WalletAlert] = []

        async def _flaky_wallet_cb(alert: WalletAlert) -> bool:
            nonlocal wallet_attempts
            wallet_attempts += 1
            if wallet_attempts == 1:
                return False  # Simulate transient failure
            if wallet_attempts == 2:
                raise RuntimeError("transient transport error")
            delivered_wallet_alerts.append(alert)
            return True

        liq_attempts = 0
        delivered_liq_alerts: list[LiquidityAlert] = []

        async def _flaky_liq_cb(alert: LiquidityAlert) -> bool:
            nonlocal liq_attempts
            liq_attempts += 1
            if liq_attempts == 1:
                return False
            delivered_liq_alerts.append(alert)
            return True

        price_engine = PriceEngine(chains=chains)
        monitor = Web3LiquidityMonitor(
            chains=chains,
            db=db,
            price_engine=price_engine,
            alert_callback=_flaky_liq_cb,
            wallet_alert_callback=_flaky_wallet_cb,
        )

        now_ts = int(datetime.now(timezone.utc).timestamp())

        async def _mock_blk_ts(_c: str, _b: int) -> int:
            return now_ts

        monitor.get_block_timestamp = _mock_blk_ts  # type: ignore[method-assign]

        # 1. Wallet Priority Outgoing (>$100) fails twice -> released -> succeeds on 3rd -> deduped on 4th
        usdt_bsc = "0x55d398326f99059fF775485246999027B3197955"
        target_wallet = "0x1111111111111111111111111111111111111111"
        other_addr = "0x2222222222222222222222222222222222222222"
        wallet = WatchedWallet(
            id=1,
            chain="bsc",
            wallet_address=target_wallet,
            target_tokens=[usdt_bsc],
            min_usd_threshold=100.0,
            priority_outgoing_enabled=True,
            is_active=True,
        )
        out_log = {
            "address": usdt_bsc,
            "topics": [
                TOPIC_TRANSFER,
                encode_topic_address(target_wallet),
                encode_topic_address(other_addr),
            ],
            "data": "0x" + _encode_uint256(250 * 10**18),
            "transactionHash": "0x" + "7" * 64,
            "logIndex": "0x3",
            "blockNumber": "0x500",
        }
        await monitor._handle_wallet_transfer_log(bsc, out_log, [wallet])  # fails (False) -> released
        await monitor._handle_wallet_transfer_log(bsc, out_log, [wallet])  # raises -> released
        await monitor._handle_wallet_transfer_log(bsc, out_log, [wallet])  # succeeds -> marked sent
        await monitor._handle_wallet_transfer_log(bsc, out_log, [wallet])  # deduplicated!
        self.assertEqual(len(delivered_wallet_alerts), 1)
        self.assertTrue(delivered_wallet_alerts[0].is_priority_outgoing)

        # 2. Liquidity Mint alert fails once -> released -> succeeds on 2nd -> deduped on 3rd
        token_addr = "0x3333333333333333333333333333333333333333"
        pair_addr = "0x4444444444444444444444444444444444444444"
        tok = WatchedToken(
            id=1,
            chain="bsc",
            token_address=token_addr,
            symbol="SAFE",
            name="Safe Token",
            decimals=18,
            pair_address=pair_addr,
            min_usd_threshold=100.0,
            is_active=True,
        )

        async def _mock_eth_call(_c: str, to: str, calldata: str) -> str:
            if calldata == "0x0dfe1681":  # token0
                return "0x" + encode_address_word(token_addr)
            if calldata == "0xd21220a7":  # token1 (USDT)
                return "0x" + encode_address_word(usdt_bsc)
            if calldata == "0x0902f1ac":  # getReserves
                return (
                    "0x"
                    + _encode_uint256(10_000 * 10**18)
                    + _encode_uint256(5_000 * 10**18)
                    + _encode_uint256(1)
                )
            return "0x"

        monitor._eth_call = _mock_eth_call  # type: ignore[method-assign]
        mint_log = {
            "address": pair_addr,
            "topics": [TOPIC_MINT_V2, encode_topic_address(other_addr)],
            "data": "0x" + _encode_uint256(1000 * 10**18) + _encode_uint256(500 * 10**18),
            "transactionHash": "0x" + "8" * 64,
            "logIndex": "0x1",
            "blockNumber": "0x501",
        }
        await monitor._handle_mint_log(bsc, mint_log, [tok])  # fails (False) -> released
        await monitor._handle_mint_log(bsc, mint_log, [tok])  # succeeds -> marked sent
        await monitor._handle_mint_log(bsc, mint_log, [tok])  # deduplicated!
        self.assertEqual(len(delivered_liq_alerts), 1)
        self.assertEqual(delivered_liq_alerts[0].token_symbol, "SAFE")

    async def test_transient_price_outage_preserves_erc20_and_native_alerts_for_retry(self) -> None:
        """Transient $0 price outages must NOT permanently consume ERC-20 transfers or overwrite native baselines."""
        chains = build_default_chains()
        bsc = chains["bsc"]
        db = InMemoryDatabase(admin_id=100, alert_chat_id=100)
        delivered: list[WalletAlert] = []

        async def _capture(a: WalletAlert) -> bool:
            delivered.append(a)
            return True

        async def _noop(_a: LiquidityAlert) -> bool:
            return True

        price_engine = PriceEngine(chains=chains)
        current_prices = {"cake": Decimal("0"), "bnb": Decimal("0")}

        async def _mock_quote_price(_c: str, _addr: str) -> Decimal:
            return current_prices["cake"]

        async def _mock_native_price(_c: str) -> Decimal:
            return current_prices["bnb"]

        price_engine.get_quote_token_price_usd = _mock_quote_price  # type: ignore[method-assign]
        price_engine.get_native_price_usd = _mock_native_price  # type: ignore[method-assign]

        monitor = Web3LiquidityMonitor(
            chains=chains,
            db=db,
            price_engine=price_engine,
            alert_callback=_noop,
            wallet_alert_callback=_capture,
        )
        now_ts = int(datetime.now(timezone.utc).timestamp())

        async def _mock_blk_ts(_c: str, _b: int) -> int:
            return now_ts

        monitor.get_block_timestamp = _mock_blk_ts  # type: ignore[method-assign]

        cake_addr = "0x0E09FaBB73Bd3Ade0a17ECC321fD13a19e81cE82"
        wallet_addr = "0x5555555555555555555555555555555555555555"
        other_addr = "0x6666666666666666666666666666666666666666"
        wallet = WatchedWallet(
            id=1,
            chain="bsc",
            wallet_address=wallet_addr,
            target_tokens=[cake_addr, "NATIVE"],
            min_usd_threshold=100.0,
            priority_outgoing_enabled=True,
            is_active=True,
        )

        # Establish native baseline while BNB price is healthy ($600)
        current_prices["bnb"] = Decimal("600")
        native_bal = 10 * 10**18

        async def _mock_bal(_c: str, _a: str) -> int:
            return native_bal

        monitor.get_native_balance = _mock_bal  # type: ignore[method-assign]
        await monitor._check_wallet_native_balances(bsc, [wallet], 600)

        # Now both CAKE and BNB prices drop to $0 (transient API outage) while transfers happen!
        current_prices["cake"] = Decimal("0")
        current_prices["bnb"] = Decimal("0")
        native_bal = 12 * 10**18  # +2 BNB ($1,200)

        cake_log = {
            "address": cake_addr,
            "topics": [
                TOPIC_TRANSFER,
                encode_topic_address(other_addr),
                encode_topic_address(wallet_addr),
            ],
            "data": "0x" + _encode_uint256(500 * 10**18),
            "transactionHash": "0x" + "9" * 64,
            "logIndex": "0x0",
            "blockNumber": "0x601",
        }
        await monitor._handle_wallet_transfer_log(bsc, cake_log, [wallet])
        await monitor._check_wallet_native_balances(bsc, [wallet], 601)
        self.assertEqual(len(delivered), 0)

        # Price API recovers -> next poll delivers BOTH alerts cleanly!
        current_prices["cake"] = Decimal("3")  # 500 CAKE * $3 = $1,500
        current_prices["bnb"] = Decimal("600")  # +2 BNB * $600 = $1,200
        await monitor._handle_wallet_transfer_log(bsc, cake_log, [wallet])
        await monitor._check_wallet_native_balances(bsc, [wallet], 602)
        self.assertEqual(len(delivered), 2)
        self.assertEqual({a.token_symbol for a in delivered}, {"TKN-0E09", "BNB"})

    async def test_telegram_queue_buffers_during_restart_retries_transient_and_survives_db_blip(
        self,
    ) -> None:
        """Priority queue buffers when _app is None, retries RetryAfter/timeouts without stalling, and survives DB blips."""
        from bot.telegram_admin import RetryAfter

        settings = Settings(
            telegram_bot_token="dummy",
            admin_id=1001,
            alert_chat_id=1001,
            database_url="postgresql://postgres:pass@localhost:5432/postgres",
        )
        db = InMemoryDatabase(admin_id=1001, alert_chat_id=1001)
        await db.upsert_bot_user(chat_id=2001, username="u1", first_name="U1", is_active=True)
        await db.upsert_bot_user(chat_id=2002, username="u2", first_name="U2", is_active=True)
        await db.upsert_bot_user(chat_id=2003, username="u3", first_name="U3", is_active=True)

        watchdog = WatchdogSupervisor(db=db)
        price_engine = PriceEngine(chains=settings.chains)

        async def _noop(_a: LiquidityAlert) -> bool:
            return True

        monitor = Web3LiquidityMonitor(
            chains=settings.chains, db=db, price_engine=price_engine, alert_callback=_noop
        )
        bot = TelegramAdminBot(settings=settings, db=db, monitor=monitor, watchdog=watchdog)
        bot._send_timeout_seconds = 0.08
        bot._retry_base_delay_seconds = 0.05

        # Prime cached recipient list once, then simulate a transient DB failure on get_bot_config & list_active_bot_users
        primed = await bot._build_broadcast_recipients(include_all_admins=True)
        self.assertEqual(len(primed), 4)

        async def _broken_db(*_a: Any, **_kw: Any) -> Any:
            raise RuntimeError("transient DB outage")

        db.get_bot_config = _broken_db  # type: ignore[method-assign]
        db.list_active_bot_users = _broken_db  # type: ignore[method-assign]

        prio_alert = WalletAlert(
            direction="OUT",
            is_priority_outgoing=True,
            chain="ethereum",
            chain_name="Ethereum",
            wallet_address="0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
            wallet_label="Treasury",
            counterparty="0xbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
            token_symbol="USDT",
            token_name="Tether USD",
            token_address="0xdAC17F958D2ee523a2206206994597C13D831ec7",
            amount=Decimal("250"),
            amount_usd=Decimal("250"),
            threshold_usd=100.0,
            tx_hash="0x" + "d" * 64,
            log_index=0,
            block_number=21_500_000,
            block_timestamp="2026-12-10T06:00:00+00:00",
            explorer_url="https://etherscan.io",
        )

        # 1. While bot._app is None (restarting), alert MUST be buffered in queue (not dropped!) even during DB blip!
        bot._app = None
        buffered_ok = await bot.send_wallet_alert(prio_alert)
        self.assertTrue(buffered_ok)
        self.assertEqual(bot._alert_queue.qsize(), 1)

        # 2. Attach Telegram app with mixed transient failures:
        #    - 1001: succeeds immediately
        #    - 2001: RetryAfter(0.05) twice, then succeeds!
        #    - 2002: hangs (triggers 0.08s socket timeout) 3 times on round 0 -> succeeds on delayed retry round 1!
        #    - 2003: permanent Forbidden -> deactivated, never retried!
        attempts_by_chat: dict[int, int] = {}
        delivered_chats: list[int] = []

        class _FlakyTelegramBot:
            async def send_message(self, *, chat_id: int, text: str, **_kw: Any) -> None:
                attempts_by_chat[chat_id] = attempts_by_chat.get(chat_id, 0) + 1
                cnt = attempts_by_chat[chat_id]
                if chat_id == 2001 and cnt <= 2:
                    raise RetryAfter(0.05)
                if chat_id == 2002 and cnt <= 3:
                    await asyncio.sleep(5.0)  # triggers _send_timeout_seconds=0.08
                if chat_id == 2003:
                    raise Exception("Forbidden: bot was blocked by the user")
                delivered_chats.append(chat_id)

        class _FakeApp:
            bot = _FlakyTelegramBot()

        bot._queue_worker_task = asyncio.create_task(bot._run_alert_queue_worker())
        await asyncio.sleep(0.05)
        bot._app = _FakeApp()

        # Wait until initial delivery + delayed retry for 2002 complete cleanly
        deadline = asyncio.get_running_loop().time() + 4.0
        while set(delivered_chats) != {1001, 2001, 2002} and asyncio.get_running_loop().time() < deadline:
            await asyncio.sleep(0.05)

        bot._queue_worker_task.cancel()
        try:
            await bot._queue_worker_task
        except asyncio.CancelledError:
            pass
        for t in list(bot._broadcast_tasks):
            t.cancel()
        if bot._broadcast_tasks:
            await asyncio.gather(*bot._broadcast_tasks, return_exceptions=True)

        self.assertEqual(sorted(delivered_chats), [1001, 2001, 2002])
        self.assertEqual(attempts_by_chat[2003], 1)  # Permanent Forbidden never retried
        u3 = await db.get_bot_user(2003)
        assert u3 is not None
        self.assertFalse(u3.is_active)

        # Internal owner alerts remain muted by default
        self.assertFalse(await bot.send_owner_alert("Internal watchdog warning"))

    async def test_public_notifications_admin_toggle_on_off_and_broadcast_filtering(self) -> None:
        """Admin ON/OFF toggle controls public bot_users delivery while preserving admin/channel alerts."""
        import bot.telegram_admin as tg_mod

        settings = Settings(
            telegram_bot_token="dummy",
            admin_id=1001,
            alert_chat_id=-100555,
            database_url="postgresql://postgres:pass@localhost:5432/postgres",
            public_notifications_enabled=True,
        )
        db = InMemoryDatabase(admin_id=1001, alert_chat_id=-100555)
        await db.add_bot_admin(user_id=1002, label="SubAdmin", added_by=1001)
        await db.upsert_bot_user(chat_id=7001, username="pub1", first_name="P1", is_active=True)
        await db.upsert_bot_user(chat_id=7002, username="pub2", first_name="P2", is_active=True)

        pe = PriceEngine(chains=settings.chains)

        async def _noop(_a: LiquidityAlert) -> bool:
            return True

        w3 = Web3LiquidityMonitor(chains=settings.chains, db=db, price_engine=pe, alert_callback=_noop)
        bot = TelegramAdminBot(
            settings=settings, db=db, monitor=w3, watchdog=WatchdogSupervisor(db=db)
        )
        await bot.refresh_admin_cache()

        sent_to: list[int] = []

        class _FakeBot:
            async def send_message(self, *, chat_id: int, text: str, **_kw: Any) -> None:
                sent_to.append(chat_id)

        class _FakeApp:
            bot = _FakeBot()

        bot._app = _FakeApp()

        liq_alert = LiquidityAlert(
            event_type="LIQUIDITY_ADDED",
            chain="bsc",
            chain_name="BNB Smart Chain",
            token_address="0x1111111111111111111111111111111111111111",
            token_symbol="RADAR",
            token_name="Radar Token",
            dex_name="PancakeSwap V2",
            pair_address="0x2222222222222222222222222222222222222222",
            quote_symbol="BNB",
            added_quote_amount=Decimal("5"),
            added_token_amount=Decimal("10000"),
            added_usd=Decimal("3000"),
            total_pool_usd=Decimal("15000"),
            tx_hash="0x" + "a" * 64,
            log_index=0,
            block_number=100,
            explorer_url="https://bscscan.com",
            dexscreener_chain="bsc",
        )
        prio_out_alert = WalletAlert(
            direction="OUT",
            is_priority_outgoing=True,
            chain="bsc",
            chain_name="BNB Smart Chain",
            wallet_address="0x3333333333333333333333333333333333333333",
            wallet_label="Treasury",
            counterparty="0x4444444444444444444444444444444444444444",
            token_symbol="USDT",
            token_name="Tether USD",
            token_address="0x55d398326f99059fF775485246999027B3197955",
            amount=Decimal("250"),
            amount_usd=Decimal("250"),
            threshold_usd=100.0,
            tx_hash="0x" + "b" * 64,
            log_index=1,
            block_number=101,
            block_timestamp=datetime.now(timezone.utc).isoformat(),
            explorer_url="https://bscscan.com",
        )

        # 1. Default ON -> public users (7001, 7002) receive liquidity & priority alerts
        await bot.send_liquidity_alert(liq_alert)
        if bot._broadcast_tasks:
            await asyncio.gather(*list(bot._broadcast_tasks))
        self.assertEqual(sorted(sent_to), [-100555, 7001, 7002])

        sent_to.clear()
        await bot.send_wallet_alert(prio_out_alert)
        if bot._broadcast_tasks:
            await asyncio.gather(*list(bot._broadcast_tasks))
        self.assertEqual(sorted(sent_to), [-100555, 1001, 1002, 7001, 7002])

        # Helper fake Update/Context/Query objects
        class _FakeMsg:
            def __init__(self) -> None:
                self.replies: list[str] = []

            async def reply_text(self, text: str = "", **_kw: Any) -> None:
                self.replies.append(text)

        class _FakeUser:
            def __init__(self, uid: int) -> None:
                self.id = uid
                self.username = f"u{uid}"
                self.first_name = f"User{uid}"

        class _FakeUpdate:
            def __init__(self, uid: int, query: Any = None) -> None:
                self.effective_user = _FakeUser(uid)
                self.effective_message = _FakeMsg()
                self.callback_query = query

        class _FakeCtx:
            def __init__(self, args: list[str]) -> None:
                self.args = args

        # 2. Regular public user CANNOT run /public off
        pub_upd = _FakeUpdate(7001)
        await bot._cmd_public_notifications(pub_upd, _FakeCtx(["off"]))
        self.assertTrue(any("Access denied" in r for r in pub_upd.effective_message.replies))
        cfg = await db.get_bot_config()
        assert cfg is not None
        self.assertTrue(cfg.public_notifications_enabled)

        # 3. Sub-Admin turns OFF public notifications via `/public off`
        adm_upd = _FakeUpdate(1002)
        await bot._cmd_public_notifications(adm_upd, _FakeCtx(["off"]))
        self.assertTrue(any("🔴 OFF" in r for r in adm_upd.effective_message.replies))
        cfg = await db.get_bot_config()
        assert cfg is not None
        self.assertFalse(cfg.public_notifications_enabled)

        # When OFF -> public users receive ZERO alerts; primary alert chat & admins STILL receive!
        sent_to.clear()
        await bot.send_liquidity_alert(liq_alert)
        if bot._broadcast_tasks:
            await asyncio.gather(*list(bot._broadcast_tasks))
        self.assertEqual(sent_to, [-100555])

        sent_to.clear()
        await bot.send_wallet_alert(prio_out_alert)
        if bot._broadcast_tasks:
            await asyncio.gather(*list(bot._broadcast_tasks))
        self.assertEqual(sorted(sent_to), [-100555, 1001, 1002])

        # 4. Toggle back ON via inline callback `set:pub_toggle`
        class _Btn:
            def __init__(self, text: str, callback_data: str = "") -> None:
                self.text = text
                self.callback_data = callback_data

        class _Markup:
            def __init__(self, rows: list[list[Any]]) -> None:
                self.inline_keyboard = rows

        class _FakeQuery:
            def __init__(self, data: str) -> None:
                self.data = data
                self.answered: list[str] = []
                self.edits: list[str] = []
                self.message = _FakeMsg()

            async def answer(self, text: str = "", **_kw: Any) -> None:
                self.answered.append(text)

            async def edit_message_text(self, text: str = "", **_kw: Any) -> None:
                self.edits.append(text)

        with patch.object(tg_mod, "InlineKeyboardButton", _Btn), patch.object(
            tg_mod, "InlineKeyboardMarkup", _Markup
        ), patch.object(tg_mod, "ParseMode", type("_PM", (), {"HTML": "HTML"})):
            # Non-admin blocked from set:pub_toggle
            pub_q = _FakeQuery("set:pub_toggle")
            await bot._on_callback(_FakeUpdate(7001, query=pub_q), _FakeCtx([]))
            self.assertTrue(any("Admin access required" in a for a in pub_q.answered))
            self.assertFalse((await db.get_bot_config()).public_notifications_enabled)  # type: ignore[union-attr]

            # Owner toggles back ON via set:pub_toggle
            own_q = _FakeQuery("set:pub_toggle")
            await bot._on_callback(_FakeUpdate(1001, query=own_q), _FakeCtx([]))
            self.assertTrue((await db.get_bot_config()).public_notifications_enabled)  # type: ignore[union-attr]
            self.assertTrue(any("Public Notifications:</b> 🟢 ON" in e for e in own_q.edits))

        # Public users receive alerts again immediately!
        sent_to.clear()
        await bot.send_liquidity_alert(liq_alert)
        if bot._broadcast_tasks:
            await asyncio.gather(*list(bot._broadcast_tasks))
        self.assertEqual(sorted(sent_to), [-100555, 7001, 7002])

    async def test_audit_null_config_lazy_pg_migration_cache_warming_and_stale_callbacks(self) -> None:
        """Verify null DB values, lazy Postgres migration, startup cache warming, and stale callback safety."""
        import bot.telegram_admin as tg_mod
        from bot.models import BotConfig

        # 1. BotConfig.from_dict safely handles SQL NULLs without TypeError or silently disabling toggles
        cfg_from_nulls = BotConfig.from_dict(
            {
                "id": None,
                "admin_id": 1001,
                "alert_chat_id": -100777,
                "default_min_usd": None,
                "priority_outgoing_enabled": None,
                "priority_outgoing_min_usd": None,
                "public_notifications_enabled": None,
            }
        )
        self.assertEqual(cfg_from_nulls.id, 1)
        self.assertEqual(cfg_from_nulls.default_min_usd, 1000.0)
        self.assertTrue(cfg_from_nulls.priority_outgoing_enabled)
        self.assertEqual(cfg_from_nulls.priority_outgoing_min_usd, 500.0)
        self.assertTrue(cfg_from_nulls.public_notifications_enabled)

        # Explicit False is strictly respected
        cfg_false = BotConfig.from_dict(
            {
                "admin_id": 1001,
                "alert_chat_id": -100777,
                "public_notifications_enabled": False,
                "priority_outgoing_enabled": False,
            }
        )
        self.assertFalse(cfg_false.public_notifications_enabled)
        self.assertFalse(cfg_false.priority_outgoing_enabled)

        # 2. PostgresDatabase lazily migrates missing public_notifications_enabled column on first query
        migrated = False

        class _LegacyConn:
            async def execute(self, sql: str, *_a: Any) -> str:
                nonlocal migrated
                if "ADD COLUMN IF NOT EXISTS public_notifications_enabled" in sql:
                    migrated = True
                return "ALTER TABLE"

            async def fetchrow(self, sql: str, *_a: Any) -> Any:
                if not migrated and "public_notifications_enabled" in sql:
                    raise RuntimeError('column "public_notifications_enabled" does not exist')
                return {
                    "id": 1,
                    "admin_id": 1001,
                    "alert_chat_id": -100777,
                    "default_min_usd": 1000.0,
                    "priority_outgoing_enabled": True,
                    "priority_outgoing_min_usd": 500.0,
                    "public_notifications_enabled": False,
                    "updated_at": datetime.now(timezone.utc),
                }

        class _LegacyPool:
            _closed = False

            @asynccontextmanager
            async def acquire(self) -> Any:
                yield _LegacyConn()

        pg_db = PostgresDatabase("postgresql://postgres:pw@localhost:5432/postgres", max_retries=1)
        pg_db._pool = _LegacyPool()
        loaded_cfg = await pg_db.get_bot_config()
        self.assertTrue(migrated)
        assert loaded_cfg is not None
        self.assertFalse(loaded_cfg.public_notifications_enabled)

        # 3. Startup refresh_admin_cache warms public_notifications_enabled=False & alert_chat_id so DB blip never leaks!
        settings = Settings(
            telegram_bot_token="dummy",
            admin_id=1001,
            alert_chat_id=1001,
            database_url="postgresql://postgres:pass@localhost:5432/postgres",
            public_notifications_enabled=True,  # Env default is True, but DB has False + custom chat!
        )
        db = InMemoryDatabase(admin_id=1001, alert_chat_id=-100999)
        await db.update_bot_config(alert_chat_id=-100999, public_notifications_enabled=False)
        await db.upsert_bot_user(chat_id=7777, username="pub", first_name="Pub", is_active=True)
        saved_w = await db.upsert_watched_wallet(
            WatchedWallet(
                id=None,
                chain="bsc",
                wallet_address="0x3333333333333333333333333333333333333333",
                label="Vault",
                target_tokens=["ALL"],
                min_usd_threshold=500.0,
            )
        )
        pe = PriceEngine(chains=settings.chains)

        async def _noop(_a: LiquidityAlert) -> bool:
            return True

        w3 = Web3LiquidityMonitor(chains=settings.chains, db=db, price_engine=pe, alert_callback=_noop)
        bot = TelegramAdminBot(
            settings=settings, db=db, monitor=w3, watchdog=WatchdogSupervisor(db=db)
        )
        await bot.refresh_admin_cache()
        self.assertFalse(bot._cached_public_notifications_enabled)
        self.assertEqual(bot._cached_primary_chat_id, -100999)

        # Simulate DB outage on bot_config during broadcast & public user status check
        orig_get_cfg = db.get_bot_config

        async def _failing_get_cfg() -> Any:
            raise RuntimeError("transient DB blip")

        db.get_bot_config = _failing_get_cfg  # type: ignore[method-assign]
        recipients = await bot._build_broadcast_recipients(include_all_admins=False)
        # MUST NOT leak to public user 7777; MUST keep custom alert_chat_id -100999!
        self.assertEqual(recipients, [(-100999, False)])

        # _render_public_user_text also survives transient DB blip cleanly
        pub_txt = await bot._render_public_user_text("Pub", is_active=True)
        self.assertIn("Currently paused by administrators", pub_txt)
        db.get_bot_config = orig_get_cfg  # type: ignore[method-assign]

        # 4. Null effective_message / callback_query and stale legacy wal:tx callbacks never crash
        class _NullUpdate:
            effective_user = type("_U", (), {"id": 1001})()
            effective_message = None
            callback_query = None

        await bot._cmd_public_notifications(_NullUpdate(), None)  # type: ignore[arg-type]
        await bot._cmd_nfxcf_count(_NullUpdate(), None)  # type: ignore[arg-type]
        await bot._on_callback(_NullUpdate(), None)  # type: ignore[arg-type]

        class _Btn:
            def __init__(self, text: str, callback_data: str = "") -> None:
                self.text = text
                self.callback_data = callback_data

        class _Markup:
            def __init__(self, rows: list[list[Any]]) -> None:
                self.inline_keyboard = rows

        class _StaleQuery:
            def __init__(self, data: str) -> None:
                self.data = data
                self.edits: list[str] = []

            async def answer(self, *_a: Any, **_kw: Any) -> None:
                return None

            async def edit_message_text(self, text: str = "", **_kw: Any) -> None:
                self.edits.append(text)

        with patch.object(tg_mod, "InlineKeyboardButton", _Btn), patch.object(
            tg_mod, "InlineKeyboardMarkup", _Markup
        ):
            assert saved_w.id is not None
            sq = _StaleQuery(f"wal:tx:{saved_w.id}:24:0")
            stale_upd = type(
                "_U2",
                (),
                {
                    "effective_user": type("_User", (), {"id": 1001})(),
                    "effective_message": None,
                    "callback_query": sq,
                },
            )()
            await bot._on_callback(stale_upd, None)  # type: ignore[arg-type]
            self.assertTrue(any("Target Wallet Details" in e for e in sq.edits))

            # nFXCF nav keyboard includes Main Menu return button for admins
            nfxcf_kb = bot._nfxcf_nav_keyboard("count")
            nfxcf_cbs = [b.callback_data for row in nfxcf_kb.inline_keyboard for b in row]
            self.assertIn("menu:home", nfxcf_cbs)

            # Toggling public notifications clears any stale active text flow
            bot._flows[1001] = tg_mod._AdminFlowState(mode="set_default_min")
            tq = _StaleQuery("set:pub_toggle")
            tog_upd = type(
                "_U3",
                (),
                {
                    "effective_user": type("_User", (), {"id": 1001})(),
                    "effective_message": None,
                    "callback_query": tq,
                },
            )()
            await bot._on_callback(tog_upd, None)  # type: ignore[arg-type]
            self.assertNotIn(1001, bot._flows)

    async def test_structured_inline_keyboard_layout_and_submenu_routing(self) -> None:
        """Verify compact 2-column hub grid, focused sub-menus, preserved callback_data, and admin gating."""
        import bot.telegram_admin as tg_mod

        settings = Settings(
            telegram_bot_token="dummy",
            admin_id=1001,
            alert_chat_id=-100555,
            database_url="postgresql://postgres:pass@localhost:5432/postgres",
        )
        db = InMemoryDatabase(admin_id=1001, alert_chat_id=-100555)
        await db.add_bot_admin(user_id=1002, label="SubAdmin1", added_by=1001)
        await db.add_bot_admin(user_id=1003, label="SubAdmin2", added_by=1001)
        for i in range(1, 4):
            await db.upsert_watched_token(
                WatchedToken(
                    id=None,
                    chain="bsc",
                    token_address=f"0x{i:040x}",
                    symbol=f"TOK{i}",
                    name=f"Token {i}",
                    decimals=18,
                    min_usd_threshold=500.0,
                )
            )
            await db.upsert_watched_wallet(
                WatchedWallet(
                    id=None,
                    chain="bsc",
                    wallet_address=f"0x{(i + 10):040x}",
                    label=f"Wallet{i}",
                    target_tokens=["ALL"],
                    min_usd_threshold=500.0,
                )
            )

        pe = PriceEngine(chains=settings.chains)

        async def _noop(_a: LiquidityAlert) -> bool:
            return True

        w3 = Web3LiquidityMonitor(chains=settings.chains, db=db, price_engine=pe, alert_callback=_noop)
        bot = TelegramAdminBot(
            settings=settings,
            db=db,
            monitor=w3,
            watchdog=WatchdogSupervisor(db=db),
            nfxcf_monitor=object(),
        )
        await bot.refresh_admin_cache()

        class _Btn:
            def __init__(self, text: str, callback_data: str = "") -> None:
                self.text = text
                self.callback_data = callback_data

        class _Markup:
            def __init__(self, rows: list[list[Any]]) -> None:
                self.inline_keyboard = rows

        class _Query:
            def __init__(self, data: str) -> None:
                self.data = data
                self.answered: list[str] = []
                self.edits: list[tuple[str, Any]] = []

            async def answer(self, text: str = "", **_kw: Any) -> None:
                self.answered.append(text)

            async def edit_message_text(
                self, text: str = "", reply_markup: Any = None, **_kw: Any
            ) -> None:
                self.edits.append((text, reply_markup))

        def _make_upd(uid: int, q: _Query) -> Any:
            return type(
                "_Upd",
                (),
                {
                    "effective_user": type("_U", (), {"id": uid})(),
                    "effective_message": None,
                    "callback_query": q,
                },
            )()

        with patch.object(tg_mod, "InlineKeyboardButton", _Btn), patch.object(
            tg_mod, "InlineKeyboardMarkup", _Markup
        ):
            # 1. Compact 3-row 2-column Main Menu for Owner (no cluttered 6-row dump)
            owner_kb = bot._main_menu_keyboard(is_owner=True)
            self.assertEqual(len(owner_kb.inline_keyboard), 3)
            self.assertEqual(
                [[b.callback_data for b in row] for row in owner_kb.inline_keyboard],
                [
                    ["menu:sec_tokens", "menu:sec_wallets"],
                    ["menu:settings", "menu:health"],
                    ["nfxcf:count", "adm:list"],
                ],
            )

            # Sub-Admin sees nFXCF tool tile but NEVER adm:list
            sub_kb = bot._main_menu_keyboard(is_owner=False)
            self.assertEqual(
                [[b.callback_data for b in row] for row in sub_kb.inline_keyboard],
                [
                    ["menu:sec_tokens", "menu:sec_wallets"],
                    ["menu:settings", "menu:health"],
                    ["nfxcf:count"],
                ],
            )

            # Public user keyboard is a crisp single 2-column row
            pub_kb = bot._public_user_keyboard(is_active=True)
            self.assertEqual(len(pub_kb.inline_keyboard), 1)
            self.assertEqual(
                [b.callback_data for b in pub_kb.inline_keyboard[0]],
                ["usr:toggle", "usr:status"],
            )

            # 2. All focused sub-menus route cleanly for admins & preserve every callback_data
            expected_submenus = {
                "menu:sec_tokens": {"menu:add", "menu:watchlist:0", "menu:live_all", "menu:quick_check", "menu:home"},
                "menu:sec_wallets": {"menu:add_wallet", "menu:wallets:0", "menu:sec_alerts", "menu:home"},
                "menu:settings": {"set:pub_toggle", "set:prio_toggle", "menu:sec_public", "menu:sec_alerts", "set:test_alert", "menu:home"},
                "menu:sec_public": {"set:pub_toggle", "set:alert_chat", "set:test_alert", "menu:settings", "menu:home"},
                "menu:sec_alerts": {"set:default_min", "set:prio_min", "set:prio_toggle", "menu:settings", "menu:home"},
            }
            for cb_data, expected_cbs in expected_submenus.items():
                # Non-admin MUST be blocked from every sub-menu
                q_pub = _Query(cb_data)
                await bot._on_callback(_make_upd(7777, q_pub), None)  # type: ignore[arg-type]
                self.assertTrue(any("Admin access required" in a for a in q_pub.answered))
                self.assertEqual(q_pub.edits, [])

                # Sub-Admin succeeds and gets balanced <=2-column inline rows
                q_adm = _Query(cb_data)
                await bot._on_callback(_make_upd(1002, q_adm), None)  # type: ignore[arg-type]
                self.assertEqual(len(q_adm.edits), 1)
                _txt, kb = q_adm.edits[0]
                self.assertTrue(all(len(row) <= 2 for row in kb.inline_keyboard))
                actual_cbs = {b.callback_data for row in kb.inline_keyboard for b in row}
                self.assertEqual(actual_cbs, expected_cbs)

            # 3. Watchlist, Target Wallets, and Admin Management pack items in 2-column grids
            _, wl_kb = await bot._build_watchlist_view(0)
            self.assertEqual(len(wl_kb.inline_keyboard[0]), 2)  # TOK1 | TOK2 in first row
            self.assertEqual(len(wl_kb.inline_keyboard[1]), 1)  # TOK3 in second row

            _, wal_kb = await bot._build_wallet_list_view(0)
            self.assertEqual(len(wal_kb.inline_keyboard[0]), 2)  # Wallet1 | Wallet2
            self.assertEqual(len(wal_kb.inline_keyboard[1]), 1)  # Wallet3

            _, adm_kb = await bot._build_admin_management_view()
            self.assertEqual(len(adm_kb.inline_keyboard[0]), 2)  # SubAdmin1 | SubAdmin2

    async def test_bottom_reply_keyboard_layout_routing_and_permissions(self) -> None:
        """Verify bottom ReplyKeyboardMarkup docking on /start & /admin, text button routing, and role isolation."""
        import bot.telegram_admin as tg_mod

        settings = Settings(
            telegram_bot_token="dummy",
            admin_id=1001,
            alert_chat_id=-100555,
            database_url="postgresql://postgres:pass@localhost:5432/postgres",
        )
        db = InMemoryDatabase(admin_id=1001, alert_chat_id=-100555)
        await db.add_bot_admin(user_id=1002, label="SubAdmin", added_by=1001)
        pe = PriceEngine(chains=settings.chains)

        async def _noop(_a: LiquidityAlert) -> bool:
            return True

        w3 = Web3LiquidityMonitor(chains=settings.chains, db=db, price_engine=pe, alert_callback=_noop)

        class _StubNfxcf:
            async def get_metrics(self) -> Any:
                from bot.nfxcf_monitor import NfxcfMetrics

                return NfxcfMetrics(unique_participants=123, mint_events=125)

        bot = TelegramAdminBot(
            settings=settings,
            db=db,
            monitor=w3,
            watchdog=WatchdogSupervisor(db=db),
            nfxcf_monitor=_StubNfxcf(),
        )
        await bot.refresh_admin_cache()

        class _InlineBtn:
            def __init__(self, text: str, callback_data: str = "") -> None:
                self.text = text
                self.callback_data = callback_data

        class _InlineMarkup:
            def __init__(self, rows: list[list[Any]]) -> None:
                self.inline_keyboard = rows

        class _ReplyBtn:
            def __init__(self, text: str) -> None:
                self.text = text

        class _ReplyMarkup:
            def __init__(
                self,
                keyboard: list[list[Any]],
                *,
                resize_keyboard: bool = False,
                is_persistent: bool = False,
            ) -> None:
                self.keyboard = keyboard
                self.resize_keyboard = resize_keyboard
                self.is_persistent = is_persistent

        class _FakeMsg:
            def __init__(self, text: str = "") -> None:
                self.text = text
                self.replies: list[tuple[str, Any]] = []

            async def reply_text(self, text: str = "", reply_markup: Any = None, **_kw: Any) -> None:
                self.replies.append((text, reply_markup))

        def _make_text_update(uid: int, text: str = "") -> Any:
            return type(
                "_Upd",
                (),
                {
                    "effective_user": type("_U", (), {"id": uid, "username": f"u{uid}", "first_name": f"U{uid}"})(),
                    "effective_chat": type("_C", (), {"id": uid, "type": "private"})(),
                    "effective_message": _FakeMsg(text),
                    "callback_query": None,
                },
            )()

        with patch.object(tg_mod, "InlineKeyboardButton", _InlineBtn), patch.object(
            tg_mod, "InlineKeyboardMarkup", _InlineMarkup
        ), patch.object(tg_mod, "KeyboardButton", _ReplyBtn), patch.object(
            tg_mod, "ReplyKeyboardMarkup", _ReplyMarkup
        ):
            # 1. Owner /start receives bottom ReplyKeyboardMarkup (resize_keyboard=True) with all 3 rows
            own_start = _make_text_update(1001, "/start")
            await bot._cmd_start(own_start, None)  # type: ignore[arg-type]
            self.assertEqual(len(own_start.effective_message.replies), 1)
            _, own_rk = own_start.effective_message.replies[0]
            self.assertIsInstance(own_rk, _ReplyMarkup)
            self.assertTrue(own_rk.resize_keyboard)
            self.assertTrue(own_rk.is_persistent)
            self.assertEqual(
                [[b.text for b in row] for row in own_rk.keyboard],
                [
                    [tg_mod.BTN_TOKENS_HUB, tg_mod.BTN_WALLETS_HUB],
                    [tg_mod.BTN_SETTINGS_HUB, tg_mod.BTN_SYSTEM_HEALTH],
                    [tg_mod.BTN_NFXCF_COUNTER, tg_mod.BTN_MANAGE_ADMINS],
                ],
            )

            # 2. Sub-Admin /admin gets bottom ReplyKeyboardMarkup WITHOUT Manage Admins
            sub_admin = _make_text_update(1002, "/admin")
            await bot._cmd_admin(sub_admin, None)  # type: ignore[arg-type]
            _, sub_rk = sub_admin.effective_message.replies[0]
            self.assertIsInstance(sub_rk, _ReplyMarkup)
            self.assertEqual(
                [[b.text for b in row] for row in sub_rk.keyboard],
                [
                    [tg_mod.BTN_TOKENS_HUB, tg_mod.BTN_WALLETS_HUB],
                    [tg_mod.BTN_SETTINGS_HUB, tg_mod.BTN_SYSTEM_HEALTH],
                    [tg_mod.BTN_NFXCF_COUNTER],
                ],
            )

            # 3. Public user /start gets bottom ReplyKeyboardMarkup with ONLY public buttons (no admin/nFXCF)
            pub_start = _make_text_update(7777, "/start")
            await bot._cmd_start(pub_start, None)  # type: ignore[arg-type]
            _, pub_rk = pub_start.effective_message.replies[0]
            self.assertIsInstance(pub_rk, _ReplyMarkup)
            self.assertTrue(pub_rk.resize_keyboard)
            self.assertEqual(
                [[b.text for b in row] for row in pub_rk.keyboard],
                [[tg_mod.BTN_PUBLIC_PAUSE, tg_mod.BTN_PUBLIC_STATUS]],
            )

            # 4. Public user taps Pause Alerts -> bot_users deactivated & bottom keyboard flips to Resume Alerts
            pub_pause = _make_text_update(7777, tg_mod.BTN_PUBLIC_PAUSE)
            await bot._on_text(pub_pause, None)  # type: ignore[arg-type]
            u_pub = await db.get_bot_user(7777)
            assert u_pub is not None
            self.assertFalse(u_pub.is_active)
            _, paused_rk = pub_pause.effective_message.replies[0]
            self.assertEqual(paused_rk.keyboard[0][0].text, tg_mod.BTN_PUBLIC_RESUME)

            # Public user taps Resume Alerts -> reactivated cleanly
            pub_resume = _make_text_update(7777, tg_mod.BTN_PUBLIC_RESUME)
            await bot._on_text(pub_resume, None)  # type: ignore[arg-type]
            self.assertTrue((await db.get_bot_user(7777)).is_active)  # type: ignore[union-attr]

            # 5. Public user tapping ANY Admin / Owner / nFXCF bottom button is strictly denied!
            for restricted_btn in (
                tg_mod.BTN_TOKENS_HUB,
                tg_mod.BTN_WALLETS_HUB,
                tg_mod.BTN_SETTINGS_HUB,
                tg_mod.BTN_SYSTEM_HEALTH,
                tg_mod.BTN_NFXCF_COUNTER,
                tg_mod.BTN_MANAGE_ADMINS,
            ):
                upd_denied = _make_text_update(7777, restricted_btn)
                await bot._on_text(upd_denied, None)  # type: ignore[arg-type]
                self.assertTrue(
                    any("Access denied" in txt for txt, _ in upd_denied.effective_message.replies),
                    f"Public user was not denied for {restricted_btn}",
                )

            # 6. Sub-Admin tapping bottom buttons routes cleanly & cancels any stale active input flow
            bot._flows[1002] = tg_mod._AdminFlowState(mode="add_addr", chain="bsc")
            sub_tok = _make_text_update(1002, tg_mod.BTN_TOKENS_HUB)
            await bot._on_text(sub_tok, None)  # type: ignore[arg-type]
            self.assertNotIn(1002, bot._flows)
            self.assertIn("Liquidity &amp; Token Radar", sub_tok.effective_message.replies[0][0])

            sub_nfxcf = _make_text_update(1002, tg_mod.BTN_NFXCF_COUNTER)
            await bot._on_text(sub_nfxcf, None)  # type: ignore[arg-type]
            self.assertIn("123", sub_nfxcf.effective_message.replies[0][0])

            # Sub-Admin is denied Owner-only Manage Admins bottom button
            sub_adm = _make_text_update(1002, tg_mod.BTN_MANAGE_ADMINS)
            await bot._on_text(sub_adm, None)  # type: ignore[arg-type]
            self.assertIn("Only the Bot Owner", sub_adm.effective_message.replies[0][0])

            # Owner succeeds on Manage Admins bottom button
            own_adm = _make_text_update(1001, tg_mod.BTN_MANAGE_ADMINS)
            await bot._on_text(own_adm, None)  # type: ignore[arg-type]
            self.assertIn("Admin Role Management", own_adm.effective_message.replies[0][0])

    async def test_notification_delivery_audit_fixes_cursor_fallback_and_toggle_isolation(self) -> None:
        """Verify cursor retention on deferred alerts, reserve baseline preservation, HTML fallback, and queue toggle."""
        settings = Settings(
            telegram_bot_token="dummy",
            admin_id=1001,
            alert_chat_id=1001,
            database_url="postgresql://postgres:pass@localhost:5432/postgres",
            public_notifications_enabled=True,
        )
        db = InMemoryDatabase(admin_id=1001, alert_chat_id=1001)
        # Owner ran /start (also in bot_users) + public subscriber 7777
        await db.upsert_bot_user(chat_id=1001, username="owner", first_name="Owner", is_active=True)
        await db.upsert_bot_user(chat_id=7777, username="pub", first_name="Pub", is_active=True)
        pe = PriceEngine(chains=settings.chains)

        async def _noop(_a: LiquidityAlert) -> bool:
            return True

        w3 = Web3LiquidityMonitor(chains=settings.chains, db=db, price_engine=pe, alert_callback=_noop)
        bot = TelegramAdminBot(
            settings=settings, db=db, monitor=w3, watchdog=WatchdogSupervisor(db=db)
        )

        # 1. Startup refresh_admin_cache warms active subscribers & privileged chats are NOT tagged is_user_dm
        await bot.refresh_admin_cache()
        self.assertEqual(sorted(bot._cached_active_user_ids), [1001, 7777])
        recs = await bot._build_broadcast_recipients(include_all_admins=True)
        self.assertEqual(recs, [(1001, False), (7777, True)])

        # 2. Buffered alert respects public_notifications_enabled toggled OFF BEFORE Telegram reconnects!
        bot._app = None
        alert = LiquidityAlert(
            event_type="LIQUIDITY_ADDED",
            chain="bsc",
            chain_name="BNB Smart Chain",
            token_address="0x1111111111111111111111111111111111111111",
            token_symbol="RADAR",
            token_name="Radar",
            dex_name="PancakeSwap V2",
            pair_address="0x2222222222222222222222222222222222222222",
            quote_symbol="BNB",
            added_quote_amount=Decimal("2"),
            added_token_amount=Decimal("1000"),
            added_usd=Decimal("1200"),
            total_pool_usd=Decimal("5000"),
            tx_hash="0x" + "1" * 64,
            log_index=0,
            block_number=100,
            explorer_url="https://bscscan.com",
            dexscreener_chain="bsc",
        )
        buffered = await bot.send_liquidity_alert(alert)
        self.assertTrue(buffered)
        self.assertEqual(bot._alert_queue.qsize(), 1)

        # Admin turns Public Notifications OFF while alert is still buffered
        await db.update_bot_config(public_notifications_enabled=False)
        bot._cached_public_notifications_enabled = False

        sent_records: list[tuple[int, Optional[str], str]] = []
        reject_html_once = True

        class _SmartFakeBot:
            async def send_message(
                self, *, chat_id: int, text: str, parse_mode: Optional[str] = None, **_kw: Any
            ) -> None:
                nonlocal reject_html_once
                if reject_html_once and parse_mode == "HTML":
                    reject_html_once = False
                    raise Exception("BadRequest: Can't parse entities: unsupported start tag")
                sent_records.append((chat_id, parse_mode, text))

        class _FakeApp:
            bot = _SmartFakeBot()

        bot._app = _FakeApp()
        worker = asyncio.create_task(bot._run_alert_queue_worker())
        bot._queue_worker_task = worker
        try:
            await asyncio.wait_for(bot._alert_queue.join(), timeout=2.0)
        finally:
            worker.cancel()
            try:
                await worker
            except asyncio.CancelledError:
                pass
            bot._queue_worker_task = None

        # Only Owner (1001) received it via plain-text fallback after HTML BadRequest; public 7777 was muted!
        self.assertEqual(len(sent_records), 1)
        self.assertEqual(sent_records[0][0], 1001)
        self.assertIsNone(sent_records[0][1])
        self.assertIn("RADAR", sent_records[0][2])

        # 3. Permanent failure for ALL recipients with running queue worker MUST return False (no false positive!)
        class _AlwaysForbiddenBot:
            async def send_message(self, **_kw: Any) -> None:
                raise Exception("Forbidden: bot was blocked by the user")

        bot._app = type("_AppF", (), {"bot": _AlwaysForbiddenBot()})()
        idle_worker = asyncio.create_task(asyncio.sleep(10.0))
        bot._queue_worker_task = idle_worker
        try:
            ok_perm_fail = await bot.send_liquidity_alert(alert)
            self.assertFalse(ok_perm_fail)
        finally:
            idle_worker.cancel()
            try:
                await idle_worker
            except asyncio.CancelledError:
                pass
            bot._queue_worker_task = None

        # 4. Block cursor is RETAINED when wallet alert delivery fails transiently, so next poll retries & succeeds!
        w_addr = "0x3333333333333333333333333333333333333333"
        other_addr = "0x4444444444444444444444444444444444444444"
        usdt_bsc = "0x55d398326f99059fF775485246999027B3197955"
        await db.upsert_watched_wallet(
            WatchedWallet(
                id=None,
                chain="bsc",
                wallet_address=w_addr,
                label="Treasury",
                target_tokens=[usdt_bsc],
                min_usd_threshold=100.0,
                last_checked_block=500,
            )
        )
        attempts = 0
        delivered_wal: list[WalletAlert] = []

        async def _flaky_wal_cb(wa: WalletAlert) -> bool:
            nonlocal attempts
            attempts += 1
            if attempts == 1:
                return False  # Transient failure on first poll!
            delivered_wal.append(wa)
            return True

        w3_retry = Web3LiquidityMonitor(
            chains=settings.chains,
            db=db,
            price_engine=pe,
            alert_callback=_noop,
            wallet_alert_callback=_flaky_wal_cb,
        )

        async def _mock_get_logs(
            _chain: Any, fb: int, tb: int, _addrs: list[str], topics: list[Any], **_kw: Any
        ) -> list[dict[str, Any]]:
            if topics[1] is None and fb <= 505 <= tb:
                return [
                    {
                        "address": usdt_bsc,
                        "topics": [
                            TOPIC_TRANSFER,
                            encode_topic_address(other_addr),
                            encode_topic_address(w_addr),
                        ],
                        "data": "0x" + _encode_uint256(250 * 10**18),
                        "transactionHash": "0x" + "9" * 64,
                        "logIndex": "0x0",
                        "blockNumber": hex(505),
                    }
                ]
            return []

        w3_retry._get_logs_adaptive = _mock_get_logs  # type: ignore[method-assign]
        # Poll 1 at head=510: callback returns False -> cursor MUST stay at 500 (NOT advance to 510!)
        await w3_retry.poll_wallets_once("bsc", latest_block=510)
        self.assertEqual(len(delivered_wal), 0)
        self.assertEqual(await db.get_chain_cursor("bsc", "wallets"), 0)
        self.assertEqual((await db.list_watched_wallets(chain="bsc"))[0].last_checked_block, 500)

        # Poll 2 at head=512: re-scans block 505 -> callback succeeds -> cursor advances to 512!
        await w3_retry.poll_wallets_once("bsc", latest_block=512)
        self.assertEqual(len(delivered_wal), 1)
        self.assertEqual(await db.get_chain_cursor("bsc", "wallets"), 512)

        # 5. Reserve-delta fallback preserves baseline during $0 price outage and alerts once price recovers!
        pair_addr = "0x5555555555555555555555555555555555555555"
        tok_addr = "0x6666666666666666666666666666666666666666"
        liq_alerts: list[LiquidityAlert] = []

        async def _cap_liq(la: LiquidityAlert) -> bool:
            liq_alerts.append(la)
            return True

        w3_res = Web3LiquidityMonitor(
            chains=settings.chains, db=db, price_engine=pe, alert_callback=_cap_liq
        )
        bsc = settings.chains["bsc"]
        tok = WatchedToken(
            id=1,
            chain="bsc",
            token_address=tok_addr,
            symbol="JUMP",
            name="Jump Token",
            decimals=18,
            pair_address=pair_addr,
            dex_name="PancakeSwap V2",
            min_usd_threshold=500.0,
            is_active=True,
        )
        from types import SimpleNamespace

        async def _mock_pair_info(*_a: Any, **_kw: Any) -> Any:
            return SimpleNamespace(
                pair_address=pair_addr,
                token0=tok_addr,
                token1=bsc.wrapped_native,
                watched_is_token0=True,
                quote_address=bsc.wrapped_native,
                quote_symbol="BNB",
                quote_decimals=18,
            )

        reserves_seq = [
            "0x" + _encode_uint256(1000 * 10**18) + _encode_uint256(10 * 10**18) + _encode_uint256(1),
            "0x" + _encode_uint256(1000 * 10**18) + _encode_uint256(15 * 10**18) + _encode_uint256(2),
            "0x" + _encode_uint256(1000 * 10**18) + _encode_uint256(15 * 10**18) + _encode_uint256(3),
        ]
        prices_seq = [Decimal("0"), Decimal("600")]

        async def _mock_eth_call(*_a: Any, **_kw: Any) -> str:
            return reserves_seq.pop(0)

        async def _mock_quote_price(*_a: Any, **_kw: Any) -> Decimal:
            return prices_seq.pop(0)

        w3_res._get_pair_info = _mock_pair_info  # type: ignore[method-assign]
        w3_res._eth_call = _mock_eth_call  # type: ignore[method-assign]
        pe.get_quote_token_price_usd = _mock_quote_price  # type: ignore[method-assign]

        await w3_res._check_reserve_delta_fallback(bsc, [tok], 1000)  # baseline = 10 BNB
        await w3_res._check_reserve_delta_fallback(bsc, [tok], 1001)  # +5 BNB while price=$0 -> preserves 10 BNB!
        self.assertEqual(len(liq_alerts), 0)
        await w3_res._check_reserve_delta_fallback(bsc, [tok], 1002)  # price=$600 -> detects +5 BNB ($6000) jump!
        self.assertEqual(len(liq_alerts), 1)
        self.assertEqual(liq_alerts[0].event_type, "RESERVE_INCREASE")

    async def test_dynamic_bottom_reply_keyboard_submenu_transitions_and_back_navigation(self) -> None:
        """Verify entering sub-menus & settings dynamically updates the bottom ReplyKeyboardMarkup (no inline dump)."""
        import bot.telegram_admin as tg_mod

        settings = Settings(
            telegram_bot_token="dummy",
            admin_id=1001,
            alert_chat_id=-100555,
            database_url="postgresql://postgres:pass@localhost:5432/postgres",
        )
        db = InMemoryDatabase(admin_id=1001, alert_chat_id=-100555)
        await db.add_bot_admin(user_id=1002, label="SubAdmin", added_by=1001)
        saved_w = await db.upsert_watched_wallet(
            WatchedWallet(
                id=None,
                chain="bsc",
                wallet_address="0x3333333333333333333333333333333333333333",
                label="Vault",
                target_tokens=["ALL"],
                min_usd_threshold=500.0,
            )
        )
        pe = PriceEngine(chains=settings.chains)

        async def _noop(_a: LiquidityAlert) -> bool:
            return True

        w3 = Web3LiquidityMonitor(chains=settings.chains, db=db, price_engine=pe, alert_callback=_noop)

        class _StubNfxcf:
            async def get_metrics(self) -> Any:
                from bot.nfxcf_monitor import NfxcfMetrics

                return NfxcfMetrics(unique_participants=2976, mint_events=2983)

            async def get_daily_metrics(self) -> Any:
                from bot.nfxcf_monitor import NfxcfDailyMetrics

                return NfxcfDailyMetrics(dhaka_date="2026-12-10", overall=await self.get_metrics())

        bot = TelegramAdminBot(
            settings=settings,
            db=db,
            monitor=w3,
            watchdog=WatchdogSupervisor(db=db),
            nfxcf_monitor=_StubNfxcf(),
        )
        await bot.refresh_admin_cache()

        class _ReplyBtn:
            def __init__(self, text: str) -> None:
                self.text = text

        class _ReplyMarkup:
            def __init__(
                self,
                keyboard: list[list[Any]],
                *,
                resize_keyboard: bool = False,
                is_persistent: bool = False,
            ) -> None:
                self.keyboard = keyboard
                self.resize_keyboard = resize_keyboard
                self.is_persistent = is_persistent

        class _InlineBtn:
            def __init__(self, text: str, callback_data: str = "") -> None:
                self.text = text
                self.callback_data = callback_data

        class _InlineMarkup:
            def __init__(self, rows: list[list[Any]]) -> None:
                self.inline_keyboard = rows

        class _FakeMsg:
            def __init__(self, text: str = "") -> None:
                self.text = text
                self.replies: list[tuple[str, Any]] = []

            async def reply_text(self, text: str = "", reply_markup: Any = None, **_kw: Any) -> None:
                self.replies.append((text, reply_markup))

        def _upd(uid: int, text: str) -> Any:
            return type(
                "_U",
                (),
                {
                    "effective_user": type("_Usr", (), {"id": uid, "username": f"u{uid}", "first_name": f"U{uid}"})(),
                    "effective_chat": type("_Ch", (), {"id": uid, "type": "private"})(),
                    "effective_message": _FakeMsg(text),
                    "callback_query": None,
                },
            )()

        def _labels(markup: Any) -> list[str]:
            self.assertIsInstance(markup, _ReplyMarkup)
            self.assertTrue(markup.resize_keyboard)
            return [b.text for row in markup.keyboard for b in row]

        with patch.object(tg_mod, "KeyboardButton", _ReplyBtn), patch.object(
            tg_mod, "ReplyKeyboardMarkup", _ReplyMarkup
        ), patch.object(tg_mod, "InlineKeyboardButton", _InlineBtn), patch.object(
            tg_mod, "InlineKeyboardMarkup", _InlineMarkup
        ):
            # 1. Enter Settings -> bottom ReplyKeyboard updates dynamically to Settings grid
            u1 = _upd(1001, tg_mod.BTN_SETTINGS_HUB)
            await bot._on_text(u1, None)  # type: ignore[arg-type]
            txt1, kb1 = u1.effective_message.replies[0]
            self.assertIn("Bot &amp; Alert Settings", txt1)
            lbl1 = _labels(kb1)
            self.assertIn(tg_mod.BTN_PUBLIC_ON, lbl1)
            self.assertIn(tg_mod.BTN_CHANNELS_PUBLIC, lbl1)
            self.assertIn(tg_mod.BTN_MAIN_MENU, lbl1)

            # 2. Tap Public: ON -> toggles DB to OFF & bottom keyboard dynamically flips to Public: OFF!
            u2 = _upd(1001, tg_mod.BTN_PUBLIC_ON)
            await bot._on_text(u2, None)  # type: ignore[arg-type]
            self.assertFalse((await db.get_bot_config()).public_notifications_enabled)  # type: ignore[union-attr]
            lbl2 = _labels(u2.effective_message.replies[0][1])
            self.assertIn(tg_mod.BTN_PUBLIC_OFF, lbl2)

            # 3. Enter Channels & Public sub-menu -> bottom keyboard shows Turn ON Public, Alert Chat ID, Back to Settings
            u3 = _upd(1001, tg_mod.BTN_CHANNELS_PUBLIC)
            await bot._on_text(u3, None)  # type: ignore[arg-type]
            lbl3 = _labels(u3.effective_message.replies[0][1])
            self.assertIn(tg_mod.BTN_TURN_ON_PUBLIC, lbl3)
            self.assertIn(tg_mod.BTN_ALERT_CHAT_ID, lbl3)
            self.assertIn(tg_mod.BTN_BACK_SETTINGS, lbl3)

            # 4. Back to Settings -> returns to Settings bottom keyboard
            u4 = _upd(1001, tg_mod.BTN_BACK_SETTINGS)
            await bot._on_text(u4, None)  # type: ignore[arg-type]
            self.assertIn(tg_mod.BTN_THRESHOLDS_PRIORITY, _labels(u4.effective_message.replies[0][1]))

            # 5. Enter Target Wallets -> Wallet List -> Select Wallet -> Detail bottom keyboard!
            u5 = _upd(1001, tg_mod.BTN_WALLETS_HUB)
            await bot._on_text(u5, None)  # type: ignore[arg-type]
            self.assertIn(tg_mod.BTN_WALLET_LIST, _labels(u5.effective_message.replies[0][1]))

            u6 = _upd(1001, tg_mod.BTN_WALLET_LIST)
            await bot._on_text(u6, None)  # type: ignore[arg-type]
            w_labels = _labels(u6.effective_message.replies[0][1])
            assert saved_w.id is not None
            wallet_btn = next(l for l in w_labels if l.startswith(f"👛 #{saved_w.id} "))

            u7 = _upd(1001, wallet_btn)
            await bot._on_text(u7, None)  # type: ignore[arg-type]
            det_labels = _labels(u7.effective_message.replies[0][1])
            self.assertIn(tg_mod.BTN_ITEM_TOGGLE_PAUSE, det_labels)
            self.assertIn(tg_mod.BTN_ITEM_PRIORITY_TOGGLE, det_labels)
            self.assertIn(tg_mod.BTN_WALLET_LIST, det_labels)

            # 6. Enter nFXCF Counter (Sub-Admin) -> bottom keyboard switches to nFXCF Bengali sub-menu!
            u8 = _upd(1002, tg_mod.BTN_NFXCF_COUNTER)
            await bot._on_text(u8, None)  # type: ignore[arg-type]
            nf_labels = _labels(u8.effective_message.replies[0][1])
            self.assertIn(tg_mod.BTN_NFXCF_TODAY, nf_labels)
            self.assertIn(tg_mod.BTN_NFXCF_REWARD, nf_labels)
            self.assertIn(tg_mod.BTN_MAIN_MENU, nf_labels)

            # Public user is STILL blocked from nFXCF sub-menu bottom buttons
            u_pub = _upd(7777, tg_mod.BTN_NFXCF_TODAY)
            await bot._on_text(u_pub, None)  # type: ignore[arg-type]
            self.assertIn("Access denied", u_pub.effective_message.replies[0][0])

            # 7. Tap Main Menu -> bottom keyboard returns cleanly to top-level Main Menu!
            u9 = _upd(1001, tg_mod.BTN_MAIN_MENU)
            await bot._on_text(u9, None)  # type: ignore[arg-type]
            home_labels = _labels(u9.effective_message.replies[0][1])
            self.assertIn(tg_mod.BTN_TOKENS_HUB, home_labels)
            self.assertIn(tg_mod.BTN_MANAGE_ADMINS, home_labels)

    async def test_wallet_notifications_show_targeted_token_balance_for_in_out_and_fallback(self) -> None:
        """Verify targeted token balance on IN & OUT alerts (ERC-20 decimals, native, error & timeout fallback)."""
        from bot.abis import SELECTOR_BALANCE_OF, TOPIC_TRANSFER
        from bot.telegram_admin import (
            format_priority_outgoing_alert_html,
            format_wallet_inflow_alert_html,
        )

        chains = build_default_chains()
        db = InMemoryDatabase(admin_id=1001, alert_chat_id=1001)
        await db.update_bot_config(
            default_min_usd=100.0,
            priority_outgoing_enabled=True,
            priority_outgoing_min_usd=500.0,
            public_notifications_enabled=True,
        )

        # 1) ERC-20 targeted token (Ethereum USDT, 6 decimals)
        eth_usdt = "0xdAC17F958D2ee523a2206206994597C13D831ec7"
        wallet_addr = "0x4444444444444444444444444444444444444444"
        counterparty = "0x5555555555555555555555555555555555555555"
        await db.upsert_watched_wallet(
            WatchedWallet(
                id=None,
                chain="ethereum",
                wallet_address=wallet_addr,
                label="ETH Treasury",
                target_tokens=[eth_usdt],
                min_usd_threshold=100.0,
                priority_outgoing_enabled=True,
                is_active=True,
            )
        )

        # 2) Native coin targeted wallet (BSC BNB, 18 decimals)
        bsc_wallet = "0x6666666666666666666666666666666666666666"
        await db.upsert_watched_wallet(
            WatchedWallet(
                id=None,
                chain="bsc",
                wallet_address=bsc_wallet,
                label="BNB Vault",
                target_tokens=["NATIVE"],
                min_usd_threshold=100.0,
                priority_outgoing_enabled=True,
                is_active=True,
            )
        )

        pe = PriceEngine(chains=chains)
        received_alerts: list[WalletAlert] = []

        async def _noop_liq(_a: LiquidityAlert) -> bool:
            return True

        async def _capture_wallet(alert: WalletAlert) -> bool:
            received_alerts.append(alert)
            return True

        monitor = Web3LiquidityMonitor(
            chains=chains,
            db=db,
            price_engine=pe,
            alert_callback=_noop_liq,
            wallet_alert_callback=_capture_wallet,
        )

        async def _fake_block_ts(_chain_key: str, _block_num: int) -> str:
            return "2026-12-10T12:00:00+00:00"

        monitor._get_block_timestamp_iso = _fake_block_ts  # type: ignore[method-assign]

        def _pad(addr: str) -> str:
            return "0x" + addr.lower().removeprefix("0x").rjust(64, "0")

        def _mk_transfer_log(
            *,
            token: str,
            from_addr: str,
            to_addr: str,
            raw_amount: int,
            tx_hash: str,
            log_index: int,
            block_num: int,
        ) -> dict[str, Any]:
            return {
                "address": token,
                "topics": [TOPIC_TRANSFER, _pad(from_addr), _pad(to_addr)],
                "data": hex(raw_amount),
                "transactionHash": tx_hash,
                "logIndex": hex(log_index),
                "blockNumber": hex(block_num),
            }

        eth_wallets = await db.list_watched_wallets(chain="ethereum", active_only=True)
        eth_calls_seen: list[tuple[str, str, str]] = []
        # Sequence of raw 6-decimal USDT balances returned by balanceOf:
        # 1) After IN (+2,500 USDT): 12,345.678900 USDT -> 12_345_678_900
        # 2) After OUT (-1,000 USDT): 11,345.678900 USDT -> 11_345_678_900
        # 3) RPC error fallback on next IN
        # 4) Empty "0x" fallback on next OUT
        balance_responses: list[Any] = [
            "0x" + format(12_345_678_900, "064x"),
            "0x" + format(11_345_678_900, "064x"),
            RuntimeError("RPC balanceOf timeout"),
            "0x",
        ]

        async def _mock_eth_call(chain_key: str, to_addr: str, calldata: str) -> str:
            eth_calls_seen.append((chain_key, to_addr.lower(), calldata.lower()))
            nxt = balance_responses.pop(0)
            if isinstance(nxt, Exception):
                raise nxt
            return str(nxt)

        monitor._eth_call = _mock_eth_call  # type: ignore[method-assign]

        # 1a. ERC-20 IN (+2,500 USDT, 6 decimals)
        in_log = _mk_transfer_log(
            token=eth_usdt,
            from_addr=counterparty,
            to_addr=wallet_addr,
            raw_amount=2_500 * 10**6,
            tx_hash="0x" + "1" * 64,
            log_index=1,
            block_num=21_000_100,
        )
        ok_in = await monitor._handle_wallet_transfer_log(chains["ethereum"], in_log, eth_wallets)
        self.assertTrue(ok_in)

        # 1b. ERC-20 OUT (-1,000 USDT, 6 decimals)
        out_log = _mk_transfer_log(
            token=eth_usdt,
            from_addr=wallet_addr,
            to_addr=counterparty,
            raw_amount=1_000 * 10**6,
            tx_hash="0x" + "2" * 64,
            log_index=2,
            block_num=21_000_101,
        )
        ok_out = await monitor._handle_wallet_transfer_log(chains["ethereum"], out_log, eth_wallets)
        self.assertTrue(ok_out)

        self.assertEqual(len(received_alerts), 2)
        erc20_in_alert, erc20_out_alert = received_alerts[0], received_alerts[1]

        # Verify exact ABI calldata (balanceOf selector + 32-byte padded wallet address)
        expected_calldata = (SELECTOR_BALANCE_OF + wallet_addr.lower().removeprefix("0x").rjust(64, "0")).lower()
        self.assertEqual(eth_calls_seen[0], ("ethereum", eth_usdt.lower(), expected_calldata))
        self.assertEqual(eth_calls_seen[1], ("ethereum", eth_usdt.lower(), expected_calldata))

        # Verify exact Decimal scaling for 6-decimal USDT
        self.assertEqual(erc20_in_alert.direction, "IN")
        self.assertEqual(erc20_in_alert.current_balance, Decimal("12345.678900"))
        self.assertEqual(erc20_in_alert.current_balance_usd, Decimal("12345.678900"))
        in_html = format_wallet_inflow_alert_html(erc20_in_alert)
        self.assertIn("💼 <b>Current USDT Balance:</b> <code>12,345.68 USDT</code> (<b>$12,345.68</b>)", in_html)

        self.assertEqual(erc20_out_alert.direction, "OUT")
        self.assertTrue(erc20_out_alert.is_priority_outgoing)
        self.assertEqual(erc20_out_alert.current_balance, Decimal("11345.678900"))
        self.assertEqual(erc20_out_alert.current_balance_usd, Decimal("11345.678900"))
        out_html = format_priority_outgoing_alert_html(erc20_out_alert)
        self.assertIn("💼 <b>Current USDT Balance:</b> <code>11,345.68 USDT</code> (<b>$11,345.68</b>)", out_html)

        # 1c. Balance-fetch error & empty-hex fallback must NEVER drop or crash valid IN/OUT alerts
        in_err_log = _mk_transfer_log(
            token=eth_usdt,
            from_addr=counterparty,
            to_addr=wallet_addr,
            raw_amount=500 * 10**6,
            tx_hash="0x" + "3" * 64,
            log_index=3,
            block_num=21_000_102,
        )
        out_empty_log = _mk_transfer_log(
            token=eth_usdt,
            from_addr=wallet_addr,
            to_addr=counterparty,
            raw_amount=750 * 10**6,
            tx_hash="0x" + "4" * 64,
            log_index=4,
            block_num=21_000_103,
        )
        self.assertTrue(await monitor._handle_wallet_transfer_log(chains["ethereum"], in_err_log, eth_wallets))
        self.assertTrue(await monitor._handle_wallet_transfer_log(chains["ethereum"], out_empty_log, eth_wallets))
        self.assertEqual(len(received_alerts), 4)
        self.assertIsNone(received_alerts[2].current_balance)
        self.assertIsNone(received_alerts[3].current_balance)
        self.assertIn(
            "💼 <b>Current USDT Balance:</b> <i>Unavailable</i>",
            format_wallet_inflow_alert_html(received_alerts[2]),
        )
        self.assertIn(
            "💼 <b>Current USDT Balance:</b> <i>Unavailable</i>",
            format_priority_outgoing_alert_html(received_alerts[3]),
        )

        # 1d. Timeout fallback inside _fetch_wallet_token_balance_safe must return (None, None) cleanly
        async def _slow_balance(_ck: str, _tok: str, _wal: str) -> int:
            await asyncio.sleep(1.0)
            return 999

        monitor.get_erc20_balance = _slow_balance  # type: ignore[method-assign]
        t_bal, t_usd = await monitor._fetch_wallet_token_balance_safe(
            "ethereum",
            eth_usdt,
            wallet_addr,
            decimals=6,
            price_usd=Decimal("1"),
            timeout_seconds=0.05,
        )
        self.assertIsNone(t_bal)
        self.assertIsNone(t_usd)

        # 2) Native coin IN & OUT (BSC BNB, 18 decimals @ $600/BNB)
        async def _fake_native_price(_ck: str) -> Decimal:
            return Decimal("600")

        pe.get_native_price_usd = _fake_native_price  # type: ignore[method-assign]
        bsc_wallets = await db.list_watched_wallets(chain="bsc", active_only=True)
        wei_seq = [
            10 * 10**18,  # baseline: 10 BNB
            15 * 10**18,  # IN: +5 BNB -> current balance 15 BNB ($9,000)
            12 * 10**18,  # OUT: -3 BNB -> current balance 12 BNB ($7,200)
        ]

        async def _mock_native_bal(_ck: str, _addr: str) -> int:
            return wei_seq.pop(0)

        monitor.get_native_balance = _mock_native_bal  # type: ignore[method-assign]
        await monitor._check_wallet_native_balances(chains["bsc"], bsc_wallets, 45_000_000)
        await monitor._check_wallet_native_balances(chains["bsc"], bsc_wallets, 45_000_001)
        await monitor._check_wallet_native_balances(chains["bsc"], bsc_wallets, 45_000_002)

        self.assertEqual(len(received_alerts), 6)
        native_in, native_out = received_alerts[4], received_alerts[5]
        self.assertEqual(native_in.direction, "IN")
        self.assertEqual(native_in.current_balance, Decimal("15"))
        self.assertEqual(native_in.current_balance_usd, Decimal("9000"))
        self.assertIn(
            "💼 <b>Current BNB Balance:</b> <code>15.0000 BNB</code> (<b>$9,000.00</b>)",
            format_wallet_inflow_alert_html(native_in),
        )

        self.assertEqual(native_out.direction, "OUT")
        self.assertTrue(native_out.is_priority_outgoing)
        self.assertEqual(native_out.current_balance, Decimal("12"))
        self.assertEqual(native_out.current_balance_usd, Decimal("7200"))
        self.assertIn(
            "💼 <b>Current BNB Balance:</b> <code>12.0000 BNB</code> (<b>$7,200.00</b>)",
            format_priority_outgoing_alert_html(native_out),
        )


if __name__ == "__main__":
    unittest.main()

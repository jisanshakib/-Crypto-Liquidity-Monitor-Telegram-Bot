"""Isolated unit & integration tests for the nFXCF (Plume FALX) Participant Counter subsystem."""

from __future__ import annotations

import asyncio
import unittest
from datetime import datetime, timezone
from decimal import Decimal
from typing import Any, Optional

from bot.abis import TOPIC_TRANSFER
from bot.config import Settings
from bot.database import InMemoryDatabase
from bot.models import LiquidityAlert
from bot.nfxcf_monitor import (
    DEFAULT_NFXCF_RPC_URLS,
    DHAKA_TZ,
    ETH_USDC_ADDRESS,
    EVENT_END_TS,
    EVENT_END_UTC,
    EVENT_START_TS,
    EVENT_START_UTC,
    NEST_VAULT_PREDICATE_PROXY_ADDRESS,
    NFXCF_MAX_CHUNK_BLOCKS,
    NFXCF_NEST_VAULT_ADDRESS,
    NFXCF_REORG_CONFIRMATIONS,
    NFXCF_SANITY_AMOUNT,
    NFXCF_SANITY_BLOCK,
    NFXCF_SANITY_RECIPIENT,
    NFXCF_SANITY_TX_HASH,
    NFXCF_START_BLOCK,
    NFXCF_TOKEN_ADDRESS,
    SELECTOR_BALANCE_OF,
    TOPIC_ZERO_ADDRESS,
    InMemoryNfxcfStore,
    NfxcfMintEvent,
    NfxcfParticipantMonitor,
    build_nfxcf_rpc_urls,
    compute_estimated_reward_usd,
    decode_nfxcf_mint_log,
    format_nfxcf_count_bn,
    format_nfxcf_daily_summary_bn,
    format_nfxcf_final_report_bn,
    format_nfxcf_help_bn,
    format_nfxcf_milestone_alert_bn,
    format_nfxcf_reward_bn,
    format_nfxcf_today_bn,
)
from bot.price_engine import PriceEngine
from bot.telegram_admin import TelegramAdminBot
from bot.watchdog import WatchdogSupervisor
from bot.web3_monitor import RPCError, Web3LiquidityMonitor, encode_topic_address


def _uint256_hex(val: int) -> str:
    return "0x" + f"{val:064x}"


class TestNfxcfParticipantCounter(unittest.IsolatedAsyncioTestCase):
    def test_constants_sanity_tx_decoding_and_non_mint_rejection(self) -> None:
        self.assertEqual(NFXCF_TOKEN_ADDRESS, "0x066d10e240999aea6798b2e2ca0bdac2923cbdff")
        self.assertEqual(NFXCF_NEST_VAULT_ADDRESS, "0x4738386d69cf5a7ac088da2887fc0df02795c5e7")
        self.assertEqual(
            NEST_VAULT_PREDICATE_PROXY_ADDRESS, "0xfC0c4222B3A0c9B060C0B959DEc62442036b9035"
        )
        self.assertEqual(ETH_USDC_ADDRESS, "0xA0b86991c6218b36c1d19d4a2e9eB0cE3606eB48")
        self.assertEqual(NFXCF_START_BLOCK, 26_531_542)
        self.assertEqual(NFXCF_REORG_CONFIRMATIONS, 12)
        self.assertEqual(NFXCF_MAX_CHUNK_BLOCKS, 5_000)
        self.assertEqual(EVENT_START_UTC, datetime(2026, 12, 1, 0, 0, 0, tzinfo=timezone.utc))
        self.assertEqual(EVENT_END_UTC, datetime(2027, 1, 29, 23, 59, 59, tzinfo=timezone.utc))

        # Exact sanity tx: 96.825099 nFXCF minted at block 26598215
        sanity_log = {
            "address": NFXCF_TOKEN_ADDRESS,
            "topics": [
                TOPIC_TRANSFER,
                TOPIC_ZERO_ADDRESS,
                encode_topic_address(NFXCF_SANITY_RECIPIENT),
            ],
            "data": _uint256_hex(96_825_099),
            "transactionHash": NFXCF_SANITY_TX_HASH,
            "logIndex": "0x2a",
            "blockNumber": hex(NFXCF_SANITY_BLOCK),
        }
        ev = decode_nfxcf_mint_log(sanity_log, "2026-12-10T07:10:59+00:00")
        assert ev is not None
        self.assertEqual(ev.recipient, NFXCF_SANITY_RECIPIENT)
        self.assertEqual(ev.amount_nfxcf, NFXCF_SANITY_AMOUNT)
        self.assertEqual(ev.block_number, NFXCF_SANITY_BLOCK)
        self.assertEqual(ev.event_key, f"{NFXCF_SANITY_TX_HASH}:42")

        # Burn log (to=0x0, from=non-zero operator) MUST NOT be counted or subtracted
        burn_log = {
            "address": NFXCF_TOKEN_ADDRESS,
            "topics": [
                TOPIC_TRANSFER,
                encode_topic_address(NFXCF_NEST_VAULT_ADDRESS),
                TOPIC_ZERO_ADDRESS,
            ],
            "data": _uint256_hex(100_000_000),
            "transactionHash": "0x" + "b" * 64,
            "logIndex": "0x1",
            "blockNumber": hex(NFXCF_SANITY_BLOCK),
        }
        self.assertIsNone(decode_nfxcf_mint_log(burn_log, "2026-12-10T07:10:59+00:00"))

        # Wrong token contract MUST be rejected
        wrong_token = dict(sanity_log, address=ETH_USDC_ADDRESS)
        self.assertIsNone(decode_nfxcf_mint_log(wrong_token, "2026-12-10T07:10:59+00:00"))

        # Fallback RPC list includes all specified public Ethereum endpoints
        rpcs = build_nfxcf_rpc_urls()
        for url in DEFAULT_NFXCF_RPC_URLS:
            self.assertIn(url, rpcs)

        # Reward formula: 50000 / unique_participants
        self.assertEqual(
            compute_estimated_reward_usd(2976).quantize(Decimal("0.01")),
            Decimal("16.80"),
        )
        self.assertEqual(compute_estimated_reward_usd(0), Decimal("0"))

    async def test_incremental_chunk_scan_split_dedup_and_no_rescan(self) -> None:
        store = InMemoryNfxcfStore()
        monitor = NfxcfParticipantMonitor(store=store, chunk_size=5000)

        head_block = NFXCF_START_BLOCK + 8_012  # safe_head = START + 8000 (2 chunks: 5000 + 3001)
        w1 = "0x1111111111111111111111111111111111111111"
        w2 = "0x2222222222222222222222222222222222222222"
        w3 = "0x3333333333333333333333333333333333333333"

        raw_mints = [
            # w1: typical join 96.825099 nFXCF (>=95)
            (NFXCF_START_BLOCK + 100, w1, 96_825_099, "0x" + "1" * 64, 0),
            # w1 second mint: 50 nFXCF (not typical 90-110, same unique participant!)
            (NFXCF_START_BLOCK + 200, w1, 50_000_000, "0x" + "2" * 64, 1),
            # w2: typical join 105 nFXCF (>=95)
            (NFXCF_START_BLOCK + 5_500, w2, 105_000_000, "0x" + "3" * 64, 2),
            # w3: small 40 nFXCF (not typical, <95)
            (NFXCF_START_BLOCK + 7_000, w3, 40_000_000, "0x" + "4" * 64, 3),
            # Block inside reorg tail (> safe_head): MUST NOT be scanned yet!
            (head_block - 2, "0x4444444444444444444444444444444444444444", 100_000_000, "0x" + "5" * 64, 0),
        ]

        seen_spans: list[int] = []
        split_occurred = False

        async def _fake_rpc(method: str, params: list[Any], **_kw: Any) -> Any:
            nonlocal split_occurred
            if method == "eth_blockNumber":
                return hex(head_block)
            if method == "eth_getBlockByNumber":
                blk = int(params[0], 16)
                ts = EVENT_START_TS + max(0, blk - NFXCF_START_BLOCK) * 12
                return {"timestamp": hex(ts)}
            if method == "eth_getLogs":
                flt = params[0]
                fb = int(flt["fromBlock"], 16)
                tb = int(flt["toBlock"], 16)
                span = tb - fb + 1
                seen_spans.append(span)
                self.assertLessEqual(span, NFXCF_MAX_CHUNK_BLOCKS)
                self.assertEqual(flt["address"], NFXCF_TOKEN_ADDRESS)
                self.assertEqual(flt["topics"], [TOPIC_TRANSFER, TOPIC_ZERO_ADDRESS])
                # Force midpoint split on chunks > 3000 blocks
                if span > 3000:
                    split_occurred = True
                    raise RPCError("Log block range limit exceeded")
                out = []
                for blk, rec, amt_raw, txh, lidx in raw_mints:
                    if fb <= blk <= tb:
                        out.append(
                            {
                                "address": NFXCF_TOKEN_ADDRESS,
                                "topics": [TOPIC_TRANSFER, TOPIC_ZERO_ADDRESS, encode_topic_address(rec)],
                                "data": _uint256_hex(amt_raw),
                                "transactionHash": txh,
                                "logIndex": hex(lidx),
                                "blockNumber": hex(blk),
                            }
                        )
                return out
            return None

        monitor._rpc_pool.rpc_call = _fake_rpc  # type: ignore[method-assign]

        now_mid = datetime(2026, 12, 10, 10, 0, 0, tzinfo=timezone.utc)
        res1 = await monitor.sync_once(now_utc=now_mid)
        self.assertTrue(split_occurred)
        self.assertEqual(res1["status"], "caught_up")
        self.assertEqual(res1["last_scanned_block"], head_block - NFXCF_REORG_CONFIRMATIONS)
        self.assertEqual(res1["new_mints"], 4)  # 5th mint is in reorg tail (excluded)

        metrics = await monitor.get_metrics(now_utc=now_mid)
        self.assertEqual(metrics.mint_events, 4)
        self.assertEqual(metrics.unique_participants, 3)
        self.assertEqual(metrics.typical_joins, 2)  # 96.825099 and 105.0
        self.assertEqual(metrics.gte_95_recipients, 2)  # w1 and w2
        self.assertEqual(metrics.total_minted_nfxcf, Decimal("291.825099"))

        # Second sync_once at same head MUST NOT rescan any blocks!
        before_calls = len(seen_spans)
        res2 = await monitor.sync_once(now_utc=now_mid)
        self.assertEqual(res2["chunks_scanned"], 0)
        self.assertEqual(len(seen_spans), before_calls)

    async def test_daily_2100_dhaka_milestone_500_and_final_report_stops_scanning(self) -> None:
        store = InMemoryNfxcfStore()
        scheduled_msgs: list[str] = []

        async def _capture_sched(msg: str) -> bool:
            scheduled_msgs.append(msg)
            return True

        monitor = NfxcfParticipantMonitor(
            store=store,
            scheduled_send_callback=_capture_sched,
            chunk_size=5000,
        )

        # Pre-seed 499 unique participants and mark scanned up to block START + 100
        seed_ts = "2026-12-09T12:00:00+00:00"
        seed_events = [
            NfxcfMintEvent(
                event_key=f"0x{i:064x}:0",
                tx_hash=f"0x{i:064x}",
                log_index=0,
                block_number=NFXCF_START_BLOCK + 50,
                block_timestamp=seed_ts,
                recipient=f"0x{i:040x}",
                amount_raw=100_000_000,
                amount_nfxcf=Decimal("100"),
            )
            for i in range(1, 500)
        ]
        await store.bulk_insert_mints(seed_events)
        await store.update_state(last_scanned_block=NFXCF_START_BLOCK + 100, last_milestone_alerted=0)

        # 500th participant mints at block START + 150 on 2026-12-10 15:05 UTC (= 21:05 Asia/Dhaka!)
        head_block = NFXCF_START_BLOCK + 200
        dhaka_2105_utc = datetime(2026, 12, 10, 15, 5, 0, tzinfo=timezone.utc)
        ts_2105 = int(dhaka_2105_utc.timestamp())

        async def _rpc_mid(method: str, params: list[Any], **_kw: Any) -> Any:
            if method == "eth_blockNumber":
                return hex(head_block)
            if method == "eth_getBlockByNumber":
                return {"timestamp": hex(ts_2105)}
            if method == "eth_getLogs":
                return [
                    {
                        "address": NFXCF_TOKEN_ADDRESS,
                        "topics": [
                            TOPIC_TRANSFER,
                            TOPIC_ZERO_ADDRESS,
                            encode_topic_address(f"0x{500:040x}"),
                        ],
                        "data": _uint256_hex(98_000_000),
                        "transactionHash": f"0x{500:064x}",
                        "logIndex": "0x0",
                        "blockNumber": hex(NFXCF_START_BLOCK + 150),
                    }
                ]
            return None

        monitor._rpc_pool.rpc_call = _rpc_mid  # type: ignore[method-assign]

        # Sync at 21:05 Asia/Dhaka -> triggers BOTH +500 milestone alert AND 21:00 daily summary!
        await monitor.sync_once(now_utc=dhaka_2105_utc)
        self.assertEqual(len(scheduled_msgs), 2)
        self.assertTrue(any("500+" in m for m in scheduled_msgs))
        self.assertTrue(any("21:00 Asia/Dhaka" in m for m in scheduled_msgs))

        # Re-syncing 10 minutes later on the same Dhaka date MUST NOT duplicate either alert!
        await monitor.sync_once(now_utc=datetime(2026, 12, 10, 15, 15, 0, tzinfo=timezone.utc))
        self.assertEqual(len(scheduled_msgs), 2)

        # Now fast-forward past event end (2027-01-30 00:05:00 UTC):
        # Exact end_block where timestamp <= EVENT_END_TS is NFXCF_START_BLOCK + 400
        end_target_block = NFXCF_START_BLOCK + 400
        post_end_head = NFXCF_START_BLOCK + 500
        post_end_utc = datetime(2027, 1, 30, 0, 5, 0, tzinfo=timezone.utc)
        post_end_log_calls = 0

        async def _rpc_post_end(method: str, params: list[Any], **_kw: Any) -> Any:
            nonlocal post_end_log_calls
            if method == "eth_blockNumber":
                return hex(post_end_head)
            if method == "eth_getBlockByNumber":
                blk = int(params[0], 16)
                # Monotonic 12s/block anchored so end_target_block == EVENT_END_TS exactly
                return {"timestamp": hex(EVENT_END_TS + (blk - end_target_block) * 12)}
            if method == "eth_getLogs":
                post_end_log_calls += 1
                flt = params[0]
                # Must cap toBlock strictly at end_target_block!
                self.assertLessEqual(int(flt["toBlock"], 16), end_target_block)
                return []
            return None

        monitor._rpc_pool.rpc_call = _rpc_post_end  # type: ignore[method-assign]
        res_end = await monitor.sync_once(now_utc=post_end_utc)
        self.assertEqual(res_end["end_block"], end_target_block)
        self.assertEqual(res_end["last_scanned_block"], end_target_block)
        self.assertEqual(len(scheduled_msgs), 3)
        self.assertIn("চূড়ান্ত রিপোর্ট", scheduled_msgs[2])

        # Subsequent sync after final report MUST STOP all new block scanning (0 RPC calls!)
        calls_before = post_end_log_calls
        res_stopped = await monitor.sync_once(now_utc=post_end_utc)
        self.assertEqual(res_stopped["status"], "completed")
        self.assertEqual(res_stopped["chunks_scanned"], 0)
        self.assertEqual(post_end_log_calls, calls_before)

    async def test_gentle_balance_of_helper_and_bengali_formatters_and_authorized_chat_only(
        self,
    ) -> None:
        store = InMemoryNfxcfStore()
        monitor = NfxcfParticipantMonitor(store=store)
        rpc_calls = 0

        async def _fake_bal_rpc(method: str, params: list[Any], **_kw: Any) -> Any:
            nonlocal rpc_calls
            rpc_calls += 1
            self.assertEqual(method, "eth_call")
            self.assertEqual(params[0]["to"], NFXCF_TOKEN_ADDRESS)
            self.assertTrue(params[0]["data"].startswith(SELECTOR_BALANCE_OF))
            if params[0]["data"].endswith("1111"):
                return _uint256_hex(95_000_000)  # 95 >= 90
            return _uint256_hex(10_000_000)  # 10 < 90

        monitor._rpc_pool.rpc_call = _fake_bal_rpc  # type: ignore[method-assign]
        addrs = [
            "0x0000000000000000000000000000000000001111",
            "0x0000000000000000000000000000000000002222",
        ]
        holding, checked = await monitor.count_active_holders_gte_90(
            addrs, batch_size=2, batch_delay_seconds=0.0
        )
        self.assertEqual((holding, checked), (1, 2))
        self.assertEqual(rpc_calls, 2)

        # Second call hits 15-min TTL cache (0 extra RPC calls!)
        holding2, checked2 = await monitor.count_active_holders_gte_90(
            addrs, batch_size=2, batch_delay_seconds=0.0
        )
        self.assertEqual((holding2, checked2), (1, 2))
        self.assertEqual(rpc_calls, 2)

        # Verify Bengali formatters use English digits & include all caveats in /help
        await store.bulk_insert_mints(
            [
                NfxcfMintEvent(
                    event_key=f"{NFXCF_SANITY_TX_HASH}:0",
                    tx_hash=NFXCF_SANITY_TX_HASH,
                    log_index=0,
                    block_number=NFXCF_SANITY_BLOCK,
                    block_timestamp=datetime.now(timezone.utc).isoformat(),
                    recipient=NFXCF_SANITY_RECIPIENT,
                    amount_raw=96_825_099,
                    amount_nfxcf=NFXCF_SANITY_AMOUNT,
                )
            ]
        )
        await store.update_state(last_scanned_block=NFXCF_SANITY_BLOCK)

        m = await monitor.get_metrics()
        d = await monitor.get_daily_metrics()
        count_txt = format_nfxcf_count_bn(m)
        today_txt = format_nfxcf_today_bn(d)
        reward_txt = format_nfxcf_reward_bn(m)
        help_txt = format_nfxcf_help_bn()

        self.assertIn("96.83 nFXCF", count_txt)
        self.assertIn("$50,000", count_txt)
        self.assertIn("Asia/Dhaka", today_txt)
        self.assertIn("1.053 USDC", reward_txt)
        self.assertIn(NFXCF_TOKEN_ADDRESS, help_txt)
        self.assertIn(NFXCF_NEST_VAULT_ADDRESS, help_txt)
        self.assertIn(NEST_VAULT_PREDICATE_PROXY_ADDRESS, help_txt)
        self.assertIn("1,398", help_txt)
        self.assertIn("125,913.99", help_txt)
        self.assertIn("Read-Only JSON-RPC", help_txt)

        # Verify TelegramAdminBot restricts scheduled nFXCF updates strictly to authorized admin/owner chat
        settings = Settings(
            telegram_bot_token="dummy",
            admin_id=9001,
            alert_chat_id=-100888,
            database_url="postgresql://postgres:pass@localhost:5432/postgres",
        )
        db = InMemoryDatabase(admin_id=9001, alert_chat_id=-100888)
        await db.upsert_bot_user(chat_id=7777, username="public_user", first_name="Pub", is_active=True)
        watchdog = WatchdogSupervisor(db=db)
        pe = PriceEngine(chains=settings.chains)

        async def _noop(_a: LiquidityAlert) -> bool:
            return True

        w3 = Web3LiquidityMonitor(chains=settings.chains, db=db, price_engine=pe, alert_callback=_noop)
        bot = TelegramAdminBot(
            settings=settings, db=db, monitor=w3, watchdog=watchdog, nfxcf_monitor=monitor
        )

        delivered_to: list[int] = []

        class _FakeBot:
            async def send_message(self, *, chat_id: int, text: str, **_kw: Any) -> None:
                delivered_to.append(chat_id)

        class _FakeApp:
            bot = _FakeBot()

        bot._app = _FakeApp()
        ok = await bot.send_nfxcf_scheduled_update(format_nfxcf_daily_summary_bn(d))
        self.assertTrue(ok)
        # Strictly delivered ONLY to Owner (9001), NEVER to public user (7777)!
        self.assertEqual(delivered_to, [9001])

        # Existing DB tables remain 100% untouched by nFXCF operations
        self.assertEqual(await db.list_watched_tokens(), [])
        self.assertEqual(await db.list_watched_wallets(), [])
        self.assertEqual(await db.list_chain_cursors(), {})

    async def test_nfxcf_strictly_admin_only_commands_callbacks_and_keyboard(self) -> None:
        from unittest.mock import patch

        import bot.telegram_admin as tg_mod

        store = InMemoryNfxcfStore()
        monitor = NfxcfParticipantMonitor(store=store)
        await store.bulk_insert_mints(
            [
                NfxcfMintEvent(
                    event_key=f"{NFXCF_SANITY_TX_HASH}:0",
                    tx_hash=NFXCF_SANITY_TX_HASH,
                    log_index=0,
                    block_number=NFXCF_SANITY_BLOCK,
                    block_timestamp=datetime.now(timezone.utc).isoformat(),
                    recipient=NFXCF_SANITY_RECIPIENT,
                    amount_raw=96_825_099,
                    amount_nfxcf=NFXCF_SANITY_AMOUNT,
                )
            ]
        )
        await store.update_state(last_scanned_block=NFXCF_SANITY_BLOCK)

        settings = Settings(
            telegram_bot_token="dummy",
            admin_id=9001,
            alert_chat_id=-100888,
            database_url="postgresql://postgres:pass@localhost:5432/postgres",
        )
        db = InMemoryDatabase(admin_id=9001, alert_chat_id=-100888)
        await db.add_bot_admin(user_id=9002, label="SubAdmin", added_by=9001)
        await db.upsert_bot_user(chat_id=7777, username="public_user", first_name="Pub", is_active=True)
        pe = PriceEngine(chains=settings.chains)

        async def _noop(_a: LiquidityAlert) -> bool:
            return True

        w3 = Web3LiquidityMonitor(chains=settings.chains, db=db, price_engine=pe, alert_callback=_noop)
        bot = TelegramAdminBot(
            settings=settings,
            db=db,
            monitor=w3,
            watchdog=WatchdogSupervisor(db=db),
            nfxcf_monitor=monitor,
        )
        await bot.refresh_admin_cache()

        class _FakeMsg:
            def __init__(self) -> None:
                self.replies: list[str] = []

            async def reply_text(self, text: str = "", **_kw: Any) -> None:
                self.replies.append(text)

        class _FakeUser:
            def __init__(self, uid: int) -> None:
                self.id = uid

        class _FakeQuery:
            def __init__(self, data: str) -> None:
                self.data = data
                self.answered: list[str] = []
                self.edits: list[str] = []

            async def answer(self, text: str = "", **_kw: Any) -> None:
                self.answered.append(text)

            async def edit_message_text(self, text: str = "", **_kw: Any) -> None:
                self.edits.append(text)

        class _FakeUpdate:
            def __init__(self, uid: int, query: Any = None) -> None:
                self.effective_user = _FakeUser(uid)
                self.effective_message = _FakeMsg()
                self.callback_query = query

        # 1. Public user (7777) MUST be blocked on ALL nFXCF commands
        for cmd in (
            bot._cmd_nfxcf_count,
            bot._cmd_nfxcf_today,
            bot._cmd_nfxcf_reward,
            bot._cmd_nfxcf_help,
        ):
            upd = _FakeUpdate(7777)
            await cmd(upd, None)  # type: ignore[arg-type]
            self.assertEqual(len(upd.effective_message.replies), 1)
            self.assertIn("Access denied", upd.effective_message.replies[0])
            self.assertNotIn("nFXCF", upd.effective_message.replies[0])

        # 2. Public user (7777) MUST be blocked on ALL nFXCF callbacks
        for cb_data in ("nfxcf:count", "nfxcf:today", "nfxcf:reward", "nfxcf:help"):
            q = _FakeQuery(cb_data)
            await bot._on_callback(_FakeUpdate(7777, query=q), None)  # type: ignore[arg-type]
            self.assertTrue(any("Admin access required" in a for a in q.answered))
            self.assertEqual(q.edits, [])

        # 3. Owner (9001) and Delegated Sub-Admin (9002) CAN access all nFXCF commands & callbacks
        for admin_uid in (9001, 9002):
            upd_c = _FakeUpdate(admin_uid)
            await bot._cmd_nfxcf_count(upd_c, None)  # type: ignore[arg-type]
            self.assertTrue(any("96.83 nFXCF" in r for r in upd_c.effective_message.replies))

            upd_h = _FakeUpdate(admin_uid)
            await bot._cmd_nfxcf_help(upd_h, None)  # type: ignore[arg-type]
            self.assertTrue(any(NFXCF_TOKEN_ADDRESS in r for r in upd_h.effective_message.replies))

            with patch.object(tg_mod, "ParseMode", type("_PM", (), {"HTML": "HTML"})):
                q = _FakeQuery("nfxcf:reward")
                await bot._on_callback(_FakeUpdate(admin_uid, query=q), None)  # type: ignore[arg-type]
                self.assertTrue(any("1.053 USDC" in e for e in q.edits))

        # 4. Public user keyboard MUST NOT expose nFXCF button; Admin menu DOES expose it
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
            pub_kb = bot._public_user_keyboard(is_active=True)
            pub_cbs = [b.callback_data for row in pub_kb.inline_keyboard for b in row]
            self.assertFalse(any(cb.startswith("nfxcf:") for cb in pub_cbs))

            adm_kb = bot._main_menu_keyboard(is_owner=False)
            adm_cbs = [b.callback_data for row in adm_kb.inline_keyboard for b in row]
            self.assertIn("nfxcf:count", adm_cbs)

    async def test_nfxcf_hardened_persistence_bad_rpc_rejection_and_atomic_commit(self) -> None:
        """Verify strict bad-data rejection, wrong-chain guard, non-list guard, boundary end_block, and atomic tx."""
        from contextlib import asynccontextmanager
        from bot.nfxcf_monitor import (
            PostgresNfxcfStore,
            ZERO_ADDRESS_20,
            normalize_eth_address,
            validate_nfxcf_mint_event,
        )

        # 1. Strict address & bad log rejection (never crashes or stores corrupted data)
        self.assertEqual(
            normalize_eth_address("  0x9B391C655E847033EE163A95D441B975ED23C553 "),
            NFXCF_SANITY_RECIPIENT,
        )
        self.assertIsNone(normalize_eth_address("0x1234"))
        self.assertIsNone(normalize_eth_address("not_hex"))

        base_valid = {
            "address": NFXCF_TOKEN_ADDRESS,
            "topics": [
                TOPIC_TRANSFER,
                TOPIC_ZERO_ADDRESS,
                encode_topic_address(NFXCF_SANITY_RECIPIENT),
            ],
            "data": _uint256_hex(96_825_099),
            "transactionHash": NFXCF_SANITY_TX_HASH,
            "logIndex": "0x1",
            "blockNumber": hex(NFXCF_SANITY_BLOCK),
        }
        ts_iso = "2026-12-10T07:10:59+00:00"
        self.assertIsNotNone(decode_nfxcf_mint_log(base_valid, ts_iso))
        # Malformed / out-of-range / invalid logs must all return None cleanly
        bad_logs: list[Any] = [
            "not-a-dict",
            dict(base_valid, removed=True),
            dict(base_valid, data="0xZZZZ"),  # invalid hex
            dict(base_valid, data="0x0"),  # zero amount
            dict(base_valid, data="-100"),  # negative
            dict(base_valid, topics=[TOPIC_TRANSFER, TOPIC_ZERO_ADDRESS, "0x" + "f" * 64]),  # non-zero upper bytes
            dict(base_valid, topics=[TOPIC_TRANSFER, TOPIC_ZERO_ADDRESS, TOPIC_ZERO_ADDRESS]),  # zero recipient
            dict(base_valid, transactionHash="0xshort"),  # bad tx_hash
            dict(base_valid, logIndex="-1"),  # negative logIndex
            dict(base_valid, blockNumber=hex(NFXCF_START_BLOCK - 5)),  # before event start block
        ]
        for bad in bad_logs:
            self.assertIsNone(decode_nfxcf_mint_log(bad, ts_iso))
        # Block beyond max_block bound rejected
        self.assertIsNone(
            decode_nfxcf_mint_log(base_valid, ts_iso, min_block=NFXCF_START_BLOCK, max_block=NFXCF_SANITY_BLOCK - 1)
        )
        # Direct event validator also rejects zero recipient
        bad_ev = NfxcfMintEvent(
            event_key=f"{NFXCF_SANITY_TX_HASH}:1",
            tx_hash=NFXCF_SANITY_TX_HASH,
            log_index=1,
            block_number=NFXCF_SANITY_BLOCK,
            block_timestamp=ts_iso,
            recipient=ZERO_ADDRESS_20,
            amount_raw=96_825_099,
            amount_nfxcf=NFXCF_SANITY_AMOUNT,
        )
        self.assertIsNone(validate_nfxcf_mint_event(bad_ev))

        # 2. Wrong chainId (e.g. BSC 0x38) MUST abort sync_once without mutating stored state
        store = InMemoryNfxcfStore()
        monitor = NfxcfParticipantMonitor(store=store, chunk_size=5000)

        async def _wrong_chain_rpc(method: str, _params: list[Any], **_kw: Any) -> Any:
            if method == "eth_chainId":
                return "0x38"  # BSC!
            return hex(NFXCF_START_BLOCK + 500)

        monitor._rpc_pool.rpc_call = _wrong_chain_rpc  # type: ignore[method-assign]
        with self.assertRaises(RPCError):
            await monitor.sync_once(now_utc=datetime(2026, 12, 10, 10, 0, tzinfo=timezone.utc))
        self.assertEqual((await store.get_state()).last_scanned_block, NFXCF_START_BLOCK - 1)

        # 3. Non-list eth_getLogs response MUST raise RPCError (never silently skip blocks!)
        monitor._chain_verified_until = 0.0

        async def _malformed_logs_rpc(method: str, _params: list[Any], **_kw: Any) -> Any:
            if method == "eth_chainId":
                return "0x1"
            if method == "eth_blockNumber":
                return hex(NFXCF_START_BLOCK + 500)
            if method == "eth_getLogs":
                return {"unexpected": "object"}  # Buggy RPC!
            return None

        monitor._rpc_pool.rpc_call = _malformed_logs_rpc  # type: ignore[method-assign]
        with self.assertRaises(RPCError):
            await monitor.sync_once(now_utc=datetime(2026, 12, 10, 10, 0, tzinfo=timezone.utc))
        self.assertEqual((await store.get_state()).last_scanned_block, NFXCF_START_BLOCK - 1)

        # 4. Premature end_block guard: server clock >= EVENT_END_UTC while safe_head is still <= EVENT_END_TS
        async def _boundary_lag_rpc(method: str, params: list[Any], **_kw: Any) -> Any:
            if method == "eth_chainId":
                return "0x1"
            if method == "eth_blockNumber":
                return hex(NFXCF_START_BLOCK + 200)
            if method == "eth_getBlockByNumber":
                return {"timestamp": hex(EVENT_END_TS - 30)}  # Safe head hasn't crossed EVENT_END_TS yet!
            if method == "eth_getLogs":
                return []
            return None

        monitor._rpc_pool.rpc_call = _boundary_lag_rpc  # type: ignore[method-assign]
        res_lag = await monitor.sync_once(now_utc=datetime(2027, 1, 30, 0, 0, 5, tzinfo=timezone.utc))
        self.assertIsNone(res_lag["end_block"])  # MUST NOT lock end_block prematurely!
        self.assertFalse((await store.get_state()).final_report_sent)

        # 5. Atomic PostgresNfxcfStore.commit_chunk uses a single transaction & rolls back on failure
        tx_committed = 0
        tx_rolled_back = 0
        persisted_rows: dict[str, Any] = {}
        persisted_lsb = NFXCF_START_BLOCK - 1
        fail_state_update = False

        class _TxConn:
            def __init__(self) -> None:
                self._staged_rows: dict[str, Any] = {}
                self._staged_lsb: Optional[int] = None

            @asynccontextmanager
            async def transaction(self) -> Any:
                nonlocal tx_committed, tx_rolled_back, persisted_lsb
                self._staged_rows = dict(persisted_rows)
                self._staged_lsb = persisted_lsb
                try:
                    yield
                    persisted_rows.clear()
                    persisted_rows.update(self._staged_rows)
                    persisted_lsb = self._staged_lsb
                    tx_committed += 1
                except Exception:
                    tx_rolled_back += 1
                    raise

            async def execute(self, _sql: str, *_a: Any) -> str:
                return "OK"

            async def executemany(self, _sql: str, rows: list[tuple[Any, ...]]) -> None:
                for r in rows:
                    self._staged_rows.setdefault(r[0], r)

            async def fetchrow(self, sql: str, *args: Any) -> Any:
                if "UPDATE public.nfxcf_state" in sql:
                    if fail_state_update:
                        raise RuntimeError("Simulated mid-tx DB failure")
                    self._staged_lsb = max(self._staged_lsb or 0, int(args[0]))
                    return {
                        "last_scanned_block": self._staged_lsb,
                        "end_block": None,
                        "last_milestone_alerted": 0,
                        "last_daily_summary_date": None,
                        "final_report_sent": False,
                        "updated_at": datetime.now(timezone.utc),
                    }
                return None

        class _FakeDb:
            async def _run_with_retry(self, _op: str, fn: Any) -> Any:
                return await fn(_TxConn())

        pg_store = PostgresNfxcfStore(_FakeDb())
        valid_ev = decode_nfxcf_mint_log(base_valid, ts_iso)
        assert valid_ev is not None

        # Simulate mid-transaction failure -> MUST roll back BOTH mints and last_scanned_block!
        fail_state_update = True
        with self.assertRaises(RuntimeError):
            await pg_store.commit_chunk([valid_ev], last_scanned_block=NFXCF_SANITY_BLOCK)
        self.assertEqual(tx_rolled_back, 1)
        self.assertEqual(len(persisted_rows), 0)
        self.assertEqual(persisted_lsb, NFXCF_START_BLOCK - 1)

        # Retry succeeds atomically with in-batch duplicate deduped to 1 row
        fail_state_update = False
        cnt, st = await pg_store.commit_chunk([valid_ev, valid_ev], last_scanned_block=NFXCF_SANITY_BLOCK)
        self.assertEqual(tx_committed, 1)
        self.assertEqual(cnt, 1)
        self.assertEqual(len(persisted_rows), 1)
        self.assertEqual(st.last_scanned_block, NFXCF_SANITY_BLOCK)

        # 6. Transient DB error in Telegram _render_nfxcf_view returns Bengali warning (not fake 0s!)
        class _BrokenNfxcf:
            async def get_metrics(self) -> Any:
                raise RuntimeError("DB connection reset")

        settings = Settings(
            telegram_bot_token="dummy",
            admin_id=9001,
            alert_chat_id=-100888,
            database_url="postgresql://postgres:pass@localhost:5432/postgres",
        )
        mem_db = InMemoryDatabase(admin_id=9001, alert_chat_id=-100888)
        pe = PriceEngine(chains=settings.chains)

        async def _noop(_a: LiquidityAlert) -> bool:
            return True

        w3 = Web3LiquidityMonitor(chains=settings.chains, db=mem_db, price_engine=pe, alert_callback=_noop)
        tg_bot = TelegramAdminBot(
            settings=settings,
            db=mem_db,
            monitor=w3,
            watchdog=WatchdogSupervisor(db=mem_db),
            nfxcf_monitor=_BrokenNfxcf(),
        )
        err_txt, _ = await tg_bot._render_nfxcf_view("count")
        self.assertIn("লোড করা যায়নি", err_txt)
        self.assertNotIn("0</b>", err_txt)


if __name__ == "__main__":
    unittest.main()

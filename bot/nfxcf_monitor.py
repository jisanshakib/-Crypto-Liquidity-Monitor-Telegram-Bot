"""Isolated nFXCF (Plume FALX Structured Credit Facility) Participant Counter Subsystem.

Completely standalone, read-only JSON-RPC subsystem for tracking Ethereum Mainnet
nFXCF mint events during the Binance Wallet RWA Earn Season:
  - Period: 2026-12-01 00:00:00 UTC to 2027-01-29 23:59:59 UTC
  - Token:  0x066d10e240999aea6798b2e2ca0bdac2923cbdff (6 decimals)
  - Pool:   $50,000 USD paid in BNB (equally shared estimate = 50000 / unique_participants)

Isolation guarantees:
  - Uses dedicated PostgreSQL tables (`nfxcf_mint_events`, `nfxcf_state`) and never
    touches existing liquidity/wallet tables (`watched_tokens`, `watched_wallets`,
    `wallet_events`, `processed_events`, `chain_cursors`).
  - Uses its own read-only HTTP JSON-RPC failover pool with exponential backoff and
    per-endpoint cooldowns. Never asks for or uses private keys or seed phrases.
  - Runs as its own supervised Watchdog worker (`nfxcf_counter`) so RPC errors or
    transient failures never impact existing monitoring loops.
"""

from __future__ import annotations

import asyncio
import html
import logging
import os
import random
import re
import time
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from typing import Any, AsyncIterator, Awaitable, Callable, Optional

from bot.abis import TOPIC_TRANSFER
from bot.cache import TTLCache
from bot.models import utc_now_iso
from bot.watchdog import HeartbeatCallback
from bot.web3_monitor import RPCError, RPCFailoverPool, parse_hex_int

try:
    from zoneinfo import ZoneInfo

    DHAKA_TZ: Any = ZoneInfo("Asia/Dhaka")
except Exception:  # pragma: no cover - fallback when tzdata is unavailable on Windows
    DHAKA_TZ = timezone(timedelta(hours=6))

logger = logging.getLogger("bot.nfxcf_monitor")

# =============================================================================
# Authoritative Event & Contract Constants (Ethereum Mainnet, chainId = 1)
# =============================================================================

NFXCF_CHAIN_ID = 1
NFXCF_TOKEN_ADDRESS = "0x066d10e240999aea6798b2e2ca0bdac2923cbdff"
NFXCF_TOKEN_DECIMALS = 6
NFXCF_NEST_VAULT_ADDRESS = "0x4738386d69cf5a7ac088da2887fc0df02795c5e7"
NEST_VAULT_PREDICATE_PROXY_ADDRESS = "0xfC0c4222B3A0c9B060C0B959DEc62442036b9035"
ETH_USDC_ADDRESS = "0xA0b86991c6218b36c1d19d4a2e9eB0cE3606eB48"

# Sanity check reference transaction
NFXCF_SANITY_TX_HASH = "0xdc0680d96dde7278442ebcbb693c36ca9e5eb52a353a360e41075d691f01d583"
NFXCF_SANITY_BLOCK = 26_598_215
NFXCF_SANITY_AMOUNT = Decimal("96.825099")
NFXCF_SANITY_RECIPIENT = "0x9b391c655e847033ee163a95d441b975ed23c553"

# Event period boundaries
EVENT_START_UTC = datetime(2026, 12, 1, 0, 0, 0, tzinfo=timezone.utc)
EVENT_END_UTC = datetime(2027, 1, 29, 23, 59, 59, tzinfo=timezone.utc)
EVENT_START_TS = int(EVENT_START_UTC.timestamp())
EVENT_END_TS = int(EVENT_END_UTC.timestamp())

# Block scanning & counting constants
NFXCF_START_BLOCK = 26_531_542  # 2026-12-01 00:00:00 UTC
NFXCF_REORG_CONFIRMATIONS = 12
NFXCF_MAX_CHUNK_BLOCKS = 5_000
NFXCF_PRIZE_POOL_USD = Decimal("50000")
NFXCF_IMPLIED_PRICE_USDC = Decimal("1.053")
NFXCF_TYPICAL_MIN = Decimal("90")
NFXCF_TYPICAL_MAX = Decimal("110")
NFXCF_ELIGIBLE_MIN_SHARES = Decimal("95")  # ~100 USDC / 1.053
NFXCF_HOLDING_MIN_SHARES = Decimal("90")
NFXCF_MILESTONE_STEP = 500
NFXCF_DAILY_SUMMARY_HOUR_DHAKA = 21  # 21:00 Asia/Dhaka

# ERC-20 mint filter & balanceOf selector
TOPIC_ZERO_ADDRESS = "0x0000000000000000000000000000000000000000000000000000000000000000"
ZERO_ADDRESS_20 = "0x0000000000000000000000000000000000000000"
SELECTOR_BALANCE_OF = "0x70a08231"
UINT256_MAX = (1 << 256) - 1

_HEX_ADDR_RE = re.compile(r"^0x[0-9a-f]{40}$")
_HEX_HASH_RE = re.compile(r"^0x[0-9a-f]{64}$")
_HEX_DATA_RE = re.compile(r"^0x[0-9a-f]+$")

# Validation baseline (~block 26598340 on 2026-12-10)
NFXCF_BASELINE_BLOCK = 26_598_340
NFXCF_BASELINE_MINT_EVENTS = 2_983
NFXCF_BASELINE_UNIQUE_PARTICIPANTS = 2_976
NFXCF_BASELINE_TOTAL_MINTED = Decimal("328228.205575")
NFXCF_BASELINE_TYPICAL_JOINS = 2_910
NFXCF_BASELINE_GTE_95_RECIPIENTS = 2_972
NFXCF_BASELINE_EST_REWARD_USD = Decimal("16.80")

# Default read-only Ethereum Mainnet fallback RPC endpoints
DEFAULT_NFXCF_RPC_URLS = [
    "https://gateway.tenderly.co/public/mainnet",
    "https://rpc.mevblocker.io",
    "https://eth-mainnet.public.blastapi.io",
    "https://ethereum-rpc.publicnode.com",
]

ScheduledSendCallback = Callable[[str], Awaitable[bool]]


def _esc(val: Any) -> str:
    return html.escape(str(val or ""), quote=False)


def _to_utc_dt(value: Any) -> datetime:
    if isinstance(value, datetime):
        return value if value.tzinfo is not None else value.replace(tzinfo=timezone.utc)
    if isinstance(value, str) and value:
        try:
            dt = datetime.fromisoformat(value.replace("Z", "+00:00"))
            return dt if dt.tzinfo is not None else dt.replace(tzinfo=timezone.utc)
        except ValueError:
            pass
    return datetime.now(timezone.utc)


def build_nfxcf_rpc_urls(extra_eth_rpcs: Optional[list[str]] = None) -> list[str]:
    """Assemble deduplicated ordered list of read-only Ethereum RPC URLs for nFXCF."""
    urls: list[str] = []
    env_raw = os.getenv("NFXCF_ETH_RPC_URLS", "").strip()
    if env_raw:
        urls.extend(u.strip() for u in env_raw.split(",") if u.strip())
    urls.extend(DEFAULT_NFXCF_RPC_URLS)
    if extra_eth_rpcs:
        urls.extend(u.strip() for u in extra_eth_rpcs if u and u.strip())
    return list(dict.fromkeys(urls))


# =============================================================================
# Isolated Domain Models
# =============================================================================


@dataclass
class NfxcfMintEvent:
    """Single deduplicated nFXCF mint log (from = 0x0 on NFXCF_TOKEN_ADDRESS)."""

    event_key: str  # f"{tx_hash}:{log_index}"
    tx_hash: str
    log_index: int
    block_number: int
    block_timestamp: str  # UTC ISO-8601
    recipient: str  # lowercase 0x...
    amount_raw: int  # raw uint256 (6 decimals)
    amount_nfxcf: Decimal  # Decimal(amount_raw) / Decimal("1000000")


@dataclass
class NfxcfState:
    """Persistent scan & notification checkpoint for the nFXCF subsystem."""

    last_scanned_block: int = NFXCF_START_BLOCK - 1
    end_block: Optional[int] = None
    last_milestone_alerted: int = 0
    last_daily_summary_date: Optional[str] = None  # YYYY-MM-DD in Asia/Dhaka
    final_report_sent: bool = False
    updated_at: Optional[str] = None


@dataclass
class NfxcfMetrics:
    """Aggregated on-chain nFXCF participant metrics."""

    mint_events: int = 0
    unique_participants: int = 0
    total_minted_nfxcf: Decimal = Decimal("0")
    typical_joins: int = 0  # mint events with 90 <= amount <= 110 nFXCF
    gte_95_recipients: int = 0  # distinct wallets with >= 95 nFXCF minted
    estimated_reward_usd: Decimal = Decimal("0")
    last_scanned_block: int = NFXCF_START_BLOCK - 1
    end_block: Optional[int] = None
    final_report_sent: bool = False
    period_ended: bool = False


@dataclass
class NfxcfDailyMetrics:
    """Today's (Asia/Dhaka calendar day) nFXCF mint activity."""

    dhaka_date: str  # YYYY-MM-DD
    mint_events_today: int = 0
    unique_wallets_today: int = 0
    new_participants_today: int = 0
    total_minted_today: Decimal = Decimal("0")
    typical_joins_today: int = 0
    overall: NfxcfMetrics = field(default_factory=NfxcfMetrics)


def normalize_eth_address(raw: Any) -> Optional[str]:
    """Validate and normalize an Ethereum address to lowercase `0x` + 40 hex chars."""
    if not isinstance(raw, str):
        return None
    cleaned = raw.strip().lower()
    if _HEX_ADDR_RE.match(cleaned):
        return cleaned
    return None


def validate_nfxcf_mint_event(
    ev: NfxcfMintEvent,
    *,
    min_block: int = NFXCF_START_BLOCK,
    max_block: Optional[int] = None,
) -> Optional[NfxcfMintEvent]:
    """Validate & normalize an `NfxcfMintEvent` before persistence; return None if invalid."""
    tx_hash = str(ev.tx_hash or "").strip().lower()
    if not _HEX_HASH_RE.match(tx_hash):
        return None
    recipient = normalize_eth_address(ev.recipient)
    if recipient is None or recipient == ZERO_ADDRESS_20:
        return None
    try:
        log_index = int(ev.log_index)
        block_number = int(ev.block_number)
        amount_raw = int(ev.amount_raw)
    except (TypeError, ValueError):
        return None
    if log_index < 0:
        return None
    if block_number < min_block:
        return None
    if max_block is not None and block_number > max_block:
        return None
    if amount_raw <= 0 or amount_raw > UINT256_MAX:
        return None

    canonical_key = f"{tx_hash}:{log_index}"
    canonical_amount = Decimal(amount_raw) / Decimal("1000000")
    ts_iso = _to_utc_dt(ev.block_timestamp).isoformat()
    return NfxcfMintEvent(
        event_key=canonical_key,
        tx_hash=tx_hash,
        log_index=log_index,
        block_number=block_number,
        block_timestamp=ts_iso,
        recipient=recipient,
        amount_raw=amount_raw,
        amount_nfxcf=canonical_amount,
    )


def decode_nfxcf_mint_log(
    log: dict[str, Any],
    block_timestamp_iso: str,
    *,
    min_block: int = NFXCF_START_BLOCK,
    max_block: Optional[int] = None,
) -> Optional[NfxcfMintEvent]:
    """Decode and strictly validate an ERC-20 Transfer mint log matching the nFXCF spec.

    - Recipient = "0x" + topics[2][-40:] (validated 32-byte zero-padded address, non-zero)
    - Amount = int(data, 16) / 1_000_000 (exact 6-decimal Decimal, > 0 and <= uint256)
    - Dedupe key = tx_hash + ":" + str(log_index)
    - Block bounds enforced strictly: min_block <= block_number <= max_block
    """
    if not isinstance(log, dict):
        return None
    if log.get("removed"):
        return None
    topics = log.get("topics")
    if not isinstance(topics, (list, tuple)) or len(topics) < 3:
        return None
    if str(topics[0] or "").strip().lower() != TOPIC_TRANSFER:
        return None
    if str(topics[1] or "").strip().lower() != TOPIC_ZERO_ADDRESS:
        return None

    addr = normalize_eth_address(log.get("address"))
    if addr != NFXCF_TOKEN_ADDRESS:
        return None

    topic2 = str(topics[2] or "").strip().lower()
    if not _HEX_HASH_RE.match(topic2) or topic2[2:26] != "0" * 24:
        return None
    recipient = "0x" + topic2[-40:]
    if recipient == ZERO_ADDRESS_20:
        return None

    raw_data = str(log.get("data") or "").strip().lower()
    try:
        if raw_data.startswith("0x"):
            if not _HEX_DATA_RE.match(raw_data):
                return None
            amount_raw = int(raw_data, 16)
        elif raw_data.isdigit():
            amount_raw = int(raw_data, 10)
        else:
            return None
    except ValueError:
        return None
    if amount_raw <= 0 or amount_raw > UINT256_MAX:
        return None

    tx_hash = str(log.get("transactionHash") or "").strip().lower()
    if not _HEX_HASH_RE.match(tx_hash):
        return None

    try:
        raw_log_idx = log.get("logIndex")
        raw_blk = log.get("blockNumber")
        if raw_log_idx is None or raw_blk is None:
            return None
        log_index = parse_hex_int(raw_log_idx)
        block_number = parse_hex_int(raw_blk)
    except (TypeError, ValueError):
        return None

    if log_index < 0 or block_number < min_block:
        return None
    if max_block is not None and block_number > max_block:
        return None

    amount_nfxcf = Decimal(amount_raw) / Decimal("1000000")
    event_key = f"{tx_hash}:{log_index}"
    return NfxcfMintEvent(
        event_key=event_key,
        tx_hash=tx_hash,
        log_index=log_index,
        block_number=block_number,
        block_timestamp=_to_utc_dt(block_timestamp_iso).isoformat(),
        recipient=recipient,
        amount_raw=amount_raw,
        amount_nfxcf=amount_nfxcf,
    )


def compute_estimated_reward_usd(unique_participants: int) -> Decimal:
    """Compute estimated equal-share USD reward: 50000 / unique_participants."""
    if unique_participants <= 0:
        return Decimal("0")
    return NFXCF_PRIZE_POOL_USD / Decimal(unique_participants)


# =============================================================================
# Isolated Persistence Backends (PostgreSQL + InMemory for Tests)
# =============================================================================

NFXCF_SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS public.nfxcf_mint_events (
    event_key           TEXT PRIMARY KEY,
    tx_hash             TEXT NOT NULL,
    log_index           INTEGER NOT NULL CHECK (log_index >= 0),
    block_number        BIGINT NOT NULL CHECK (block_number >= 26531542),
    block_timestamp     TIMESTAMPTZ NOT NULL,
    recipient           TEXT NOT NULL,
    amount_raw          NUMERIC(78, 0) NOT NULL CHECK (amount_raw > 0),
    amount_nfxcf        DOUBLE PRECISION NOT NULL CHECK (amount_nfxcf > 0),
    created_at          TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_nfxcf_mint_events_recipient
    ON public.nfxcf_mint_events (recipient);

CREATE INDEX IF NOT EXISTS idx_nfxcf_mint_events_block
    ON public.nfxcf_mint_events (block_number);

CREATE INDEX IF NOT EXISTS idx_nfxcf_mint_events_ts
    ON public.nfxcf_mint_events (block_timestamp DESC);

CREATE TABLE IF NOT EXISTS public.nfxcf_state (
    id                      INTEGER PRIMARY KEY DEFAULT 1 CHECK (id = 1),
    last_scanned_block      BIGINT NOT NULL DEFAULT 26531541,
    end_block               BIGINT,
    last_milestone_alerted  INTEGER NOT NULL DEFAULT 0,
    last_daily_summary_date TEXT,
    final_report_sent       BOOLEAN NOT NULL DEFAULT FALSE,
    updated_at              TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
"""


@asynccontextmanager
async def _maybe_transaction(conn: Any) -> AsyncIterator[None]:
    """Use an atomic PostgreSQL transaction when supported by `conn`."""
    tx_fn = getattr(conn, "transaction", None)
    if callable(tx_fn):
        async with tx_fn():
            yield
    else:
        yield


def _row_to_nfxcf_state(row: Any) -> NfxcfState:
    if row is None:
        return NfxcfState()
    lsb = row["last_scanned_block"]
    eb = row["end_block"]
    lm = row["last_milestone_alerted"]
    upd = row["updated_at"]
    return NfxcfState(
        last_scanned_block=max(NFXCF_START_BLOCK - 1, int(lsb)) if lsb is not None else NFXCF_START_BLOCK - 1,
        end_block=int(eb) if eb is not None else None,
        last_milestone_alerted=max(0, int(lm)) if lm is not None else 0,
        last_daily_summary_date=row["last_daily_summary_date"],
        final_report_sent=bool(row["final_report_sent"]) if row["final_report_sent"] is not None else False,
        updated_at=upd.isoformat() if isinstance(upd, datetime) else (str(upd) if upd else None),
    )


def _dedupe_and_validate_batch(
    events: list[NfxcfMintEvent],
    *,
    max_block: Optional[int] = None,
) -> list[NfxcfMintEvent]:
    """Validate and deduplicate a batch of mint events by canonical `event_key`."""
    deduped: dict[str, NfxcfMintEvent] = {}
    for ev in events:
        valid = validate_nfxcf_mint_event(ev, min_block=NFXCF_START_BLOCK, max_block=max_block)
        if valid is not None and valid.event_key not in deduped:
            deduped[valid.event_key] = valid
    return list(deduped.values())


class PostgresNfxcfStore:
    """Dedicated PostgreSQL store for nFXCF tables reusing the asyncpg pool without touching other tables."""

    def __init__(self, db: Any) -> None:
        self._db = db
        self._schema_ready = False

    async def ensure_schema(self) -> None:
        if self._schema_ready:
            return
        await self._db._run_with_retry("nfxcf_ensure_schema", lambda c: c.execute(NFXCF_SCHEMA_SQL))
        await self._db._run_with_retry(
            "nfxcf_init_state",
            lambda c: c.execute(
                """
                INSERT INTO public.nfxcf_state (id, last_scanned_block)
                VALUES (1, $1)
                ON CONFLICT (id) DO NOTHING
                """,
                NFXCF_START_BLOCK - 1,
            ),
        )
        self._schema_ready = True

    async def get_state(self) -> NfxcfState:
        await self.ensure_schema()
        row = await self._db._run_with_retry(
            "nfxcf_get_state",
            lambda c: c.fetchrow(
                """
                SELECT last_scanned_block, end_block, last_milestone_alerted,
                       last_daily_summary_date, final_report_sent, updated_at
                FROM public.nfxcf_state
                WHERE id = 1
                """
            ),
        )
        return _row_to_nfxcf_state(row)

    async def update_state(
        self,
        *,
        last_scanned_block: Optional[int] = None,
        end_block: Optional[int] = None,
        last_milestone_alerted: Optional[int] = None,
        last_daily_summary_date: Optional[str] = None,
        final_report_sent: Optional[bool] = None,
    ) -> NfxcfState:
        await self.ensure_schema()
        sets: list[str] = ["updated_at = NOW()"]
        args: list[Any] = []
        if last_scanned_block is not None:
            clamped_lsb = max(NFXCF_START_BLOCK - 1, int(last_scanned_block))
            args.append(clamped_lsb)
            sets.append(f"last_scanned_block = GREATEST(last_scanned_block, ${len(args)})")
        if end_block is not None:
            eb_val = int(end_block)
            if eb_val < NFXCF_START_BLOCK:
                raise ValueError(f"Invalid nFXCF end_block {eb_val} (< {NFXCF_START_BLOCK})")
            args.append(eb_val)
            sets.append(f"end_block = COALESCE(end_block, ${len(args)})")
        if last_milestone_alerted is not None:
            args.append(max(0, int(last_milestone_alerted)))
            sets.append(f"last_milestone_alerted = GREATEST(last_milestone_alerted, ${len(args)})")
        if last_daily_summary_date is not None:
            args.append(str(last_daily_summary_date))
            sets.append(f"last_daily_summary_date = ${len(args)}")
        if final_report_sent is not None:
            args.append(bool(final_report_sent))
            sets.append(f"final_report_sent = (final_report_sent OR ${len(args)})")

        sql = f"""
            UPDATE public.nfxcf_state
            SET {', '.join(sets)}
            WHERE id = 1
            RETURNING last_scanned_block, end_block, last_milestone_alerted,
                      last_daily_summary_date, final_report_sent, updated_at
        """
        row = await self._db._run_with_retry("nfxcf_update_state", lambda c: c.fetchrow(sql, *args))
        return _row_to_nfxcf_state(row) if row is not None else await self.get_state()

    async def bulk_insert_mints(self, events: list[NfxcfMintEvent]) -> int:
        clean_events = _dedupe_and_validate_batch(events)
        if not clean_events:
            return 0
        await self.ensure_schema()
        sql = """
            INSERT INTO public.nfxcf_mint_events (
                event_key, tx_hash, log_index, block_number, block_timestamp,
                recipient, amount_raw, amount_nfxcf
            )
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
            ON CONFLICT (event_key) DO NOTHING
        """
        rows_args = [
            (
                ev.event_key,
                ev.tx_hash,
                ev.log_index,
                ev.block_number,
                _to_utc_dt(ev.block_timestamp),
                ev.recipient,
                ev.amount_raw,
                float(ev.amount_nfxcf),
            )
            for ev in clean_events
        ]

        async def _op(conn: Any) -> int:
            async with _maybe_transaction(conn):
                await conn.executemany(sql, rows_args)
            return len(rows_args)

        return await self._db._run_with_retry("nfxcf_bulk_insert_mints", _op)

    async def commit_chunk(
        self,
        events: list[NfxcfMintEvent],
        *,
        last_scanned_block: int,
        end_block: Optional[int] = None,
    ) -> tuple[int, NfxcfState]:
        """Atomically persist a scanned chunk's mints AND advance `last_scanned_block` in one DB tx."""
        clamped_lsb = max(NFXCF_START_BLOCK - 1, int(last_scanned_block))
        clean_events = _dedupe_and_validate_batch(events, max_block=clamped_lsb)
        if end_block is not None and int(end_block) < NFXCF_START_BLOCK:
            raise ValueError(f"Invalid nFXCF end_block {end_block} (< {NFXCF_START_BLOCK})")
        await self.ensure_schema()

        insert_sql = """
            INSERT INTO public.nfxcf_mint_events (
                event_key, tx_hash, log_index, block_number, block_timestamp,
                recipient, amount_raw, amount_nfxcf
            )
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
            ON CONFLICT (event_key) DO NOTHING
        """
        rows_args = [
            (
                ev.event_key,
                ev.tx_hash,
                ev.log_index,
                ev.block_number,
                _to_utc_dt(ev.block_timestamp),
                ev.recipient,
                ev.amount_raw,
                float(ev.amount_nfxcf),
            )
            for ev in clean_events
        ]

        if end_block is not None:
            state_sql = """
                UPDATE public.nfxcf_state
                SET last_scanned_block = GREATEST(last_scanned_block, $1),
                    end_block = COALESCE(end_block, $2),
                    updated_at = NOW()
                WHERE id = 1
                RETURNING last_scanned_block, end_block, last_milestone_alerted,
                          last_daily_summary_date, final_report_sent, updated_at
            """
            state_args: tuple[Any, ...] = (clamped_lsb, int(end_block))
        else:
            state_sql = """
                UPDATE public.nfxcf_state
                SET last_scanned_block = GREATEST(last_scanned_block, $1),
                    updated_at = NOW()
                WHERE id = 1
                RETURNING last_scanned_block, end_block, last_milestone_alerted,
                          last_daily_summary_date, final_report_sent, updated_at
            """
            state_args = (clamped_lsb,)

        async def _tx_commit(conn: Any) -> tuple[int, NfxcfState]:
            async with _maybe_transaction(conn):
                if rows_args:
                    await conn.executemany(insert_sql, rows_args)
                row = await conn.fetchrow(state_sql, *state_args)
                st = _row_to_nfxcf_state(row) if row is not None else NfxcfState(last_scanned_block=clamped_lsb)
                return len(rows_args), st

        return await self._db._run_with_retry("nfxcf_commit_chunk", _tx_commit)

    async def get_metrics(self, *, now_utc: Optional[datetime] = None) -> NfxcfMetrics:
        await self.ensure_schema()
        state = await self.get_state()
        row = await self._db._run_with_retry(
            "nfxcf_get_metrics",
            lambda c: c.fetchrow(
                """
                SELECT
                    COUNT(*) AS mint_events,
                    COUNT(DISTINCT recipient) AS unique_participants,
                    COALESCE(SUM(amount_raw), 0) AS total_raw,
                    COUNT(*) FILTER (WHERE amount_raw >= 90000000 AND amount_raw <= 110000000) AS typical_joins,
                    (
                        SELECT COUNT(*)
                        FROM (
                            SELECT recipient
                            FROM public.nfxcf_mint_events
                            GROUP BY recipient
                            HAVING SUM(amount_raw) >= 95000000
                        ) sub
                    ) AS gte_95_recipients
                FROM public.nfxcf_mint_events
                """
            ),
        )
        mint_events = int(row["mint_events"] or 0) if row else 0
        unique_p = int(row["unique_participants"] or 0) if row else 0
        total_raw = Decimal(str(row["total_raw"] or 0)) if row else Decimal("0")
        total_minted = total_raw / Decimal("1000000")
        typical = int(row["typical_joins"] or 0) if row else 0
        gte_95 = int(row["gte_95_recipients"] or 0) if row else 0
        cur_now = now_utc or datetime.now(timezone.utc)
        return NfxcfMetrics(
            mint_events=mint_events,
            unique_participants=unique_p,
            total_minted_nfxcf=total_minted,
            typical_joins=typical,
            gte_95_recipients=gte_95,
            estimated_reward_usd=compute_estimated_reward_usd(unique_p),
            last_scanned_block=state.last_scanned_block,
            end_block=state.end_block,
            final_report_sent=state.final_report_sent,
            period_ended=cur_now >= EVENT_END_UTC,
        )

    async def get_daily_metrics(self, *, now_utc: Optional[datetime] = None) -> NfxcfDailyMetrics:
        await self.ensure_schema()
        cur_utc = now_utc or datetime.now(timezone.utc)
        cur_dhaka = cur_utc.astimezone(DHAKA_TZ)
        day_start_dhaka = cur_dhaka.replace(hour=0, minute=0, second=0, microsecond=0)
        day_end_dhaka = day_start_dhaka + timedelta(days=1)
        start_utc = day_start_dhaka.astimezone(timezone.utc)
        end_utc = day_end_dhaka.astimezone(timezone.utc)

        row = await self._db._run_with_retry(
            "nfxcf_get_daily_metrics",
            lambda c: c.fetchrow(
                """
                SELECT
                    COUNT(*) AS mint_events_today,
                    COUNT(DISTINCT recipient) AS unique_wallets_today,
                    COALESCE(SUM(amount_raw), 0) AS total_raw_today,
                    COUNT(*) FILTER (WHERE amount_raw >= 90000000 AND amount_raw <= 110000000) AS typical_today,
                    (
                        SELECT COUNT(*)
                        FROM (
                            SELECT recipient, MIN(block_timestamp) AS first_seen
                            FROM public.nfxcf_mint_events
                            GROUP BY recipient
                        ) firsts
                        WHERE firsts.first_seen >= $1 AND firsts.first_seen < $2
                    ) AS new_participants_today
                FROM public.nfxcf_mint_events
                WHERE block_timestamp >= $1 AND block_timestamp < $2
                """,
                start_utc,
                end_utc,
            ),
        )
        overall = await self.get_metrics(now_utc=cur_utc)
        total_raw = Decimal(str(row["total_raw_today"] or 0)) if row else Decimal("0")
        return NfxcfDailyMetrics(
            dhaka_date=cur_dhaka.strftime("%Y-%m-%d"),
            mint_events_today=int(row["mint_events_today"] or 0) if row else 0,
            unique_wallets_today=int(row["unique_wallets_today"] or 0) if row else 0,
            new_participants_today=int(row["new_participants_today"] or 0) if row else 0,
            total_minted_today=total_raw / Decimal("1000000"),
            typical_joins_today=int(row["typical_today"] or 0) if row else 0,
            overall=overall,
        )

    async def list_distinct_recipients(self, limit: int = 50) -> list[str]:
        await self.ensure_schema()
        rows = await self._db._run_with_retry(
            "nfxcf_list_recipients",
            lambda c: c.fetch(
                """
                SELECT DISTINCT recipient
                FROM public.nfxcf_mint_events
                ORDER BY recipient ASC
                LIMIT $1
                """,
                int(limit),
            ),
        )
        return [str(r["recipient"]).lower() for r in (rows or [])]


class InMemoryNfxcfStore:
    """In-memory drop-in store for nFXCF unit & integration tests."""

    def __init__(self) -> None:
        self._events: dict[str, NfxcfMintEvent] = {}
        self._state = NfxcfState(updated_at=utc_now_iso())

    async def ensure_schema(self) -> None:
        return None

    async def get_state(self) -> NfxcfState:
        return NfxcfState(
            last_scanned_block=self._state.last_scanned_block,
            end_block=self._state.end_block,
            last_milestone_alerted=self._state.last_milestone_alerted,
            last_daily_summary_date=self._state.last_daily_summary_date,
            final_report_sent=self._state.final_report_sent,
            updated_at=self._state.updated_at,
        )

    async def update_state(
        self,
        *,
        last_scanned_block: Optional[int] = None,
        end_block: Optional[int] = None,
        last_milestone_alerted: Optional[int] = None,
        last_daily_summary_date: Optional[str] = None,
        final_report_sent: Optional[bool] = None,
    ) -> NfxcfState:
        if last_scanned_block is not None:
            self._state.last_scanned_block = max(
                self._state.last_scanned_block,
                max(NFXCF_START_BLOCK - 1, int(last_scanned_block)),
            )
        if end_block is not None:
            eb_val = int(end_block)
            if eb_val < NFXCF_START_BLOCK:
                raise ValueError(f"Invalid nFXCF end_block {eb_val} (< {NFXCF_START_BLOCK})")
            if self._state.end_block is None:
                self._state.end_block = eb_val
        if last_milestone_alerted is not None:
            self._state.last_milestone_alerted = max(
                self._state.last_milestone_alerted, max(0, int(last_milestone_alerted))
            )
        if last_daily_summary_date is not None:
            self._state.last_daily_summary_date = str(last_daily_summary_date)
        if final_report_sent is not None:
            self._state.final_report_sent = self._state.final_report_sent or bool(final_report_sent)
        self._state.updated_at = utc_now_iso()
        return await self.get_state()

    async def bulk_insert_mints(self, events: list[NfxcfMintEvent]) -> int:
        clean_events = _dedupe_and_validate_batch(events)
        inserted = 0
        for ev in clean_events:
            if ev.event_key not in self._events:
                self._events[ev.event_key] = ev
                inserted += 1
        return inserted

    async def commit_chunk(
        self,
        events: list[NfxcfMintEvent],
        *,
        last_scanned_block: int,
        end_block: Optional[int] = None,
    ) -> tuple[int, NfxcfState]:
        """Atomically persist validated chunk events and advance `last_scanned_block`."""
        clamped_lsb = max(NFXCF_START_BLOCK - 1, int(last_scanned_block))
        if end_block is not None and int(end_block) < NFXCF_START_BLOCK:
            raise ValueError(f"Invalid nFXCF end_block {end_block} (< {NFXCF_START_BLOCK})")
        clean_events = _dedupe_and_validate_batch(events, max_block=clamped_lsb)
        inserted = 0
        for ev in clean_events:
            if ev.event_key not in self._events:
                self._events[ev.event_key] = ev
                inserted += 1
        st = await self.update_state(last_scanned_block=clamped_lsb, end_block=end_block)
        return inserted, st

    async def get_metrics(self, *, now_utc: Optional[datetime] = None) -> NfxcfMetrics:
        events = list(self._events.values())
        by_recipient_raw: dict[str, int] = {}
        total_raw = 0
        typical = 0
        for ev in events:
            r = ev.recipient.lower()
            by_recipient_raw[r] = by_recipient_raw.get(r, 0) + ev.amount_raw
            total_raw += ev.amount_raw
            if 90_000_000 <= ev.amount_raw <= 110_000_000:
                typical += 1

        unique_p = len(by_recipient_raw)
        gte_95 = sum(1 for raw_sum in by_recipient_raw.values() if raw_sum >= 95_000_000)
        cur_now = now_utc or datetime.now(timezone.utc)
        return NfxcfMetrics(
            mint_events=len(events),
            unique_participants=unique_p,
            total_minted_nfxcf=Decimal(total_raw) / Decimal("1000000"),
            typical_joins=typical,
            gte_95_recipients=gte_95,
            estimated_reward_usd=compute_estimated_reward_usd(unique_p),
            last_scanned_block=self._state.last_scanned_block,
            end_block=self._state.end_block,
            final_report_sent=self._state.final_report_sent,
            period_ended=cur_now >= EVENT_END_UTC,
        )

    async def get_daily_metrics(self, *, now_utc: Optional[datetime] = None) -> NfxcfDailyMetrics:
        cur_utc = now_utc or datetime.now(timezone.utc)
        cur_dhaka = cur_utc.astimezone(DHAKA_TZ)
        day_start_dhaka = cur_dhaka.replace(hour=0, minute=0, second=0, microsecond=0)
        day_end_dhaka = day_start_dhaka + timedelta(days=1)
        start_utc = day_start_dhaka.astimezone(timezone.utc)
        end_utc = day_end_dhaka.astimezone(timezone.utc)

        first_seen: dict[str, datetime] = {}
        today_events: list[NfxcfMintEvent] = []
        for ev in self._events.values():
            dt = _to_utc_dt(ev.block_timestamp)
            r = ev.recipient.lower()
            if r not in first_seen or dt < first_seen[r]:
                first_seen[r] = dt
            if start_utc <= dt < end_utc:
                today_events.append(ev)

        new_today = sum(1 for dt in first_seen.values() if start_utc <= dt < end_utc)
        unique_today = len({ev.recipient.lower() for ev in today_events})
        total_raw_today = sum(ev.amount_raw for ev in today_events)
        typical_today = sum(
            1 for ev in today_events if 90_000_000 <= ev.amount_raw <= 110_000_000
        )
        return NfxcfDailyMetrics(
            dhaka_date=cur_dhaka.strftime("%Y-%m-%d"),
            mint_events_today=len(today_events),
            unique_wallets_today=unique_today,
            new_participants_today=new_today,
            total_minted_today=Decimal(total_raw_today) / Decimal("1000000"),
            typical_joins_today=typical_today,
            overall=await self.get_metrics(now_utc=cur_utc),
        )

    async def list_distinct_recipients(self, limit: int = 50) -> list[str]:
        return sorted({ev.recipient.lower() for ev in self._events.values()})[: int(limit)]


# =============================================================================
# Bengali HTML Message Formatters (English Digits 0-9)
# =============================================================================


def _fmt_nfxcf(val: Decimal) -> str:
    return f"{val:,.2f}"


def _fmt_usd(val: Decimal) -> str:
    return f"${val:,.2f}"


def format_nfxcf_count_bn(metrics: NfxcfMetrics) -> str:
    """Format `/count` reply in Bengali with English digits (0-9)."""
    status_tag = "🏁 ইভেন্ট শেষ (চূড়ান্ত ডেটা)" if metrics.period_ended else "🟢 ইভেন্ট চলমান (লাইভ অন-চেইন)"
    scanned_str = (
        f"#{metrics.last_scanned_block:,}"
        if metrics.last_scanned_block >= NFXCF_START_BLOCK
        else "ব্যাকফিল চলছে…"
    )
    lines = [
        "📊 <b>nFXCF অংশগ্রহণকারী কাউন্টার (Plume FALX)</b>",
        f"📡 <b>অবস্থা:</b> {status_tag}",
        "━━━━━━━━━━━━━━━━━━",
        f"👥 <b>মোট ইউনিক অংশগ্রহণকারী (ওয়ালেট):</b> <b>{metrics.unique_participants:,}</b>",
        f"🧾 <b>মোট মিন্ট ইভেন্ট:</b> <b>{metrics.mint_events:,}</b>",
        f"🪙 <b>মোট মিন্টকৃত nFXCF:</b> <b>{_fmt_nfxcf(metrics.total_minted_nfxcf)} nFXCF</b>",
        f"🎯 <b>সাধারণ জয়েন (90–110 nFXCF):</b> <b>{metrics.typical_joins:,}</b>",
        f"✅ <b>≥ 95 nFXCF ওয়ালেট:</b> <b>{metrics.gte_95_recipients:,}</b>",
        f"💰 <b>আনুমানিক রিওয়ার্ড ($50,000 পুল):</b> <b>{_fmt_usd(metrics.estimated_reward_usd)}</b> / জন",
        "━━━━━━━━━━━━━━━━━━",
        f"🧱 <b>সর্বশেষ স্ক্যানকৃত ব্লক:</b> <code>{scanned_str}</code>",
        "🗓️ <b>ইভেন্ট সময়কাল:</b> <code>2026-12-01 00:00 UTC</code> → <code>2027-01-29 23:59 UTC</code>",
        "⚠️ <i>নোট: এটি শুধুমাত্র অন-চেইন আনুমানিক হিসাব (Binance-এর অফিসিয়াল তালিকা নয়)। বিস্তারিত জানতে /help দেখুন।</i>",
    ]
    return "\n".join(lines)


def format_nfxcf_today_bn(daily: NfxcfDailyMetrics) -> str:
    """Format `/today` reply in Bengali (Asia/Dhaka calendar day, English digits)."""
    ov = daily.overall
    lines = [
        f"📅 <b>nFXCF আজকের রিপোর্ট ({_esc(daily.dhaka_date)} · Asia/Dhaka)</b>",
        "━━━━━━━━━━━━━━━━━━",
        f"🆕 <b>আজ নতুন অংশগ্রহণকারী (প্রথমবার):</b> <b>{daily.new_participants_today:,}</b>",
        f"👛 <b>আজ মিন্ট করা ইউনিক ওয়ালেট:</b> <b>{daily.unique_wallets_today:,}</b>",
        f"🧾 <b>আজকের মিন্ট ইভেন্ট:</b> <b>{daily.mint_events_today:,}</b>",
        f"🪙 <b>আজ মিন্টকৃত nFXCF:</b> <b>{_fmt_nfxcf(daily.total_minted_today)} nFXCF</b>",
        f"🎯 <b>আজকের সাধারণ জয়েন (90–110 nFXCF):</b> <b>{daily.typical_joins_today:,}</b>",
        "━━━━━━━━━━━━━━━━━━",
        f"👥 <b>সর্বমোট ইউনিক অংশগ্রহণকারী:</b> <b>{ov.unique_participants:,}</b>",
        f"💰 <b>বর্তমান আনুমানিক রিওয়ার্ড:</b> <b>{_fmt_usd(ov.estimated_reward_usd)}</b> / জন",
        f"🧱 <b>স্ক্যান ব্লক:</b> <code>#{ov.last_scanned_block:,}</code>",
        "⚠️ <i>অন-চেইন আনুমানিক হিসাব (অফিসিয়াল Binance গণনা নয়)।</i>",
    ]
    return "\n".join(lines)


def format_nfxcf_reward_bn(metrics: NfxcfMetrics) -> str:
    """Format `/reward` reply in Bengali with English digits (0-9)."""
    per_user = metrics.estimated_reward_usd
    next_500 = ((metrics.unique_participants // NFXCF_MILESTONE_STEP) + 1) * NFXCF_MILESTONE_STEP
    next_500_reward = compute_estimated_reward_usd(next_500)
    double_users = max(1, metrics.unique_participants * 2)
    double_reward = compute_estimated_reward_usd(double_users)

    lines = [
        "💰 <b>nFXCF রিওয়ার্ড এস্টিমেটর ($50,000 BNB পুল)</b>",
        "━━━━━━━━━━━━━━━━━━",
        f"👥 <b>বর্তমান ইউনিক অংশগ্রহণকারী:</b> <b>{metrics.unique_participants:,}</b>",
        f"🎁 <b>মোট প্রাইজ পুল:</b> <b>$50,000</b> (BNB-তে সমানভাবে বণ্টিত)",
        f"💵 <b>বর্তমান আনুমানিক রিওয়ার্ড:</b> <b>{_fmt_usd(per_user)}</b> / ওয়ালেট",
        f"📐 <b>সূত্র:</b> <code>50,000 / {metrics.unique_participants:,}</code>",
        "",
        "<b>📈 সম্ভাব্য হিসাব:</b>",
        f"• অংশগ্রহণকারী <b>{next_500:,}</b> হলে: ~<b>{_fmt_usd(next_500_reward)}</b> / জন",
        f"• অংশগ্রহণকারী <b>{double_users:,}</b> হলে: ~<b>{_fmt_usd(double_reward)}</b> / জন",
        "",
        "ℹ️ <b>সাবস্ক্রিপশন তথ্য:</b>",
        "• ন্যূনতম <b>100 USDC</b> (Ethereum) সাবস্ক্রিপশন প্রয়োজন।",
        "• আনুমানিক দর ~<b>1.053 USDC / nFXCF</b> (<code>100 USDC ≈ 95 nFXCF</code>)।",
        "━━━━━━━━━━━━━━━━━━",
        "⚠️ <i>সতর্কতা: এটি অন-চেইন মিন্ট ভিত্তিক আনুমানিক হিসাব; চূড়ান্ত রিওয়ার্ড Binance-এর অফিসিয়াল যোগ্য তালিকার ওপর নির্ভর করবে।</i>",
    ]
    return "\n".join(lines)


def format_nfxcf_help_bn() -> str:
    """Format `/help` reply in Bengali with full event facts, contracts, sanity tx, and caveats."""
    return "\n".join(
        [
            "❓ <b>nFXCF কাউন্টার — সাহায্য ও গুরুত্বপূর্ণ তথ্য</b>",
            "━━━━━━━━━━━━━━━━━━",
            "<b>🏛️ ইভেন্ট পরিচিতি:</b>",
            "• <b>Binance Wallet RWA Earn Season</b> — Plume FALX Structured Credit Facility ভল্ট।",
            "• <b>সময়কাল:</b> <code>2026-12-01 00:00:00 UTC</code> থেকে <code>2027-01-29 23:59:59 UTC</code>।",
            "• <b>নিয়ম:</b> Ethereum-এ কমপক্ষে <b>100 USDC</b> সাবস্ক্রাইব করলে যোগ্য ইউজাররা <b>$50,000</b> প্রাইজ পুল (BNB-তে) সমানভাবে ভাগ পাবেন।",
            "• <b>আনুমানিক দর:</b> ~<b>1.053 USDC / nFXCF</b> (<code>100 USDC ≈ 95 nFXCF</code>)।",
            "",
            "<b>🧭 কমান্ডসমূহ:</b>",
            "• /count — মোট ইউনিক অংশগ্রহণকারী, মিন্ট ও আনুমানিক রিওয়ার্ড",
            "• /today — আজকের (Asia/Dhaka) নতুন অংশগ্রহণকারী ও মিন্ট রিপোর্ট",
            "• /reward — $50,000 পুলের আনুমানিক রিওয়ার্ড হিসাব",
            "• /help — ইভেন্ট তথ্য, কন্ট্রাক্ট ও সীমাবদ্ধতা",
            "",
            "<b>📜 Ethereum Mainnet (chainId 1) কন্ট্রাক্টসমূহ:</b>",
            f"• <b>nFXCF Token (6 dec):</b> <code>{NFXCF_TOKEN_ADDRESS}</code>",
            f"• <b>NestVault (USDC):</b> <code>{NFXCF_NEST_VAULT_ADDRESS}</code>",
            f"• <b>PredicateProxy:</b> <code>{NEST_VAULT_PREDICATE_PROXY_ADDRESS}</code>",
            f"• <b>USDC (6 dec):</b> <code>{ETH_USDC_ADDRESS}</code>",
            f"• <b>স্ক্যান শুরুর ব্লক:</b> <code>{NFXCF_START_BLOCK:,}</code> (রিঅর্গ সেফটি: <code>-12</code> ব্লক)",
            f"• <b>স্যানিটি Tx (ব্লক {NFXCF_SANITY_BLOCK:,}):</b> <code>{NFXCF_SANITY_TX_HASH[:18]}…</code> (96.825099 nFXCF)",
            "",
            "<b>⚠️ গুরুত্বপূর্ণ সীমাবদ্ধতা (Caveats):</b>",
            "1. এটি <b>শুধুমাত্র অন-চেইন আনুমানিক হিসাব</b> — Binance-এর অফিসিয়াল যোগ্য তালিকা নয়।",
            "2. সরাসরি (non-Binance-Wallet) ডিপোজিটও nFXCF মিন্ট করে এবং এই কাউন্টে যুক্ত হতে পারে।",
            "3. একাধিক ওয়ালেট ব্যবহারকারী একাধিকবার গণনা হতে পারেন; যারা এক্সিট/রিডিম করেছেন তারাও মিন্ট কাউন্টে থেকে যেতে পারেন।",
            "4. <b>বার্ন লগ বাদ দেওয়া হয় না:</b> বার্নগুলো 3টি অপারেটর/ভল্ট অ্যাড্রেস থেকে হয়েছে (1,398 ইভেন্ট, 125,913.99 nFXCF), তাই বার্ন বিয়োগ করলে ইউজার সংখ্যা ভুল হয়।",
            "5. বটটি সম্পূর্ণ <b>Read-Only JSON-RPC</b> ব্যবহার করে — কখনোই কোনো প্রাইভেট কী বা সিড ফ্রেজ চায় না।",
        ]
    )


def format_nfxcf_daily_summary_bn(daily: NfxcfDailyMetrics) -> str:
    """Format scheduled 21:00 Asia/Dhaka daily summary in Bengali."""
    ov = daily.overall
    return "\n".join(
        [
            f"🕘 <b>nFXCF দৈনিক সামারি — {_esc(daily.dhaka_date)} (21:00 Asia/Dhaka)</b>",
            "━━━━━━━━━━━━━━━━━━",
            f"👥 <b>মোট ইউনিক অংশগ্রহণকারী:</b> <b>{ov.unique_participants:,}</b>",
            f"🆕 <b>আজ নতুন অংশগ্রহণকারী:</b> <b>+{daily.new_participants_today:,}</b>",
            f"🧾 <b>আজকের মিন্ট ইভেন্ট:</b> <b>{daily.mint_events_today:,}</b> (মোট: {ov.mint_events:,})",
            f"🪙 <b>আজ মিন্টকৃত nFXCF:</b> <b>{_fmt_nfxcf(daily.total_minted_today)}</b> (মোট: {_fmt_nfxcf(ov.total_minted_nfxcf)})",
            f"🎯 <b>সাধারণ জয়েন (90–110 nFXCF):</b> <b>{ov.typical_joins:,}</b>",
            f"💰 <b>আনুমানিক রিওয়ার্ড ($50,000 পুল):</b> <b>{_fmt_usd(ov.estimated_reward_usd)}</b> / জন",
            "━━━━━━━━━━━━━━━━━━",
            f"🧱 <b>ব্লক:</b> <code>#{ov.last_scanned_block:,}</code> · <i>অন-চেইন আনুমানিক হিসাব</i>",
        ]
    )


def format_nfxcf_milestone_alert_bn(metrics: NfxcfMetrics, milestone: int) -> str:
    """Format +500 unique_participants milestone alert in Bengali."""
    return "\n".join(
        [
            f"🎉 <b>nFXCF নতুন মাইলস্টোন: {milestone:,}+ অংশগ্রহণকারী!</b>",
            "━━━━━━━━━━━━━━━━━━",
            f"👥 <b>বর্তমান ইউনিক অংশগ্রহণকারী:</b> <b>{metrics.unique_participants:,}</b>",
            f"🧾 <b>মোট মিন্ট ইভেন্ট:</b> <b>{metrics.mint_events:,}</b>",
            f"🪙 <b>মোট মিন্টকৃত nFXCF:</b> <b>{_fmt_nfxcf(metrics.total_minted_nfxcf)} nFXCF</b>",
            f"🎯 <b>সাধারণ জয়েন (90–110 nFXCF):</b> <b>{metrics.typical_joins:,}</b>",
            f"💰 <b>নতুন আনুমানিক রিওয়ার্ড:</b> <b>{_fmt_usd(metrics.estimated_reward_usd)}</b> / জন",
            "━━━━━━━━━━━━━━━━━━",
            f"🧱 <b>ব্লক:</b> <code>#{metrics.last_scanned_block:,}</code> · <i>অন-চেইন আনুমানিক হিসাব</i>",
        ]
    )


def format_nfxcf_final_report_bn(metrics: NfxcfMetrics) -> str:
    """Format final report after 2027-01-29 23:59:59 UTC in Bengali."""
    end_blk_str = f"#{metrics.end_block:,}" if metrics.end_block else f"#{metrics.last_scanned_block:,}"
    return "\n".join(
        [
            "🏁 <b>nFXCF চূড়ান্ত রিপোর্ট (ইভেন্ট সম্পন্ন!)</b>",
            "🗓️ <b>ইভেন্ট শেষ:</b> <code>2027-01-29 23:59:59 UTC</code>",
            "━━━━━━━━━━━━━━━━━━",
            f"👥 <b>চূড়ান্ত ইউনিক অংশগ্রহণকারী:</b> <b>{metrics.unique_participants:,}</b>",
            f"🧾 <b>মোট মিন্ট ইভেন্ট:</b> <b>{metrics.mint_events:,}</b>",
            f"🪙 <b>মোট মিন্টকৃত nFXCF:</b> <b>{_fmt_nfxcf(metrics.total_minted_nfxcf)} nFXCF</b>",
            f"🎯 <b>সাধারণ জয়েন (90–110 nFXCF):</b> <b>{metrics.typical_joins:,}</b>",
            f"✅ <b>≥ 95 nFXCF ওয়ালেট:</b> <b>{metrics.gte_95_recipients:,}</b>",
            f"💰 <b>চূড়ান্ত আনুমানিক রিওয়ার্ড ($50,000 পুল):</b> <b>{_fmt_usd(metrics.estimated_reward_usd)}</b> / জন",
            "━━━━━━━━━━━━━━━━━━",
            f"🧱 <b>চূড়ান্ত ব্লক সীমা:</b> <code>{NFXCF_START_BLOCK:,}</code> → <code>{end_blk_str}</code>",
            "⏹️ নতুন ব্লক স্ক্যানিং স্বয়ংক্রিয়ভাবে বন্ধ করা হয়েছে।",
            "⚠️ <i>এটি অন-চেইন চূড়ান্ত আনুমানিক হিসাব (Binance-এর অফিসিয়াল তালিকা নয়)।</i>",
        ]
    )


# =============================================================================
# Standalone Read-Only nFXCF Monitor & Scheduler
# =============================================================================


class NfxcfParticipantMonitor:
    """Isolated nFXCF mint scanner, incremental backfiller, and scheduled notifier."""

    def __init__(
        self,
        *,
        store: Any,
        rpc_urls: Optional[list[str]] = None,
        scheduled_send_callback: Optional[ScheduledSendCallback] = None,
        poll_interval_seconds: float = 600.0,
        chunk_size: int = NFXCF_MAX_CHUNK_BLOCKS,
        rpc_timeout_seconds: float = 12.0,
        rpc_cooldown_seconds: float = 35.0,
        max_chunks_per_cycle: int = 120,
    ) -> None:
        self._store = store
        self._rpc_urls = build_nfxcf_rpc_urls(rpc_urls)
        self._rpc_pool = RPCFailoverPool(
            chain_key="ethereum_nfxcf",
            rpc_urls=self._rpc_urls,
            timeout_seconds=rpc_timeout_seconds,
            cooldown_seconds=rpc_cooldown_seconds,
        )
        self._scheduled_send_callback = scheduled_send_callback
        self._poll_interval = max(30.0, float(poll_interval_seconds))
        self._chunk_size = max(100, min(int(chunk_size), NFXCF_MAX_CHUNK_BLOCKS))
        self._max_chunks_per_cycle = max(1, int(max_chunks_per_cycle))

        self._block_ts_cache: TTLCache[int, int] = TTLCache(max_size=2000, ttl_seconds=7200.0)
        self._balance_cache: TTLCache[str, Decimal] = TTLCache(max_size=2000, ttl_seconds=900.0)
        self._chain_verified_until: float = 0.0
        self._scan_lock = asyncio.Lock()

    def set_scheduled_send_callback(self, cb: ScheduledSendCallback) -> None:
        self._scheduled_send_callback = cb

    async def start(self) -> None:
        await self._rpc_pool.start()
        try:
            await self._store.ensure_schema()
        except Exception as exc:
            logger.warning(
                "nFXCF schema init deferred (will retry on first poll)",
                extra={"ctx": {"error": str(exc)[:140]}},
            )

    async def close(self) -> None:
        await self._rpc_pool.close()

    def get_rpc_health(self) -> list[dict[str, Any]]:
        return self._rpc_pool.get_health_summary()

    # -------------------------------------------------------------------------
    # Read-Only Ethereum JSON-RPC Helpers (With Chain & Payload Consistency Checks)
    # -------------------------------------------------------------------------
    async def _verify_mainnet_chain_id(self) -> None:
        """Verify the responding RPC endpoint is Ethereum Mainnet (chainId = 1)."""
        now = time.monotonic()
        if now < self._chain_verified_until:
            return
        res = await self._rpc_pool.rpc_call("eth_chainId", [])
        if res is not None:
            try:
                chain_id = parse_hex_int(res)
            except (TypeError, ValueError) as exc:
                raise RPCError(f"Invalid eth_chainId response: {res!r}") from exc
            if chain_id != NFXCF_CHAIN_ID:
                raise RPCError(
                    f"Wrong chainId for nFXCF monitor: expected {NFXCF_CHAIN_ID} (Ethereum Mainnet), got {chain_id}"
                )
        self._chain_verified_until = now + 3600.0

    async def get_latest_block(self) -> int:
        res = await self._rpc_pool.rpc_call("eth_blockNumber", [])
        if res is None:
            raise RPCError("eth_blockNumber returned null/empty response")
        try:
            blk = parse_hex_int(res)
        except (TypeError, ValueError) as exc:
            raise RPCError(f"Malformed eth_blockNumber response: {res!r}") from exc
        if blk <= 0:
            raise RPCError(f"Invalid non-positive eth_blockNumber: {blk}")
        return blk

    async def get_block_timestamp(self, block_number: int) -> int:
        blk_num = max(0, int(block_number))
        cached = self._block_ts_cache.get(blk_num)
        if cached is not None:
            return cached
        blk = await self._rpc_pool.rpc_call("eth_getBlockByNumber", [hex(blk_num), False])
        if isinstance(blk, dict) and blk.get("timestamp") is not None:
            try:
                ts = parse_hex_int(blk["timestamp"])
            except (TypeError, ValueError) as exc:
                raise RPCError(f"Block {blk_num} returned malformed timestamp") from exc
            if ts <= 0:
                raise RPCError(f"Block {blk_num} returned non-positive timestamp {ts}")
            return self._block_ts_cache.set(blk_num, ts)
        raise RPCError(f"Block {blk_num} missing timestamp")

    async def find_last_block_at_or_before(
        self, target_timestamp: int, *, low_block: int = NFXCF_START_BLOCK, high_block: int
    ) -> int:
        """Binary-search exact Ethereum block whose timestamp <= `target_timestamp`."""
        lo = max(NFXCF_START_BLOCK, int(low_block))
        hi = max(lo, int(high_block))
        best = lo

        hi_ts = await self.get_block_timestamp(hi)
        if hi_ts <= target_timestamp:
            return hi
        lo_ts = await self.get_block_timestamp(lo)
        if lo_ts > target_timestamp:
            return lo

        while lo <= hi:
            mid = (lo + hi) // 2
            mid_ts = await self.get_block_timestamp(mid)
            if mid_ts <= target_timestamp:
                best = mid
                lo = mid + 1
            else:
                hi = mid - 1
        return best

    async def _fetch_mint_logs_recursive(
        self,
        start_blk: int,
        end_blk: int,
        *,
        _depth: int = 0,
        max_split_depth: int = 8,
    ) -> list[dict[str, Any]]:
        """Fetch nFXCF mint Transfer logs with strict range checks & adaptive midpoint splitting."""
        if start_blk < NFXCF_START_BLOCK or end_blk < start_blk:
            raise ValueError(
                f"Invalid nFXCF eth_getLogs block range [{start_blk}, {end_blk}] (min={NFXCF_START_BLOCK})"
            )
        if (end_blk - start_blk + 1) > NFXCF_MAX_CHUNK_BLOCKS:
            raise ValueError(
                f"nFXCF eth_getLogs chunk exceeds max {NFXCF_MAX_CHUNK_BLOCKS} blocks: {end_blk - start_blk + 1}"
            )
        log_filter = {
            "fromBlock": hex(start_blk),
            "toBlock": hex(end_blk),
            "address": NFXCF_TOKEN_ADDRESS,
            "topics": [TOPIC_TRANSFER, TOPIC_ZERO_ADDRESS],
        }
        try:
            logs = await self._rpc_pool.rpc_call("eth_getLogs", [log_filter])
            if not isinstance(logs, list):
                raise RPCError(
                    f"Malformed eth_getLogs response type ({type(logs).__name__}) for [{start_blk}, {end_blk}]"
                )
            return logs
        except (RPCError, asyncio.TimeoutError) as exc:
            msg = "timeout" if isinstance(exc, asyncio.TimeoutError) else str(exc).lower()
            span = end_blk - start_blk
            should_split = _depth < max_split_depth and span >= 20 and any(
                k in msg
                for k in (
                    "range",
                    "limit",
                    "too many",
                    "exceed",
                    "maximum",
                    "max block",
                    "more than",
                    "response size",
                    "payload",
                    "too large",
                    "413",
                    "429",
                    "rate limit",
                    "500",
                    "502",
                    "503",
                    "504",
                    "timeout",
                    "timed out",
                    "deadline",
                    "log response",
                )
            )
            if should_split:
                mid = start_blk + (span // 2)
                logger.info(
                    "Splitting nFXCF eth_getLogs chunk due to RPC limit/timeout",
                    extra={"ctx": {"from": start_blk, "to": end_blk, "mid": mid, "depth": _depth + 1}},
                )
                left = await self._fetch_mint_logs_recursive(
                    start_blk, mid, _depth=_depth + 1, max_split_depth=max_split_depth
                )
                right = await self._fetch_mint_logs_recursive(
                    mid + 1, end_blk, _depth=_depth + 1, max_split_depth=max_split_depth
                )
                return left + right
            raise

    # -------------------------------------------------------------------------
    # Optional Gentle `balanceOf` (0x70a08231) Holding Check (>= 90 nFXCF)
    # -------------------------------------------------------------------------
    async def get_nfxcf_balance(self, wallet_address: str) -> Decimal:
        """Read-only `balanceOf(address)` (0x70a08231) with 15-minute TTL cache."""
        norm = wallet_address.strip().lower()
        cached = self._balance_cache.get(norm)
        if cached is not None:
            return cached
        padded = norm.removeprefix("0x").rjust(64, "0")
        calldata = SELECTOR_BALANCE_OF + padded
        res_hex = await self._rpc_pool.rpc_call(
            "eth_call", [{"to": NFXCF_TOKEN_ADDRESS, "data": calldata}, "latest"]
        )
        raw = parse_hex_int(res_hex or "0x0")
        bal = Decimal(raw) / Decimal("1000000")
        return self._balance_cache.set(norm, bal)

    async def count_active_holders_gte_90(
        self,
        wallet_addresses: list[str],
        *,
        batch_size: int = 5,
        batch_delay_seconds: float = 0.25,
    ) -> tuple[int, int]:
        """Optional gentle `balanceOf` batch check returning `(holding_gte_90, checked_count)`."""
        holding = 0
        checked = 0
        step = max(1, min(int(batch_size), 10))
        for idx in range(0, len(wallet_addresses), step):
            batch = wallet_addresses[idx : idx + step]
            results = await asyncio.gather(
                *[self.get_nfxcf_balance(addr) for addr in batch],
                return_exceptions=True,
            )
            for res in results:
                if isinstance(res, Decimal):
                    checked += 1
                    if res >= NFXCF_HOLDING_MIN_SHARES:
                        holding += 1
            if idx + step < len(wallet_addresses) and batch_delay_seconds > 0:
                await asyncio.sleep(batch_delay_seconds)
        return holding, checked

    # -------------------------------------------------------------------------
    # Incremental Chunk Scanner & Scheduled Notifications
    # -------------------------------------------------------------------------
    async def _estimate_chunk_timestamps(
        self, start_blk: int, end_blk: int
    ) -> tuple[int, int]:
        """Fetch boundary timestamps for `(start_blk, end_blk)` (2 cached calls per chunk)."""
        try:
            start_ts = await self.get_block_timestamp(start_blk)
        except Exception:
            start_ts = EVENT_START_TS + max(0, start_blk - NFXCF_START_BLOCK) * 12
        if end_blk <= start_blk:
            return start_ts, start_ts
        try:
            end_ts = await self.get_block_timestamp(end_blk)
        except Exception:
            end_ts = start_ts + (end_blk - start_blk) * 12
        return start_ts, max(start_ts, end_ts)

    async def sync_once(self, *, now_utc: Optional[datetime] = None) -> dict[str, Any]:
        """Scan new nFXCF mint chunks incrementally and evaluate scheduled updates."""
        async with self._scan_lock:
            cur_utc = now_utc or datetime.now(timezone.utc)
            state = await self._store.get_state()

            # Once the event period has ended AND final report was sent, stop all new block scanning
            if state.final_report_sent:
                return {
                    "status": "completed",
                    "chunks_scanned": 0,
                    "new_mints": 0,
                    "last_scanned_block": state.last_scanned_block,
                    "end_block": state.end_block,
                }

            was_initial_backfill = state.last_scanned_block < NFXCF_START_BLOCK
            await self._verify_mainnet_chain_id()
            latest_block = await self.get_latest_block()
            if state.last_scanned_block >= NFXCF_START_BLOCK and latest_block < (
                state.last_scanned_block - 1000
            ):
                raise RPCError(
                    f"Lagging/inconsistent Ethereum head {latest_block} behind stored cursor {state.last_scanned_block}"
                )
            safe_head = max(0, latest_block - NFXCF_REORG_CONFIRMATIONS)

            # Determine exact upper bound: `current_block - 12`, capped at last block <= EVENT_END_UTC
            end_block = state.end_block
            if cur_utc >= EVENT_END_UTC:
                if end_block is None and safe_head >= NFXCF_START_BLOCK:
                    # Only lock end_block once safe_head has genuinely passed EVENT_END_TS on-chain!
                    safe_head_ts = await self.get_block_timestamp(safe_head)
                    if safe_head_ts > EVENT_END_TS:
                        end_block = await self.find_last_block_at_or_before(
                            EVENT_END_TS,
                            low_block=max(NFXCF_START_BLOCK, state.last_scanned_block),
                            high_block=safe_head,
                        )
                        state = await self._store.update_state(end_block=end_block)
                target_head = min(safe_head, end_block) if end_block is not None else safe_head
            else:
                target_head = safe_head

            chunks_scanned = 0
            new_mints = 0
            rejected_logs = 0
            scan_cursor = max(NFXCF_START_BLOCK, state.last_scanned_block + 1)

            while scan_cursor <= target_head and chunks_scanned < self._max_chunks_per_cycle:
                chunk_end = min(scan_cursor + self._chunk_size - 1, target_head)
                raw_logs = await self._fetch_mint_logs_recursive(scan_cursor, chunk_end)

                decoded_events: list[NfxcfMintEvent] = []
                if raw_logs:
                    start_ts, end_ts = await self._estimate_chunk_timestamps(scan_cursor, chunk_end)
                    straddles_end = end_ts >= EVENT_END_TS
                    span_blks = max(1, chunk_end - scan_cursor)
                    span_secs = max(0, end_ts - start_ts)
                    for log in raw_logs:
                        if not isinstance(log, dict):
                            rejected_logs += 1
                            continue
                        try:
                            blk = parse_hex_int(log.get("blockNumber"))
                        except (TypeError, ValueError):
                            rejected_logs += 1
                            continue
                        if blk < scan_cursor or blk > chunk_end:
                            rejected_logs += 1
                            continue
                        if straddles_end:
                            try:
                                est_ts = await self.get_block_timestamp(blk)
                            except Exception:
                                ratio = max(0.0, min(1.0, (blk - scan_cursor) / span_blks))
                                est_ts = int(start_ts + ratio * span_secs)
                        else:
                            ratio = max(0.0, min(1.0, (blk - scan_cursor) / span_blks))
                            est_ts = int(start_ts + ratio * span_secs)
                        # Strictly ignore any log after EVENT_END_TS
                        if est_ts > EVENT_END_TS:
                            continue
                        ts_iso = datetime.fromtimestamp(est_ts, tz=timezone.utc).isoformat()
                        ev = decode_nfxcf_mint_log(
                            log,
                            ts_iso,
                            min_block=scan_cursor,
                            max_block=chunk_end,
                        )
                        if ev is not None:
                            decoded_events.append(ev)
                        else:
                            rejected_logs += 1

                # Atomically persist chunk mints + advance last_scanned_block in one transaction!
                inserted_chunk, state = await self._store.commit_chunk(
                    decoded_events,
                    last_scanned_block=chunk_end,
                )
                new_mints += inserted_chunk
                chunks_scanned += 1
                scan_cursor = chunk_end + 1

            if rejected_logs > 0:
                logger.warning(
                    "Ignored malformed or out-of-range nFXCF logs during scan",
                    extra={"ctx": {"rejected_logs": rejected_logs}},
                )

            caught_up = state.last_scanned_block >= target_head
            await self._evaluate_scheduled_notifications(
                cur_utc=cur_utc,
                state=state,
                was_initial_backfill=was_initial_backfill,
                caught_up=caught_up,
            )

            return {
                "status": "caught_up" if caught_up else "backfilling",
                "chunks_scanned": chunks_scanned,
                "new_mints": new_mints,
                "rejected_logs": rejected_logs,
                "last_scanned_block": state.last_scanned_block,
                "target_head": target_head,
                "end_block": state.end_block,
            }

    async def _evaluate_scheduled_notifications(
        self,
        *,
        cur_utc: datetime,
        state: NfxcfState,
        was_initial_backfill: bool,
        caught_up: bool,
    ) -> None:
        """Fire authorized-chat scheduled updates: +500 milestones, 21:00 Asia/Dhaka daily, & final report."""
        if not caught_up:
            # Wait until backfill finishes before sending milestone/daily/final summaries
            return

        metrics = await self._store.get_metrics(now_utc=cur_utc)
        current_milestone = (metrics.unique_participants // NFXCF_MILESTONE_STEP) * NFXCF_MILESTONE_STEP

        # 1. Final report once period ends (2027-01-29 23:59:59 UTC) and scan reached end_block
        if (
            cur_utc >= EVENT_END_UTC
            and state.end_block is not None
            and state.last_scanned_block >= state.end_block
            and not state.final_report_sent
        ):
            msg = format_nfxcf_final_report_bn(metrics)
            sent = await self._deliver_scheduled(msg)
            if sent or self._scheduled_send_callback is None:
                await self._store.update_state(
                    final_report_sent=True,
                    last_milestone_alerted=current_milestone,
                )
            return

        # 2. +500 unique_participants milestone alert (seed baseline on initial backfill without burst-spam)
        if was_initial_backfill and state.last_milestone_alerted == 0:
            if current_milestone > 0:
                state = await self._store.update_state(last_milestone_alerted=current_milestone)
        elif current_milestone >= NFXCF_MILESTONE_STEP and current_milestone > state.last_milestone_alerted:
            msg = format_nfxcf_milestone_alert_bn(metrics, current_milestone)
            sent = await self._deliver_scheduled(msg)
            if sent:
                state = await self._store.update_state(last_milestone_alerted=current_milestone)

        # 3. Daily summary at 21:00 Asia/Dhaka (once per Dhaka calendar date)
        cur_dhaka = cur_utc.astimezone(DHAKA_TZ)
        today_str = cur_dhaka.strftime("%Y-%m-%d")
        if (
            cur_dhaka.hour >= NFXCF_DAILY_SUMMARY_HOUR_DHAKA
            and state.last_daily_summary_date != today_str
        ):
            daily = await self._store.get_daily_metrics(now_utc=cur_utc)
            msg = format_nfxcf_daily_summary_bn(daily)
            sent = await self._deliver_scheduled(msg)
            if sent:
                await self._store.update_state(last_daily_summary_date=today_str)

    async def _deliver_scheduled(self, html_body: str) -> bool:
        if self._scheduled_send_callback is None:
            return False
        try:
            return bool(await self._scheduled_send_callback(html_body))
        except Exception as exc:
            logger.warning(
                "nFXCF scheduled Telegram delivery failed; will retry next cycle",
                extra={"ctx": {"error": str(exc)[:160]}},
            )
            return False

    # -------------------------------------------------------------------------
    # Instant Read Methods for Telegram Commands (Never Rescan!)
    # -------------------------------------------------------------------------
    async def get_metrics(self, *, now_utc: Optional[datetime] = None) -> NfxcfMetrics:
        return await self._store.get_metrics(now_utc=now_utc)

    async def get_daily_metrics(self, *, now_utc: Optional[datetime] = None) -> NfxcfDailyMetrics:
        return await self._store.get_daily_metrics(now_utc=now_utc)

    # -------------------------------------------------------------------------
    # Supervised Watchdog Worker Loop (Isolated From All Other Subsystems)
    # -------------------------------------------------------------------------
    async def run(self, heartbeat: HeartbeatCallback) -> None:
        """Periodic 10-minute polling worker supervised by WatchdogSupervisor."""
        heartbeat("running", None)
        backoff = 5.0
        while True:
            try:
                res = await self.sync_once()
                heartbeat("running", None)
                backoff = 5.0
                if res.get("status") == "completed":
                    # Event ended & final report sent: idle cleanly with heartbeat (no more RPC calls!)
                    await asyncio.sleep(300.0)
                    continue
                if res.get("status") == "backfilling":
                    # Continue backfill promptly with gentle pacing until caught up
                    await asyncio.sleep(1.5)
                    continue
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                err_msg = str(exc)[:180]
                heartbeat("degraded", err_msg)
                logger.warning(
                    "nFXCF sync cycle failed; retrying with backoff",
                    extra={"ctx": {"backoff_sec": backoff, "error": err_msg}},
                )
                await asyncio.sleep(backoff + random.uniform(0.0, 2.0))
                backoff = min(backoff * 2.0, 300.0)
                continue

            # Sleep in heartbeat-friendly slices over the 10-minute poll interval
            remaining = self._poll_interval
            while remaining > 0:
                step = min(30.0, remaining)
                await asyncio.sleep(step)
                heartbeat("running", None)
                remaining -= step

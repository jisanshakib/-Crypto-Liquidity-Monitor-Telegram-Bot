"""Async PostgreSQL persistence layer using asyncpg (Supabase & standard Postgres compatible)."""

from __future__ import annotations

import asyncio
import json
import logging
import random
import ssl
from collections import OrderedDict
from datetime import datetime, timedelta, timezone
from typing import Any, Awaitable, Callable, Optional, TypeVar
from urllib.parse import parse_qsl, urlencode, urlparse, urlunparse

from bot.models import (
    BotAdmin,
    BotConfig,
    BotUser,
    ProcessedEvent,
    WalletEvent,
    WatchedToken,
    WatchedWallet,
    WorkerHeartbeat,
    utc_now,
)

try:
    import asyncpg
except ImportError:  # pragma: no cover - allows importing in minimal test environments
    asyncpg = None  # type: ignore[assignment]

logger = logging.getLogger("bot.database")

T = TypeVar("T")

# Strict column whitelist for dynamic updates on `watched_tokens`
_ALLOWED_WATCHED_TOKEN_UPDATE_FIELDS = frozenset(
    {
        "symbol",
        "name",
        "decimals",
        "pair_address",
        "dex_name",
        "min_usd_threshold",
        "is_active",
        "last_checked_block",
    }
)

# Strict column whitelist for dynamic updates on `watched_wallets`
_ALLOWED_WATCHED_WALLET_UPDATE_FIELDS = frozenset(
    {
        "label",
        "target_tokens",
        "min_usd_threshold",
        "priority_outgoing_enabled",
        "priority_outgoing_threshold",
        "is_active",
        "last_checked_block",
    }
)


class DatabaseError(RuntimeError):
    """Raised when a PostgreSQL operation fails after retries."""


def normalize_postgres_dsn(raw_url: str) -> str:
    """Normalize a Postgres connection string (converts legacy `postgres://` scheme)."""
    cleaned = raw_url.strip()
    if cleaned.startswith("postgres://"):
        cleaned = "postgresql://" + cleaned[len("postgres://") :]
    return cleaned


def prepare_asyncpg_connection_params(database_url: str) -> tuple[str, Any]:
    """Extract `sslmode` from a Postgres DSN and return `(clean_dsn, ssl_arg)` for asyncpg.

    - Handles Supabase pooler (`*.pooler.supabase.com:6543`) & direct hosts (`*.supabase.co:5432`)
      by defaulting remote connections to `ssl="require"` unless `sslmode` overrides it.
    - Strips `pgbouncer=true` and `sslmode=...` query parameters so asyncpg connects cleanly.
    """
    dsn = normalize_postgres_dsn(database_url)
    parsed = urlparse(dsn)
    hostname = (parsed.hostname or "").lower()
    is_local = hostname in ("localhost", "127.0.0.1", "::1", "")

    query_items = parse_qsl(parsed.query, keep_blank_values=True)
    sslmode: Optional[str] = None
    filtered_query: list[tuple[str, str]] = []
    for k, v in query_items:
        lk = k.lower()
        if lk == "sslmode":
            sslmode = v.lower()
        elif lk == "pgbouncer":
            # Supavisor/Prisma connection strings often append `?pgbouncer=true`;
            # asyncpg does not accept this as a startup parameter.
            continue
        else:
            filtered_query.append((k, v))

    clean_dsn = urlunparse(parsed._replace(query=urlencode(filtered_query)))

    if sslmode == "disable":
        ssl_arg: Any = False
    elif sslmode in ("verify-ca", "verify-full"):
        ctx = ssl.create_default_context()
        if sslmode == "verify-ca":
            ctx.check_hostname = False
        ssl_arg = ctx
    elif sslmode in ("require", "prefer", "allow"):
        ssl_arg = "require"
    else:
        # Default: encrypt remote connections (Supabase/Railway), plaintext on localhost
        ssl_arg = False if is_local else "require"

    return clean_dsn, ssl_arg


def _to_iso_str(value: Any) -> Optional[str]:
    if value is None:
        return None
    if isinstance(value, datetime):
        if value.tzinfo is None:
            value = value.replace(tzinfo=timezone.utc)
        return value.isoformat()
    return str(value)


def _record_to_watched_token(row: Any) -> WatchedToken:
    data = dict(row)
    data["created_at"] = _to_iso_str(data.get("created_at"))
    data["updated_at"] = _to_iso_str(data.get("updated_at"))
    return WatchedToken.from_dict(data)


def _record_to_bot_config(row: Any) -> BotConfig:
    data = dict(row)
    data["updated_at"] = _to_iso_str(data.get("updated_at"))
    return BotConfig.from_dict(data)


def _record_to_heartbeat(row: Any) -> WorkerHeartbeat:
    data = dict(row)
    return WorkerHeartbeat(
        worker_name=str(data["worker_name"]),
        status=str(data.get("status", "unknown")),
        last_heartbeat=_to_iso_str(data.get("last_heartbeat")) or "",
        restart_count=int(data.get("restart_count", 0)),
        last_error=data.get("last_error"),
    )


def _record_to_bot_admin(row: Any) -> BotAdmin:
    data = dict(row)
    data["created_at"] = _to_iso_str(data.get("created_at"))
    return BotAdmin.from_dict(data)


def _record_to_bot_user(row: Any) -> BotUser:
    data = dict(row)
    data["created_at"] = _to_iso_str(data.get("created_at"))
    data["updated_at"] = _to_iso_str(data.get("updated_at"))
    return BotUser.from_dict(data)


def _record_to_watched_wallet(row: Any) -> WatchedWallet:
    data = dict(row)
    data["created_at"] = _to_iso_str(data.get("created_at"))
    data["updated_at"] = _to_iso_str(data.get("updated_at"))
    return WatchedWallet.from_dict(data)


def _record_to_wallet_event(row: Any) -> WalletEvent:
    data = dict(row)
    data["block_timestamp"] = _to_iso_str(data.get("block_timestamp")) or utc_now().isoformat()
    data["created_at"] = _to_iso_str(data.get("created_at"))
    return WalletEvent.from_dict(data)


def _parse_iso_datetime(value: str) -> datetime:
    if not value:
        return utc_now()
    try:
        dt = datetime.fromisoformat(value.replace("Z", "+00:00"))
        return dt if dt.tzinfo is not None else dt.replace(tzinfo=timezone.utc)
    except ValueError:
        return utc_now()


def _is_transient_pg_error(exc: Exception) -> bool:
    """Identify transient connection/pooler errors safe to retry with backoff."""
    if isinstance(exc, (OSError, TimeoutError, asyncio.TimeoutError, ConnectionError)):
        return True
    if asyncpg is not None:
        transient_types = tuple(
            cls
            for cls in (
                getattr(asyncpg, "ConnectionDoesNotExistError", None),
                getattr(asyncpg, "ConnectionFailureError", None),
                getattr(asyncpg, "CannotConnectNowError", None),
                getattr(asyncpg, "TooManyConnectionsError", None),
                getattr(asyncpg, "InterfaceError", None),
                getattr(asyncpg, "QueryCanceledError", None),
            )
            if cls is not None
        )
        if transient_types and isinstance(exc, transient_types):
            return True
    return False


class LRUDedupCache:
    """Bounded in-memory LRU cache to short-circuit duplicate (tx_hash, log_index) checks."""

    def __init__(self, max_size: int = 10_000) -> None:
        self._max_size = max_size
        self._store: OrderedDict[tuple[str, int], bool] = OrderedDict()

    def contains(self, tx_hash: str, log_index: int) -> bool:
        key = (tx_hash.lower(), int(log_index))
        if key in self._store:
            self._store.move_to_end(key)
            return True
        return False

    def add(self, tx_hash: str, log_index: int) -> None:
        key = (tx_hash.lower(), int(log_index))
        self._store[key] = True
        self._store.move_to_end(key)
        while len(self._store) > self._max_size:
            self._store.popitem(last=False)

    def remove(self, tx_hash: str, log_index: int) -> None:
        key = (tx_hash.lower(), int(log_index))
        self._store.pop(key, None)


class PostgresDatabase:
    """Async PostgreSQL repository powered by an asyncpg pool.

    Designed for both Supabase Supavisor/PgBouncer transaction poolers (port 6543,
    `statement_cache_size=0`) and direct PostgreSQL connections.
    """

    def __init__(
        self,
        database_url: str,
        *,
        min_size: int = 1,
        max_size: int = 10,
        command_timeout: float = 15.0,
        connect_timeout: float = 15.0,
        max_retries: int = 3,
    ) -> None:
        self._raw_url = database_url
        self._dsn, self._ssl = prepare_asyncpg_connection_params(database_url)
        self._min_size = max(1, int(min_size))
        self._max_size = max(self._min_size, int(max_size))
        self._command_timeout = float(command_timeout)
        self._connect_timeout = float(connect_timeout)
        self._max_retries = max(1, int(max_retries))

        self._pool: Optional[Any] = None
        self._pool_lock = asyncio.Lock()
        self._dedup_cache = LRUDedupCache(max_size=10_000)
        self._dedup_lock = asyncio.Lock()

    async def connect(self) -> None:
        """Create the asyncpg connection pool with pooler-safe settings."""
        if asyncpg is None:
            raise RuntimeError("asyncpg is required for PostgreSQL connectivity")
        async with self._pool_lock:
            if self._pool is not None and not getattr(self._pool, "_closed", False):
                return
            self._pool = await asyncpg.create_pool(
                dsn=self._dsn,
                ssl=self._ssl,
                min_size=self._min_size,
                max_size=self._max_size,
                timeout=self._connect_timeout,
                command_timeout=self._command_timeout,
                max_inactive_connection_lifetime=300.0,
                # Required for Supabase Transaction Pooler (PgBouncer / Supavisor port 6543)
                statement_cache_size=0,
            )
            logger.info(
                "PostgreSQL asyncpg pool initialized",
                extra={
                    "ctx": {
                        "min_size": self._min_size,
                        "max_size": self._max_size,
                        "ssl": bool(self._ssl),
                        "statement_cache_size": 0,
                    }
                },
            )

    async def close(self) -> None:
        """Gracefully close all connections in the asyncpg pool."""
        async with self._pool_lock:
            if self._pool is not None:
                try:
                    await self._pool.close()
                finally:
                    self._pool = None
                logger.info("PostgreSQL asyncpg pool closed")

    async def _reset_pool_silently(self) -> None:
        async with self._pool_lock:
            if self._pool is not None:
                try:
                    self._pool.terminate()
                except Exception:
                    pass
                self._pool = None

    async def _run_with_retry(self, op_name: str, fn: Callable[[Any], Awaitable[T]]) -> T:
        """Acquire a connection from the pool and execute `fn(conn)` with retry/backoff."""
        last_exc: Optional[Exception] = None

        for attempt in range(1, self._max_retries + 1):
            try:
                if self._pool is None or getattr(self._pool, "_closed", False):
                    await self.connect()
                assert self._pool is not None

                async with self._pool.acquire() as conn:
                    return await fn(conn)
            except Exception as exc:
                last_exc = exc
                if attempt < self._max_retries and _is_transient_pg_error(exc):
                    backoff = min(0.5 * (2 ** (attempt - 1)), 5.0) + random.uniform(0.0, 0.25)
                    logger.warning(
                        "Transient PostgreSQL error; retrying",
                        extra={
                            "ctx": {
                                "op": op_name,
                                "attempt": attempt,
                                "backoff_sec": backoff,
                                "error": str(exc),
                            }
                        },
                    )
                    if "pool is closed" in str(exc).lower():
                        await self._reset_pool_silently()
                    await asyncio.sleep(backoff)
                    continue
                raise DatabaseError(f"PostgreSQL {op_name} failed: {exc}") from exc

        raise DatabaseError(f"PostgreSQL {op_name} failed after retries: {last_exc}")

    # -------------------------------------------------------------------------
    # Health / Connectivity Check
    # -------------------------------------------------------------------------
    async def ping(self) -> bool:
        try:
            val = await self._run_with_retry("ping", lambda c: c.fetchval("SELECT 1"))
            return val == 1
        except Exception as exc:
            logger.error("PostgreSQL ping failed", extra={"ctx": {"error": str(exc)}})
            return False

    # -------------------------------------------------------------------------
    # bot_config
    # -------------------------------------------------------------------------
    async def ensure_bot_config(
        self,
        admin_id: int,
        default_alert_chat_id: int,
        default_min_usd: float,
        priority_outgoing_enabled: bool = True,
        priority_outgoing_min_usd: float = 500.0,
    ) -> BotConfig:
        """Load singleton bot_config (id=1) or create it on first boot."""
        existing = await self.get_bot_config()
        if existing is not None:
            return existing

        sql = """
            INSERT INTO public.bot_config (
                id, admin_id, alert_chat_id, default_min_usd,
                priority_outgoing_enabled, priority_outgoing_min_usd, updated_at
            )
            VALUES (1, $1, $2, $3, $4, $5, NOW())
            ON CONFLICT (id) DO NOTHING
            RETURNING id, admin_id, alert_chat_id, default_min_usd,
                      priority_outgoing_enabled, priority_outgoing_min_usd, updated_at
        """
        row = await self._run_with_retry(
            "ensure_bot_config",
            lambda c: c.fetchrow(
                sql,
                int(admin_id),
                int(default_alert_chat_id),
                float(default_min_usd),
                bool(priority_outgoing_enabled),
                float(priority_outgoing_min_usd),
            ),
        )
        if row is not None:
            return _record_to_bot_config(row)

        cfg = await self.get_bot_config()
        if cfg is None:
            raise DatabaseError("Failed to initialize singleton bot_config row")
        return cfg

    async def get_bot_config(self) -> Optional[BotConfig]:
        sql = """
            SELECT id, admin_id, alert_chat_id, default_min_usd,
                   priority_outgoing_enabled, priority_outgoing_min_usd, updated_at
            FROM public.bot_config
            WHERE id = 1
        """
        row = await self._run_with_retry("get_bot_config", lambda c: c.fetchrow(sql))
        return _record_to_bot_config(row) if row is not None else None

    async def update_bot_config(
        self,
        *,
        alert_chat_id: Optional[int] = None,
        default_min_usd: Optional[float] = None,
        priority_outgoing_enabled: Optional[bool] = None,
        priority_outgoing_min_usd: Optional[float] = None,
    ) -> BotConfig:
        sets: list[str] = ["updated_at = NOW()"]
        args: list[Any] = []

        if alert_chat_id is not None:
            args.append(int(alert_chat_id))
            sets.append(f"alert_chat_id = ${len(args)}")
        if default_min_usd is not None:
            args.append(float(default_min_usd))
            sets.append(f"default_min_usd = ${len(args)}")
        if priority_outgoing_enabled is not None:
            args.append(bool(priority_outgoing_enabled))
            sets.append(f"priority_outgoing_enabled = ${len(args)}")
        if priority_outgoing_min_usd is not None:
            args.append(float(priority_outgoing_min_usd))
            sets.append(f"priority_outgoing_min_usd = ${len(args)}")

        sql = f"""
            UPDATE public.bot_config
            SET {', '.join(sets)}
            WHERE id = 1
            RETURNING id, admin_id, alert_chat_id, default_min_usd,
                      priority_outgoing_enabled, priority_outgoing_min_usd, updated_at
        """
        row = await self._run_with_retry("update_bot_config", lambda c: c.fetchrow(sql, *args))
        if row is None:
            raise DatabaseError("bot_config singleton row (id=1) not found")
        return _record_to_bot_config(row)

    # -------------------------------------------------------------------------
    # watched_tokens
    # -------------------------------------------------------------------------
    async def list_watched_tokens(
        self,
        *,
        chain: Optional[str] = None,
        active_only: bool = False,
    ) -> list[WatchedToken]:
        clauses: list[str] = []
        args: list[Any] = []

        if chain:
            args.append(chain.lower())
            clauses.append(f"chain = ${len(args)}")
        if active_only:
            clauses.append("is_active = TRUE")

        where_sql = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        sql = f"""
            SELECT id, chain, token_address, symbol, name, decimals,
                   pair_address, dex_name, min_usd_threshold, is_active,
                   last_checked_block, created_at, updated_at
            FROM public.watched_tokens
            {where_sql}
            ORDER BY id ASC
        """
        rows = await self._run_with_retry("list_watched_tokens", lambda c: c.fetch(sql, *args))
        return [_record_to_watched_token(r) for r in (rows or [])]

    async def get_watched_token_by_id(self, token_id: int) -> Optional[WatchedToken]:
        sql = """
            SELECT id, chain, token_address, symbol, name, decimals,
                   pair_address, dex_name, min_usd_threshold, is_active,
                   last_checked_block, created_at, updated_at
            FROM public.watched_tokens
            WHERE id = $1
        """
        row = await self._run_with_retry(
            "get_watched_token_by_id", lambda c: c.fetchrow(sql, int(token_id))
        )
        return _record_to_watched_token(row) if row is not None else None

    async def get_watched_token(self, chain: str, token_address: str) -> Optional[WatchedToken]:
        sql = """
            SELECT id, chain, token_address, symbol, name, decimals,
                   pair_address, dex_name, min_usd_threshold, is_active,
                   last_checked_block, created_at, updated_at
            FROM public.watched_tokens
            WHERE chain = $1 AND LOWER(token_address) = LOWER($2)
            LIMIT 1
        """
        row = await self._run_with_retry(
            "get_watched_token", lambda c: c.fetchrow(sql, chain.lower(), token_address)
        )
        return _record_to_watched_token(row) if row is not None else None

    async def upsert_watched_token(self, token: WatchedToken) -> WatchedToken:
        """Insert a new watched token or update an existing `(chain, token_address)` case-insensitively."""
        existing = await self.get_watched_token(token.chain, token.token_address)
        target_addr = existing.token_address if existing is not None else token.token_address
        sql = """
            INSERT INTO public.watched_tokens (
                chain, token_address, symbol, name, decimals,
                pair_address, dex_name, min_usd_threshold, is_active,
                last_checked_block, updated_at
            )
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, NOW())
            ON CONFLICT (chain, token_address) DO UPDATE SET
                symbol = EXCLUDED.symbol,
                name = EXCLUDED.name,
                decimals = EXCLUDED.decimals,
                pair_address = EXCLUDED.pair_address,
                dex_name = EXCLUDED.dex_name,
                min_usd_threshold = EXCLUDED.min_usd_threshold,
                is_active = EXCLUDED.is_active,
                last_checked_block = EXCLUDED.last_checked_block,
                updated_at = NOW()
            RETURNING id, chain, token_address, symbol, name, decimals,
                      pair_address, dex_name, min_usd_threshold, is_active,
                      last_checked_block, created_at, updated_at
        """
        row = await self._run_with_retry(
            "upsert_watched_token",
            lambda c: c.fetchrow(
                sql,
                token.chain.lower(),
                target_addr,
                token.symbol,
                token.name,
                int(token.decimals),
                token.pair_address,
                token.dex_name,
                float(token.min_usd_threshold),
                bool(token.is_active),
                int(token.last_checked_block),
            ),
        )
        return _record_to_watched_token(row)

    async def update_watched_token(self, token_id: int, **fields: Any) -> Optional[WatchedToken]:
        if not fields:
            return await self.get_watched_token_by_id(token_id)

        invalid = set(fields.keys()) - _ALLOWED_WATCHED_TOKEN_UPDATE_FIELDS
        if invalid:
            raise ValueError(f"Unsupported watched_tokens update field(s): {sorted(invalid)}")

        sets: list[str] = ["updated_at = NOW()"]
        args: list[Any] = []
        for col, val in fields.items():
            args.append(val)
            sets.append(f"{col} = ${len(args)}")

        args.append(int(token_id))
        id_placeholder = f"${len(args)}"
        sql = f"""
            UPDATE public.watched_tokens
            SET {', '.join(sets)}
            WHERE id = {id_placeholder}
            RETURNING id, chain, token_address, symbol, name, decimals,
                      pair_address, dex_name, min_usd_threshold, is_active,
                      last_checked_block, created_at, updated_at
        """
        row = await self._run_with_retry("update_watched_token", lambda c: c.fetchrow(sql, *args))
        return _record_to_watched_token(row) if row is not None else None

    async def update_last_checked_block(self, token_ids: list[int], block_number: int) -> None:
        """Batch-update last_checked_block for all tokens synced up to `block_number`."""
        if not token_ids:
            return
        ids = [int(tid) for tid in token_ids]
        sql = """
            UPDATE public.watched_tokens
            SET last_checked_block = $1, updated_at = NOW()
            WHERE id = ANY($2::bigint[])
        """
        await self._run_with_retry(
            "update_last_checked_block", lambda c: c.execute(sql, int(block_number), ids)
        )

    async def delete_watched_token(self, token_id: int) -> bool:
        sql = "DELETE FROM public.watched_tokens WHERE id = $1 RETURNING id"
        row = await self._run_with_retry(
            "delete_watched_token", lambda c: c.fetchrow(sql, int(token_id))
        )
        return row is not None

    # -------------------------------------------------------------------------
    # processed_events (Atomic Persistent Deduplication)
    # -------------------------------------------------------------------------
    async def is_event_processed(self, tx_hash: str, log_index: int) -> bool:
        if self._dedup_cache.contains(tx_hash, log_index):
            return True
        sql = """
            SELECT 1
            FROM public.processed_events
            WHERE tx_hash = $1 AND log_index = $2
            LIMIT 1
        """
        val = await self._run_with_retry(
            "is_event_processed",
            lambda c: c.fetchval(sql, tx_hash.lower(), int(log_index)),
        )
        exists = val is not None
        if exists:
            self._dedup_cache.add(tx_hash, log_index)
        return exists

    async def claim_event_if_new(self, event: ProcessedEvent) -> bool:
        """Atomically insert a processed event using UNIQUE(tx_hash, log_index).

        Returns True if this call claimed (inserted) the event, False if it was
        already processed previously (preventing duplicate alerts across WS & poller).
        """
        if self._dedup_cache.contains(event.tx_hash, event.log_index):
            return False

        async with self._dedup_lock:
            if self._dedup_cache.contains(event.tx_hash, event.log_index):
                return False

            sql = """
                INSERT INTO public.processed_events (
                    tx_hash, log_index, chain, token_address, pair_address,
                    added_native, added_usd, total_pool_usd, alert_sent
                )
                VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
                ON CONFLICT (tx_hash, log_index) DO NOTHING
                RETURNING id
            """
            row = await self._run_with_retry(
                "claim_event_if_new",
                lambda c: c.fetchrow(
                    sql,
                    event.tx_hash.lower(),
                    int(event.log_index),
                    event.chain.lower(),
                    event.token_address,
                    event.pair_address,
                    float(event.added_native),
                    float(event.added_usd),
                    float(event.total_pool_usd),
                    bool(event.alert_sent),
                ),
            )
            self._dedup_cache.add(event.tx_hash, event.log_index)
            return row is not None

    async def mark_event_alert_sent(
        self, tx_hash: str, log_index: int, alert_sent: bool = True
    ) -> None:
        sql = """
            UPDATE public.processed_events
            SET alert_sent = $1
            WHERE tx_hash = $2 AND log_index = $3
        """
        await self._run_with_retry(
            "mark_event_alert_sent",
            lambda c: c.execute(sql, bool(alert_sent), tx_hash.lower(), int(log_index)),
        )

    async def release_unclaimed_event(self, tx_hash: str, log_index: int) -> None:
        """Release a claimed processed_events row whose alert failed to enqueue/deliver so it can retry."""
        self._dedup_cache.remove(tx_hash, log_index)
        sql = """
            DELETE FROM public.processed_events
            WHERE tx_hash = $1 AND log_index = $2 AND alert_sent = FALSE
        """
        try:
            await self._run_with_retry(
                "release_unclaimed_event",
                lambda c: c.execute(sql, tx_hash.lower(), int(log_index)),
            )
        except Exception as exc:
            logger.warning(
                "Failed to release unclaimed processed_event for retry",
                extra={"ctx": {"tx_hash": tx_hash, "log_index": log_index, "error": str(exc)}},
            )

    async def count_recent_alerts(self) -> int:
        sql = "SELECT COUNT(*) FROM public.processed_events WHERE alert_sent = TRUE"
        val = await self._run_with_retry("count_recent_alerts", lambda c: c.fetchval(sql))
        return int(val or 0)

    # -------------------------------------------------------------------------
    # worker_heartbeats
    # -------------------------------------------------------------------------
    async def upsert_worker_heartbeat(self, hb: WorkerHeartbeat) -> None:
        sql = """
            INSERT INTO public.worker_heartbeats (
                worker_name, status, last_heartbeat, restart_count, last_error
            )
            VALUES ($1, $2, $3, $4, $5)
            ON CONFLICT (worker_name) DO UPDATE SET
                status = EXCLUDED.status,
                last_heartbeat = EXCLUDED.last_heartbeat,
                restart_count = EXCLUDED.restart_count,
                last_error = EXCLUDED.last_error
        """
        hb_dt = _parse_iso_datetime(hb.last_heartbeat)
        await self._run_with_retry(
            "upsert_worker_heartbeat",
            lambda c: c.execute(
                sql,
                hb.worker_name,
                hb.status,
                hb_dt,
                int(hb.restart_count),
                hb.last_error,
            ),
        )

    async def list_worker_heartbeats(self) -> list[WorkerHeartbeat]:
        sql = """
            SELECT worker_name, status, last_heartbeat, restart_count, last_error
            FROM public.worker_heartbeats
            ORDER BY worker_name ASC
        """
        rows = await self._run_with_retry("list_worker_heartbeats", lambda c: c.fetch(sql))
        return [_record_to_heartbeat(r) for r in (rows or [])]

    # -------------------------------------------------------------------------
    # bot_admins (Delegated Admins — Managed Exclusively by Owner)
    # -------------------------------------------------------------------------
    async def list_bot_admins(self) -> list[BotAdmin]:
        sql = """
            SELECT user_id, label, added_by, created_at
            FROM public.bot_admins
            ORDER BY created_at ASC, user_id ASC
        """
        rows = await self._run_with_retry("list_bot_admins", lambda c: c.fetch(sql))
        return [_record_to_bot_admin(r) for r in (rows or [])]

    async def is_delegated_admin(self, user_id: int) -> bool:
        sql = "SELECT 1 FROM public.bot_admins WHERE user_id = $1 LIMIT 1"
        val = await self._run_with_retry(
            "is_delegated_admin", lambda c: c.fetchval(sql, int(user_id))
        )
        return val is not None

    async def add_bot_admin(
        self, user_id: int, added_by: int, label: Optional[str] = None
    ) -> BotAdmin:
        sql = """
            INSERT INTO public.bot_admins (user_id, label, added_by, created_at)
            VALUES ($1, $2, $3, NOW())
            ON CONFLICT (user_id) DO UPDATE SET
                label = COALESCE(EXCLUDED.label, public.bot_admins.label),
                added_by = EXCLUDED.added_by
            RETURNING user_id, label, added_by, created_at
        """
        clean_label = label.strip()[:80] if label and label.strip() else None
        row = await self._run_with_retry(
            "add_bot_admin",
            lambda c: c.fetchrow(sql, int(user_id), clean_label, int(added_by)),
        )
        return _record_to_bot_admin(row)

    async def remove_bot_admin(self, user_id: int) -> bool:
        sql = "DELETE FROM public.bot_admins WHERE user_id = $1 RETURNING user_id"
        row = await self._run_with_retry(
            "remove_bot_admin", lambda c: c.fetchrow(sql, int(user_id))
        )
        return row is not None

    # -------------------------------------------------------------------------
    # bot_users (Public Opt-In Inbox Subscribers)
    # -------------------------------------------------------------------------
    async def upsert_bot_user(
        self,
        chat_id: int,
        *,
        username: Optional[str] = None,
        first_name: Optional[str] = None,
        is_active: bool = True,
    ) -> BotUser:
        sql = """
            INSERT INTO public.bot_users (
                chat_id, username, first_name, is_active, created_at, updated_at
            )
            VALUES ($1, $2, $3, $4, NOW(), NOW())
            ON CONFLICT (chat_id) DO UPDATE SET
                username = EXCLUDED.username,
                first_name = EXCLUDED.first_name,
                is_active = EXCLUDED.is_active,
                updated_at = NOW()
            RETURNING chat_id, username, first_name, is_active, created_at, updated_at
        """
        row = await self._run_with_retry(
            "upsert_bot_user",
            lambda c: c.fetchrow(
                sql,
                int(chat_id),
                username,
                first_name,
                bool(is_active),
            ),
        )
        return _record_to_bot_user(row)

    async def get_bot_user(self, chat_id: int) -> Optional[BotUser]:
        sql = """
            SELECT chat_id, username, first_name, is_active, created_at, updated_at
            FROM public.bot_users
            WHERE chat_id = $1
        """
        row = await self._run_with_retry("get_bot_user", lambda c: c.fetchrow(sql, int(chat_id)))
        return _record_to_bot_user(row) if row is not None else None

    async def set_bot_user_active(self, chat_id: int, is_active: bool) -> bool:
        sql = """
            UPDATE public.bot_users
            SET is_active = $1, updated_at = NOW()
            WHERE chat_id = $2
            RETURNING chat_id
        """
        row = await self._run_with_retry(
            "set_bot_user_active", lambda c: c.fetchrow(sql, bool(is_active), int(chat_id))
        )
        return row is not None

    async def list_active_bot_users(self) -> list[BotUser]:
        sql = """
            SELECT chat_id, username, first_name, is_active, created_at, updated_at
            FROM public.bot_users
            WHERE is_active = TRUE
            ORDER BY created_at ASC
        """
        rows = await self._run_with_retry("list_active_bot_users", lambda c: c.fetch(sql))
        return [_record_to_bot_user(r) for r in (rows or [])]

    async def count_bot_users(self) -> tuple[int, int]:
        sql = """
            SELECT
                COUNT(*) FILTER (WHERE is_active = TRUE) AS active_count,
                COUNT(*) AS total_count
            FROM public.bot_users
        """
        row = await self._run_with_retry("count_bot_users", lambda c: c.fetchrow(sql))
        if row is None:
            return 0, 0
        return int(row["active_count"] or 0), int(row["total_count"] or 0)

    # -------------------------------------------------------------------------
    # watched_wallets (Target Wallet / Contract Monitoring Rules)
    # -------------------------------------------------------------------------
    async def list_watched_wallets(
        self,
        *,
        chain: Optional[str] = None,
        active_only: bool = False,
    ) -> list[WatchedWallet]:
        clauses: list[str] = []
        args: list[Any] = []

        if chain:
            args.append(chain.lower())
            clauses.append(f"chain = ${len(args)}")
        if active_only:
            clauses.append("is_active = TRUE")

        where_sql = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        sql = f"""
            SELECT id, chain, wallet_address, label, target_tokens,
                   min_usd_threshold, priority_outgoing_enabled,
                   priority_outgoing_threshold, is_active,
                   last_checked_block, created_at, updated_at
            FROM public.watched_wallets
            {where_sql}
            ORDER BY id ASC
        """
        rows = await self._run_with_retry("list_watched_wallets", lambda c: c.fetch(sql, *args))
        return [_record_to_watched_wallet(r) for r in (rows or [])]

    async def get_watched_wallet_by_id(self, wallet_id: int) -> Optional[WatchedWallet]:
        sql = """
            SELECT id, chain, wallet_address, label, target_tokens,
                   min_usd_threshold, priority_outgoing_enabled,
                   priority_outgoing_threshold, is_active,
                   last_checked_block, created_at, updated_at
            FROM public.watched_wallets
            WHERE id = $1
        """
        row = await self._run_with_retry(
            "get_watched_wallet_by_id", lambda c: c.fetchrow(sql, int(wallet_id))
        )
        return _record_to_watched_wallet(row) if row is not None else None

    async def get_watched_wallet(self, chain: str, wallet_address: str) -> Optional[WatchedWallet]:
        sql = """
            SELECT id, chain, wallet_address, label, target_tokens,
                   min_usd_threshold, priority_outgoing_enabled,
                   priority_outgoing_threshold, is_active,
                   last_checked_block, created_at, updated_at
            FROM public.watched_wallets
            WHERE chain = $1 AND LOWER(wallet_address) = LOWER($2)
            LIMIT 1
        """
        row = await self._run_with_retry(
            "get_watched_wallet", lambda c: c.fetchrow(sql, chain.lower(), wallet_address)
        )
        return _record_to_watched_wallet(row) if row is not None else None

    async def upsert_watched_wallet(self, wallet: WatchedWallet) -> WatchedWallet:
        existing = await self.get_watched_wallet(wallet.chain, wallet.wallet_address)
        target_addr = existing.wallet_address if existing is not None else wallet.wallet_address
        sql = """
            INSERT INTO public.watched_wallets (
                chain, wallet_address, label, target_tokens,
                min_usd_threshold, priority_outgoing_enabled,
                priority_outgoing_threshold, is_active,
                last_checked_block, updated_at
            )
            VALUES ($1, $2, $3, $4::jsonb, $5, $6, $7, $8, $9, NOW())
            ON CONFLICT (chain, wallet_address) DO UPDATE SET
                label = EXCLUDED.label,
                target_tokens = EXCLUDED.target_tokens,
                min_usd_threshold = EXCLUDED.min_usd_threshold,
                priority_outgoing_enabled = EXCLUDED.priority_outgoing_enabled,
                priority_outgoing_threshold = EXCLUDED.priority_outgoing_threshold,
                is_active = EXCLUDED.is_active,
                last_checked_block = EXCLUDED.last_checked_block,
                updated_at = NOW()
            RETURNING id, chain, wallet_address, label, target_tokens,
                      min_usd_threshold, priority_outgoing_enabled,
                      priority_outgoing_threshold, is_active,
                      last_checked_block, created_at, updated_at
        """
        targets_json = json.dumps(
            wallet.target_tokens if wallet.target_tokens is not None else ["ALL"]
        )
        row = await self._run_with_retry(
            "upsert_watched_wallet",
            lambda c: c.fetchrow(
                sql,
                wallet.chain.lower(),
                target_addr,
                wallet.label,
                targets_json,
                float(wallet.min_usd_threshold),
                bool(wallet.priority_outgoing_enabled),
                float(wallet.priority_outgoing_threshold)
                if wallet.priority_outgoing_threshold is not None
                else None,
                bool(wallet.is_active),
                int(wallet.last_checked_block),
            ),
        )
        return _record_to_watched_wallet(row)

    async def update_watched_wallet(
        self, wallet_id: int, **fields: Any
    ) -> Optional[WatchedWallet]:
        if not fields:
            return await self.get_watched_wallet_by_id(wallet_id)

        invalid = set(fields.keys()) - _ALLOWED_WATCHED_WALLET_UPDATE_FIELDS
        if invalid:
            raise ValueError(f"Unsupported watched_wallets update field(s): {sorted(invalid)}")

        sets: list[str] = ["updated_at = NOW()"]
        args: list[Any] = []
        for col, val in fields.items():
            if col == "target_tokens":
                args.append(json.dumps(val if val is not None else ["ALL"]))
                sets.append(f"target_tokens = ${len(args)}::jsonb")
            else:
                args.append(val)
                sets.append(f"{col} = ${len(args)}")

        args.append(int(wallet_id))
        id_placeholder = f"${len(args)}"
        sql = f"""
            UPDATE public.watched_wallets
            SET {', '.join(sets)}
            WHERE id = {id_placeholder}
            RETURNING id, chain, wallet_address, label, target_tokens,
                      min_usd_threshold, priority_outgoing_enabled,
                      priority_outgoing_threshold, is_active,
                      last_checked_block, created_at, updated_at
        """
        row = await self._run_with_retry("update_watched_wallet", lambda c: c.fetchrow(sql, *args))
        return _record_to_watched_wallet(row) if row is not None else None

    async def update_wallet_last_checked_block(
        self, wallet_ids: list[int], block_number: int
    ) -> None:
        if not wallet_ids:
            return
        ids = [int(wid) for wid in wallet_ids]
        sql = """
            UPDATE public.watched_wallets
            SET last_checked_block = $1, updated_at = NOW()
            WHERE id = ANY($2::bigint[])
        """
        await self._run_with_retry(
            "update_wallet_last_checked_block", lambda c: c.execute(sql, int(block_number), ids)
        )

    async def delete_watched_wallet(self, wallet_id: int) -> bool:
        sql = "DELETE FROM public.watched_wallets WHERE id = $1 RETURNING id"
        row = await self._run_with_retry(
            "delete_watched_wallet", lambda c: c.fetchrow(sql, int(wallet_id))
        )
        return row is not None

    # -------------------------------------------------------------------------
    # wallet_events (Atomic Deduplication & 24h/48h/72h Indexed History)
    # -------------------------------------------------------------------------
    async def claim_wallet_event_if_new(self, event: WalletEvent) -> bool:
        """Atomically insert a wallet event using UNIQUE(event_key). Returns True if newly claimed."""
        sql = """
            INSERT INTO public.wallet_events (
                event_key, tx_hash, log_index, chain, wallet_address,
                direction, counterparty, token_symbol, token_address,
                amount, amount_usd, block_number, block_timestamp,
                alert_sent, is_priority_outgoing
            )
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15)
            ON CONFLICT (event_key) DO NOTHING
            RETURNING id
        """
        ts_dt = _parse_iso_datetime(event.block_timestamp)
        row = await self._run_with_retry(
            "claim_wallet_event_if_new",
            lambda c: c.fetchrow(
                sql,
                event.event_key,
                event.tx_hash.lower(),
                int(event.log_index),
                event.chain.lower(),
                event.wallet_address,
                event.direction.upper(),
                event.counterparty,
                event.token_symbol,
                event.token_address,
                float(event.amount),
                float(event.amount_usd),
                int(event.block_number),
                ts_dt,
                bool(event.alert_sent),
                bool(event.is_priority_outgoing),
            ),
        )
        return row is not None

    async def bulk_upsert_wallet_events(self, events: list[WalletEvent]) -> int:
        """Batch-insert historical/backfilled wallet events with ON CONFLICT (event_key) DO NOTHING."""
        if not events:
            return 0
        sql = """
            INSERT INTO public.wallet_events (
                event_key, tx_hash, log_index, chain, wallet_address,
                direction, counterparty, token_symbol, token_address,
                amount, amount_usd, block_number, block_timestamp,
                alert_sent, is_priority_outgoing
            )
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15)
            ON CONFLICT (event_key) DO NOTHING
        """
        rows_args = [
            (
                ev.event_key,
                ev.tx_hash.lower(),
                int(ev.log_index),
                ev.chain.lower(),
                ev.wallet_address,
                ev.direction.upper(),
                ev.counterparty,
                ev.token_symbol,
                ev.token_address,
                float(ev.amount),
                float(ev.amount_usd),
                int(ev.block_number),
                _parse_iso_datetime(ev.block_timestamp),
                bool(ev.alert_sent),
                bool(ev.is_priority_outgoing),
            )
            for ev in events
        ]
        await self._run_with_retry(
            "bulk_upsert_wallet_events",
            lambda c: c.executemany(sql, rows_args),
        )
        return len(rows_args)

    async def mark_wallet_event_alert_sent(self, event_key: str, alert_sent: bool = True) -> None:
        sql = "UPDATE public.wallet_events SET alert_sent = $1 WHERE event_key = $2"
        await self._run_with_retry(
            "mark_wallet_event_alert_sent",
            lambda c: c.execute(sql, bool(alert_sent), event_key),
        )

    async def release_unclaimed_wallet_event(self, event_key: str) -> None:
        """Release a claimed wallet_events row whose alert failed to enqueue/deliver so it can retry."""
        sql = "DELETE FROM public.wallet_events WHERE event_key = $1 AND alert_sent = FALSE"
        try:
            await self._run_with_retry(
                "release_unclaimed_wallet_event",
                lambda c: c.execute(sql, event_key),
            )
        except Exception as exc:
            logger.warning(
                "Failed to release unclaimed wallet_event for retry",
                extra={"ctx": {"event_key": event_key, "error": str(exc)}},
            )

    async def list_wallet_events_since(
        self,
        chain: str,
        wallet_address: str,
        hours: int,
        *,
        allowed_token_addresses: Optional[list[str]] = None,
        include_native: bool = True,
    ) -> list[WalletEvent]:
        """Fetch deduplicated wallet events since `now - hours`, optionally filtered by target tokens."""
        cutoff = utc_now() - timedelta(hours=max(1, int(hours)))
        args: list[Any] = [chain.lower(), wallet_address, cutoff]
        token_clause = ""
        if allowed_token_addresses is not None:
            norm_addrs = [a.strip().lower() for a in allowed_token_addresses if a and a.strip()]
            if norm_addrs and include_native:
                args.append(norm_addrs)
                token_clause = f"AND (token_address IS NULL OR LOWER(token_address) = ANY(${len(args)}::text[]))"
            elif norm_addrs:
                args.append(norm_addrs)
                token_clause = f"AND token_address IS NOT NULL AND LOWER(token_address) = ANY(${len(args)}::text[])"
            elif include_native:
                token_clause = "AND token_address IS NULL"
            else:
                return []

        sql = f"""
            SELECT id, event_key, tx_hash, log_index, chain, wallet_address,
                   direction, counterparty, token_symbol, token_address,
                   amount, amount_usd, block_number, block_timestamp,
                   alert_sent, is_priority_outgoing, created_at
            FROM public.wallet_events
            WHERE chain = $1
              AND LOWER(wallet_address) = LOWER($2)
              AND block_timestamp >= $3
              {token_clause}
            ORDER BY block_timestamp DESC, id DESC
            LIMIT 10000
        """
        rows = await self._run_with_retry(
            "list_wallet_events_since",
            lambda c: c.fetch(sql, *args),
        )
        return [_record_to_wallet_event(r) for r in (rows or [])]

    async def get_wallet_window_counts(
        self,
        chain: str,
        wallet_address: str,
        hours: int,
        *,
        special_outgoing_min_usd: float = 100.0,
        allowed_token_addresses: Optional[list[str]] = None,
        include_native: bool = True,
    ) -> dict[str, int]:
        """Single indexed SQL aggregation returning exact 24h/48h/72h counts with optional token filter."""
        cutoff = utc_now() - timedelta(hours=max(1, int(hours)))
        args: list[Any] = [
            chain.lower(),
            wallet_address,
            cutoff,
            float(special_outgoing_min_usd),
        ]
        token_clause = ""
        if allowed_token_addresses is not None:
            norm_addrs = [a.strip().lower() for a in allowed_token_addresses if a and a.strip()]
            if norm_addrs and include_native:
                args.append(norm_addrs)
                token_clause = f"AND (token_address IS NULL OR LOWER(token_address) = ANY(${len(args)}::text[]))"
            elif norm_addrs:
                args.append(norm_addrs)
                token_clause = f"AND token_address IS NOT NULL AND LOWER(token_address) = ANY(${len(args)}::text[])"
            elif include_native:
                token_clause = "AND token_address IS NULL"
            else:
                return {
                    "total_count": 0,
                    "incoming_count": 0,
                    "outgoing_count": 0,
                    "special_outgoing_gt_100_count": 0,
                }

        sql = f"""
            SELECT
                COUNT(*) AS total_count,
                COUNT(*) FILTER (WHERE direction = 'IN') AS incoming_count,
                COUNT(*) FILTER (WHERE direction = 'OUT') AS outgoing_count,
                COUNT(*) FILTER (
                    WHERE direction = 'OUT' AND amount_usd > $4
                ) AS special_outgoing_gt_100_count
            FROM public.wallet_events
            WHERE chain = $1
              AND LOWER(wallet_address) = LOWER($2)
              AND block_timestamp >= $3
              {token_clause}
        """
        row = await self._run_with_retry(
            "get_wallet_window_counts",
            lambda c: c.fetchrow(sql, *args),
        )
        if row is None:
            return {
                "total_count": 0,
                "incoming_count": 0,
                "outgoing_count": 0,
                "special_outgoing_gt_100_count": 0,
            }
        return {
            "total_count": int(row["total_count"] or 0),
            "incoming_count": int(row["incoming_count"] or 0),
            "outgoing_count": int(row["outgoing_count"] or 0),
            "special_outgoing_gt_100_count": int(row["special_outgoing_gt_100_count"] or 0),
        }

    # -------------------------------------------------------------------------
    # chain_cursors (Smart Persistent Block Checkpoints)
    # -------------------------------------------------------------------------
    async def get_chain_cursor(self, chain: str, watcher_type: str) -> int:
        sql = """
            SELECT last_block
            FROM public.chain_cursors
            WHERE chain = $1 AND watcher_type = $2
        """
        try:
            val = await self._run_with_retry(
                "get_chain_cursor",
                lambda c: c.fetchval(sql, chain.lower(), watcher_type.lower()),
            )
            return int(val or 0)
        except Exception:
            return 0

    async def set_chain_cursor(self, chain: str, watcher_type: str, block_number: int) -> None:
        sql = """
            INSERT INTO public.chain_cursors (chain, watcher_type, last_block, updated_at)
            VALUES ($1, $2, $3, NOW())
            ON CONFLICT (chain, watcher_type) DO UPDATE SET
                last_block = GREATEST(public.chain_cursors.last_block, EXCLUDED.last_block),
                updated_at = NOW()
        """
        await self._run_with_retry(
            "set_chain_cursor",
            lambda c: c.execute(sql, chain.lower(), watcher_type.lower(), int(block_number)),
        )

    async def list_chain_cursors(self) -> dict[tuple[str, str], int]:
        sql = "SELECT chain, watcher_type, last_block FROM public.chain_cursors ORDER BY chain ASC"
        try:
            rows = await self._run_with_retry("list_chain_cursors", lambda c: c.fetch(sql))
        except Exception:
            return {}
        return {
            (str(r["chain"]).lower(), str(r["watcher_type"]).lower()): int(r["last_block"] or 0)
            for r in (rows or [])
        }

    async def list_chain_cursor_details(self) -> dict[tuple[str, str], dict[str, Any]]:
        """Return persisted block cursors with their `updated_at` timestamps for freshness checks."""
        sql = """
            SELECT chain, watcher_type, last_block, updated_at
            FROM public.chain_cursors
            ORDER BY chain ASC
        """
        try:
            rows = await self._run_with_retry("list_chain_cursor_details", lambda c: c.fetch(sql))
        except Exception:
            return {}
        return {
            (str(r["chain"]).lower(), str(r["watcher_type"]).lower()): {
                "last_block": int(r["last_block"] or 0),
                "updated_at": _to_iso_str(r["updated_at"]),
            }
            for r in (rows or [])
        }

    # -------------------------------------------------------------------------
    # Periodic DB Retention / Cleanup (Always retains >72h for reports)
    # -------------------------------------------------------------------------
    async def prune_old_events(self, retention_days: int = 10) -> tuple[int, int]:
        """Delete expired rows from `processed_events` and `wallet_events`.

        Enforces a minimum floor of 4 days (>72h) so 24h/48h/72h reports are never affected.
        Returns `(deleted_processed_events, deleted_wallet_events)`.
        """
        effective_days = max(4, int(retention_days))
        cutoff = utc_now() - timedelta(days=effective_days)

        async def _delete_pair(conn: Any) -> tuple[int, int]:
            p_res = await conn.execute(
                "DELETE FROM public.processed_events WHERE created_at < $1", cutoff
            )
            w_res = await conn.execute(
                "DELETE FROM public.wallet_events WHERE block_timestamp < $1", cutoff
            )

            def _parse_deleted(status: str) -> int:
                parts = str(status or "").split()
                return int(parts[-1]) if parts and parts[-1].isdigit() else 0

            return _parse_deleted(p_res), _parse_deleted(w_res)

        deleted_processed, deleted_wallet = await self._run_with_retry(
            "prune_old_events", _delete_pair
        )
        logger.info(
            "Database retention cleanup completed",
            extra={
                "ctx": {
                    "retention_days": effective_days,
                    "deleted_processed_events": deleted_processed,
                    "deleted_wallet_events": deleted_wallet,
                }
            },
        )
        return deleted_processed, deleted_wallet

    def get_pool_status(self) -> dict[str, Any]:
        """Expose lightweight asyncpg connection pool telemetry for Admin diagnostics."""
        if self._pool is None:
            return {
                "connected": False,
                "size": 0,
                "idle": 0,
                "min_size": self._min_size,
                "max_size": self._max_size,
            }
        get_size = getattr(self._pool, "get_size", None)
        get_idle = getattr(self._pool, "get_idle_size", None)
        return {
            "connected": not getattr(self._pool, "_closed", False),
            "size": int(get_size()) if callable(get_size) else 0,
            "idle": int(get_idle()) if callable(get_idle) else 0,
            "min_size": self._min_size,
            "max_size": self._max_size,
        }


# Backward-compatible alias
SupabaseDatabase = PostgresDatabase


class InMemoryDatabase:
    """In-memory drop-in repository used for unit tests and dry-run verification."""

    def __init__(
        self, admin_id: int = 1, alert_chat_id: int = 1, default_min_usd: float = 1000.0
    ) -> None:
        now_iso = utc_now().isoformat()
        self._config = BotConfig(
            id=1,
            admin_id=admin_id,
            alert_chat_id=alert_chat_id,
            default_min_usd=default_min_usd,
            updated_at=now_iso,
        )
        self._tokens: dict[int, WatchedToken] = {}
        self._next_token_id = 1
        self._events: dict[tuple[str, int], ProcessedEvent] = {}
        self._heartbeats: dict[str, WorkerHeartbeat] = {}
        self._admins: dict[int, BotAdmin] = {}
        self._users: dict[int, BotUser] = {}
        self._wallets: dict[int, WatchedWallet] = {}
        self._next_wallet_id = 1
        self._wallet_events: dict[str, WalletEvent] = {}
        self._cursors: dict[tuple[str, str], int] = {}
        self._cursor_updated_at: dict[tuple[str, str], str] = {}

    async def connect(self) -> None:
        return None

    async def close(self) -> None:
        return None

    async def ping(self) -> bool:
        return True

    async def ensure_bot_config(
        self,
        admin_id: int,
        default_alert_chat_id: int,
        default_min_usd: float,
        priority_outgoing_enabled: bool = True,
        priority_outgoing_min_usd: float = 500.0,
    ) -> BotConfig:
        return self._config

    async def get_bot_config(self) -> Optional[BotConfig]:
        return self._config

    async def update_bot_config(
        self,
        *,
        alert_chat_id: Optional[int] = None,
        default_min_usd: Optional[float] = None,
        priority_outgoing_enabled: Optional[bool] = None,
        priority_outgoing_min_usd: Optional[float] = None,
    ) -> BotConfig:
        if alert_chat_id is not None:
            self._config.alert_chat_id = int(alert_chat_id)
        if default_min_usd is not None:
            self._config.default_min_usd = float(default_min_usd)
        if priority_outgoing_enabled is not None:
            self._config.priority_outgoing_enabled = bool(priority_outgoing_enabled)
        if priority_outgoing_min_usd is not None:
            self._config.priority_outgoing_min_usd = float(priority_outgoing_min_usd)
        self._config.updated_at = utc_now().isoformat()
        return self._config

    async def list_watched_tokens(
        self, *, chain: Optional[str] = None, active_only: bool = False
    ) -> list[WatchedToken]:
        res = list(self._tokens.values())
        if chain:
            res = [t for t in res if t.chain.lower() == chain.lower()]
        if active_only:
            res = [t for t in res if t.is_active]
        return sorted(res, key=lambda t: t.id or 0)

    async def get_watched_token_by_id(self, token_id: int) -> Optional[WatchedToken]:
        return self._tokens.get(int(token_id))

    async def get_watched_token(self, chain: str, token_address: str) -> Optional[WatchedToken]:
        for tok in self._tokens.values():
            if (
                tok.chain.lower() == chain.lower()
                and tok.token_address.lower() == token_address.lower()
            ):
                return tok
        return None

    async def upsert_watched_token(self, token: WatchedToken) -> WatchedToken:
        existing = await self.get_watched_token(token.chain, token.token_address)
        now_iso = utc_now().isoformat()
        if existing and existing.id is not None:
            token.id = existing.id
            token.created_at = existing.created_at
            token.updated_at = now_iso
            self._tokens[existing.id] = token
            return token

        token.id = self._next_token_id
        self._next_token_id += 1
        token.created_at = now_iso
        token.updated_at = now_iso
        self._tokens[token.id] = token
        return token

    async def update_watched_token(self, token_id: int, **fields: Any) -> Optional[WatchedToken]:
        tok = self._tokens.get(int(token_id))
        if not tok:
            return None
        for key, value in fields.items():
            if hasattr(tok, key):
                setattr(tok, key, value)
        tok.updated_at = utc_now().isoformat()
        return tok

    async def update_last_checked_block(self, token_ids: list[int], block_number: int) -> None:
        for tid in token_ids:
            if tid in self._tokens:
                self._tokens[tid].last_checked_block = int(block_number)

    async def delete_watched_token(self, token_id: int) -> bool:
        return self._tokens.pop(int(token_id), None) is not None

    async def is_event_processed(self, tx_hash: str, log_index: int) -> bool:
        return (tx_hash.lower(), int(log_index)) in self._events

    async def claim_event_if_new(self, event: ProcessedEvent) -> bool:
        key = (event.tx_hash.lower(), int(event.log_index))
        if key in self._events:
            return False
        self._events[key] = event
        return True

    async def mark_event_alert_sent(
        self, tx_hash: str, log_index: int, alert_sent: bool = True
    ) -> None:
        key = (tx_hash.lower(), int(log_index))
        if key in self._events:
            self._events[key].alert_sent = bool(alert_sent)

    async def release_unclaimed_event(self, tx_hash: str, log_index: int) -> None:
        key = (tx_hash.lower(), int(log_index))
        ev = self._events.get(key)
        if ev is not None and not ev.alert_sent:
            self._events.pop(key, None)

    async def count_recent_alerts(self) -> int:
        return sum(1 for e in self._events.values() if e.alert_sent)

    async def upsert_worker_heartbeat(self, hb: WorkerHeartbeat) -> None:
        self._heartbeats[hb.worker_name] = hb

    async def list_worker_heartbeats(self) -> list[WorkerHeartbeat]:
        return sorted(self._heartbeats.values(), key=lambda h: h.worker_name)

    async def list_bot_admins(self) -> list[BotAdmin]:
        return sorted(self._admins.values(), key=lambda a: a.user_id)

    async def is_delegated_admin(self, user_id: int) -> bool:
        return int(user_id) in self._admins

    async def add_bot_admin(
        self, user_id: int, added_by: int, label: Optional[str] = None
    ) -> BotAdmin:
        uid = int(user_id)
        clean_label = label.strip()[:80] if label and label.strip() else None
        existing = self._admins.get(uid)
        admin = BotAdmin(
            user_id=uid,
            added_by=int(added_by),
            label=clean_label or (existing.label if existing else None),
            created_at=existing.created_at if existing else utc_now().isoformat(),
        )
        self._admins[uid] = admin
        return admin

    async def remove_bot_admin(self, user_id: int) -> bool:
        return self._admins.pop(int(user_id), None) is not None

    async def upsert_bot_user(
        self,
        chat_id: int,
        *,
        username: Optional[str] = None,
        first_name: Optional[str] = None,
        is_active: bool = True,
    ) -> BotUser:
        cid = int(chat_id)
        now_iso = utc_now().isoformat()
        existing = self._users.get(cid)
        user = BotUser(
            chat_id=cid,
            username=username,
            first_name=first_name,
            is_active=bool(is_active),
            created_at=existing.created_at if existing else now_iso,
            updated_at=now_iso,
        )
        self._users[cid] = user
        return user

    async def get_bot_user(self, chat_id: int) -> Optional[BotUser]:
        return self._users.get(int(chat_id))

    async def set_bot_user_active(self, chat_id: int, is_active: bool) -> bool:
        user = self._users.get(int(chat_id))
        if not user:
            return False
        user.is_active = bool(is_active)
        user.updated_at = utc_now().isoformat()
        return True

    async def list_active_bot_users(self) -> list[BotUser]:
        return [u for u in self._users.values() if u.is_active]

    async def count_bot_users(self) -> tuple[int, int]:
        active = sum(1 for u in self._users.values() if u.is_active)
        return active, len(self._users)

    async def list_watched_wallets(
        self, *, chain: Optional[str] = None, active_only: bool = False
    ) -> list[WatchedWallet]:
        res = list(self._wallets.values())
        if chain:
            res = [w for w in res if w.chain.lower() == chain.lower()]
        if active_only:
            res = [w for w in res if w.is_active]
        return sorted(res, key=lambda w: w.id or 0)

    async def get_watched_wallet_by_id(self, wallet_id: int) -> Optional[WatchedWallet]:
        return self._wallets.get(int(wallet_id))

    async def get_watched_wallet(self, chain: str, wallet_address: str) -> Optional[WatchedWallet]:
        for w in self._wallets.values():
            if (
                w.chain.lower() == chain.lower()
                and w.wallet_address.lower() == wallet_address.lower()
            ):
                return w
        return None

    async def upsert_watched_wallet(self, wallet: WatchedWallet) -> WatchedWallet:
        existing = await self.get_watched_wallet(wallet.chain, wallet.wallet_address)
        now_iso = utc_now().isoformat()
        if existing and existing.id is not None:
            wallet.id = existing.id
            wallet.created_at = existing.created_at
            wallet.updated_at = now_iso
            self._wallets[existing.id] = wallet
            return wallet

        wallet.id = self._next_wallet_id
        self._next_wallet_id += 1
        wallet.created_at = now_iso
        wallet.updated_at = now_iso
        self._wallets[wallet.id] = wallet
        return wallet

    async def update_watched_wallet(
        self, wallet_id: int, **fields: Any
    ) -> Optional[WatchedWallet]:
        w = self._wallets.get(int(wallet_id))
        if not w:
            return None
        for key, value in fields.items():
            if hasattr(w, key):
                setattr(w, key, value)
        w.updated_at = utc_now().isoformat()
        return w

    async def update_wallet_last_checked_block(
        self, wallet_ids: list[int], block_number: int
    ) -> None:
        for wid in wallet_ids:
            if wid in self._wallets:
                self._wallets[wid].last_checked_block = int(block_number)

    async def delete_watched_wallet(self, wallet_id: int) -> bool:
        return self._wallets.pop(int(wallet_id), None) is not None

    async def claim_wallet_event_if_new(self, event: WalletEvent) -> bool:
        if event.event_key in self._wallet_events:
            return False
        self._wallet_events[event.event_key] = event
        return True

    async def bulk_upsert_wallet_events(self, events: list[WalletEvent]) -> int:
        inserted = 0
        for ev in events:
            if ev.event_key not in self._wallet_events:
                self._wallet_events[ev.event_key] = ev
                inserted += 1
        return inserted

    async def mark_wallet_event_alert_sent(self, event_key: str, alert_sent: bool = True) -> None:
        if event_key in self._wallet_events:
            self._wallet_events[event_key].alert_sent = bool(alert_sent)

    async def release_unclaimed_wallet_event(self, event_key: str) -> None:
        ev = self._wallet_events.get(event_key)
        if ev is not None and not ev.alert_sent:
            self._wallet_events.pop(event_key, None)

    async def list_wallet_events_since(
        self,
        chain: str,
        wallet_address: str,
        hours: int,
        *,
        allowed_token_addresses: Optional[list[str]] = None,
        include_native: bool = True,
    ) -> list[WalletEvent]:
        cutoff = utc_now() - timedelta(hours=max(1, int(hours)))
        allowed_set = (
            {a.strip().lower() for a in allowed_token_addresses if a and a.strip()}
            if allowed_token_addresses is not None
            else None
        )
        matched: list[WalletEvent] = []
        for ev in self._wallet_events.values():
            if (
                ev.chain.lower() == chain.lower()
                and ev.wallet_address.lower() == wallet_address.lower()
                and _parse_iso_datetime(ev.block_timestamp) >= cutoff
            ):
                if allowed_set is not None:
                    if ev.token_address is None:
                        if not include_native:
                            continue
                    elif ev.token_address.strip().lower() not in allowed_set:
                        continue
                matched.append(ev)
        matched.sort(key=lambda e: e.block_timestamp, reverse=True)
        return matched

    async def get_wallet_window_counts(
        self,
        chain: str,
        wallet_address: str,
        hours: int,
        *,
        special_outgoing_min_usd: float = 100.0,
        allowed_token_addresses: Optional[list[str]] = None,
        include_native: bool = True,
    ) -> dict[str, int]:
        events = await self.list_wallet_events_since(
            chain,
            wallet_address,
            hours,
            allowed_token_addresses=allowed_token_addresses,
            include_native=include_native,
        )
        inc = sum(1 for e in events if e.direction.upper() == "IN")
        out = sum(1 for e in events if e.direction.upper() == "OUT")
        special = sum(
            1
            for e in events
            if e.direction.upper() == "OUT" and float(e.amount_usd) > float(special_outgoing_min_usd)
        )
        return {
            "total_count": inc + out,
            "incoming_count": inc,
            "outgoing_count": out,
            "special_outgoing_gt_100_count": special,
        }

    async def get_chain_cursor(self, chain: str, watcher_type: str) -> int:
        return int(self._cursors.get((chain.lower(), watcher_type.lower()), 0))

    async def set_chain_cursor(self, chain: str, watcher_type: str, block_number: int) -> None:
        key = (chain.lower(), watcher_type.lower())
        self._cursors[key] = max(self._cursors.get(key, 0), int(block_number))
        self._cursor_updated_at[key] = utc_now().isoformat()

    async def list_chain_cursors(self) -> dict[tuple[str, str], int]:
        return dict(self._cursors)

    async def list_chain_cursor_details(self) -> dict[tuple[str, str], dict[str, Any]]:
        return {
            key: {
                "last_block": blk,
                "updated_at": self._cursor_updated_at.get(key),
            }
            for key, blk in self._cursors.items()
        }

    async def prune_old_events(self, retention_days: int = 10) -> tuple[int, int]:
        effective_days = max(4, int(retention_days))
        cutoff = utc_now() - timedelta(days=effective_days)

        old_proc = [
            k
            for k, ev in self._events.items()
            if ev.created_at and _parse_iso_datetime(ev.created_at) < cutoff
        ]
        for k in old_proc:
            self._events.pop(k, None)

        old_wal = [
            k
            for k, ev in self._wallet_events.items()
            if _parse_iso_datetime(ev.block_timestamp) < cutoff
        ]
        for k in old_wal:
            self._wallet_events.pop(k, None)

        return len(old_proc), len(old_wal)

    def get_pool_status(self) -> dict[str, Any]:
        return {"connected": True, "size": 1, "idle": 1, "min_size": 1, "max_size": 1}

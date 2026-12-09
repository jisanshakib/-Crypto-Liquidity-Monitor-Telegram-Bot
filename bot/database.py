"""Async PostgreSQL persistence layer using asyncpg (Supabase & standard Postgres compatible)."""

from __future__ import annotations

import asyncio
import logging
import ssl
from collections import OrderedDict
from datetime import datetime, timezone
from typing import Any, Awaitable, Callable, Optional, TypeVar
from urllib.parse import parse_qsl, urlencode, urlparse, urlunparse

from bot.models import BotConfig, ProcessedEvent, WatchedToken, WorkerHeartbeat, utc_now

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
                    backoff = min(0.5 * (2 ** (attempt - 1)), 5.0)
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
    ) -> BotConfig:
        """Load singleton bot_config (id=1) or create it on first boot."""
        existing = await self.get_bot_config()
        if existing is not None:
            return existing

        sql = """
            INSERT INTO public.bot_config (id, admin_id, alert_chat_id, default_min_usd, updated_at)
            VALUES (1, $1, $2, $3, NOW())
            ON CONFLICT (id) DO NOTHING
            RETURNING id, admin_id, alert_chat_id, default_min_usd, updated_at
        """
        row = await self._run_with_retry(
            "ensure_bot_config",
            lambda c: c.fetchrow(sql, int(admin_id), int(default_alert_chat_id), float(default_min_usd)),
        )
        if row is not None:
            return _record_to_bot_config(row)

        cfg = await self.get_bot_config()
        if cfg is None:
            raise DatabaseError("Failed to initialize singleton bot_config row")
        return cfg

    async def get_bot_config(self) -> Optional[BotConfig]:
        sql = """
            SELECT id, admin_id, alert_chat_id, default_min_usd, updated_at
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
    ) -> BotConfig:
        sets: list[str] = ["updated_at = NOW()"]
        args: list[Any] = []

        if alert_chat_id is not None:
            args.append(int(alert_chat_id))
            sets.append(f"alert_chat_id = ${len(args)}")
        if default_min_usd is not None:
            args.append(float(default_min_usd))
            sets.append(f"default_min_usd = ${len(args)}")

        sql = f"""
            UPDATE public.bot_config
            SET {', '.join(sets)}
            WHERE id = 1
            RETURNING id, admin_id, alert_chat_id, default_min_usd, updated_at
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
        """Insert a new watched token or update an existing `(chain, token_address)`."""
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
                token.token_address,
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

    async def connect(self) -> None:
        return None

    async def close(self) -> None:
        return None

    async def ping(self) -> bool:
        return True

    async def ensure_bot_config(
        self, admin_id: int, default_alert_chat_id: int, default_min_usd: float
    ) -> BotConfig:
        return self._config

    async def get_bot_config(self) -> Optional[BotConfig]:
        return self._config

    async def update_bot_config(
        self, *, alert_chat_id: Optional[int] = None, default_min_usd: Optional[float] = None
    ) -> BotConfig:
        if alert_chat_id is not None:
            self._config.alert_chat_id = int(alert_chat_id)
        if default_min_usd is not None:
            self._config.default_min_usd = float(default_min_usd)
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

    async def count_recent_alerts(self) -> int:
        return sum(1 for e in self._events.values() if e.alert_sent)

    async def upsert_worker_heartbeat(self, hb: WorkerHeartbeat) -> None:
        self._heartbeats[hb.worker_name] = hb

    async def list_worker_heartbeats(self) -> list[WorkerHeartbeat]:
        return sorted(self._heartbeats.values(), key=lambda h: h.worker_name)

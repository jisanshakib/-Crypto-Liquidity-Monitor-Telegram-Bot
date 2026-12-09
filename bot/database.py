"""Async Supabase persistence layer using PostgREST over aiohttp."""

from __future__ import annotations

import asyncio
import logging
from collections import OrderedDict
from typing import Any, Optional

from bot.models import BotConfig, ProcessedEvent, WatchedToken, WorkerHeartbeat, utc_now_iso

try:
    import aiohttp
except ImportError:  # pragma: no cover - allows importing in minimal test environments
    aiohttp = None  # type: ignore[assignment]

logger = logging.getLogger("bot.database")


class DatabaseError(RuntimeError):
    """Raised when a Supabase PostgREST operation fails after retries."""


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


class SupabaseDatabase:
    """Non-blocking Supabase PostgREST repository with retry & deduplication."""

    def __init__(
        self,
        supabase_url: str,
        supabase_key: str,
        timeout_seconds: float = 15.0,
        max_retries: int = 3,
    ) -> None:
        self._base_url = f"{supabase_url.rstrip('/')}/rest/v1"
        self._api_key = supabase_key
        self._timeout = timeout_seconds
        self._max_retries = max_retries
        self._session: Optional[Any] = None
        self._dedup_cache = LRUDedupCache(max_size=10_000)
        self._lock = asyncio.Lock()

    async def connect(self) -> None:
        """Initialize the shared aiohttp ClientSession."""
        if aiohttp is None:
            raise RuntimeError("aiohttp is required to connect to Supabase")
        if self._session is None or self._session.closed:
            timeout = aiohttp.ClientTimeout(total=self._timeout)
            connector = aiohttp.TCPConnector(limit=30, ttl_dns_cache=300)
            self._session = aiohttp.ClientSession(
                timeout=timeout,
                connector=connector,
                headers={
                    "apikey": self._api_key,
                    "Authorization": f"Bearer {self._api_key}",
                    "Content-Type": "application/json",
                },
            )
            logger.info("Supabase PostgREST client initialized")

    async def close(self) -> None:
        """Gracefully close HTTP connection pool."""
        if self._session is not None and not self._session.closed:
            await self._session.close()
            self._session = None

    async def _request(
        self,
        method: str,
        path: str,
        *,
        params: Optional[dict[str, str]] = None,
        json_body: Optional[Any] = None,
        extra_headers: Optional[dict[str, str]] = None,
    ) -> Any:
        if self._session is None or self._session.closed:
            await self.connect()
        assert self._session is not None

        url = f"{self._base_url}/{path.lstrip('/')}"
        headers = dict(extra_headers or {})
        last_exc: Optional[Exception] = None

        for attempt in range(1, self._max_retries + 1):
            try:
                async with self._session.request(
                    method,
                    url,
                    params=params,
                    json=json_body,
                    headers=headers,
                ) as resp:
                    text = await resp.text()
                    if resp.status in (200, 201, 204):
                        if not text:
                            return None
                        return await resp.json(content_type=None)

                    # Retry transient server/rate-limit errors
                    if resp.status in (408, 429, 500, 502, 503, 504) and attempt < self._max_retries:
                        backoff = min(0.5 * (2 ** (attempt - 1)), 5.0)
                        logger.warning(
                            "Transient Supabase HTTP error; retrying",
                            extra={"ctx": {"status": resp.status, "attempt": attempt, "path": path}},
                        )
                        await asyncio.sleep(backoff)
                        continue

                    raise DatabaseError(
                        f"Supabase {method} {path} failed with HTTP {resp.status}: {text[:300]}"
                    )
            except DatabaseError:
                raise
            except Exception as exc:
                last_exc = exc
                if attempt < self._max_retries:
                    backoff = min(0.5 * (2 ** (attempt - 1)), 5.0)
                    logger.warning(
                        "Supabase network error; retrying",
                        extra={"ctx": {"error": str(exc), "attempt": attempt, "path": path}},
                    )
                    await asyncio.sleep(backoff)
                    continue

        raise DatabaseError(f"Supabase {method} {path} failed after retries: {last_exc}")

    # -------------------------------------------------------------------------
    # Health / Connectivity check
    # -------------------------------------------------------------------------
    async def ping(self) -> bool:
        try:
            await self._request("GET", "bot_config", params={"select": "id", "limit": "1"})
            return True
        except Exception as exc:
            logger.error("Supabase ping failed", extra={"ctx": {"error": str(exc)}})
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
        """Load singleton bot_config or initialize it on first boot."""
        rows = await self._request(
            "GET",
            "bot_config",
            params={"id": "eq.1", "select": "*"},
        )
        if rows:
            return BotConfig.from_dict(rows[0])

        payload = {
            "id": 1,
            "admin_id": int(admin_id),
            "alert_chat_id": int(default_alert_chat_id),
            "default_min_usd": float(default_min_usd),
            "updated_at": utc_now_iso(),
        }
        inserted = await self._request(
            "POST",
            "bot_config",
            json_body=payload,
            extra_headers={"Prefer": "resolution=merge-duplicates,return=representation"},
        )
        return BotConfig.from_dict(inserted[0] if inserted else payload)

    async def get_bot_config(self) -> Optional[BotConfig]:
        rows = await self._request(
            "GET",
            "bot_config",
            params={"id": "eq.1", "select": "*"},
        )
        return BotConfig.from_dict(rows[0]) if rows else None

    async def update_bot_config(
        self,
        *,
        alert_chat_id: Optional[int] = None,
        default_min_usd: Optional[float] = None,
    ) -> BotConfig:
        patch: dict[str, Any] = {"updated_at": utc_now_iso()}
        if alert_chat_id is not None:
            patch["alert_chat_id"] = int(alert_chat_id)
        if default_min_usd is not None:
            patch["default_min_usd"] = float(default_min_usd)

        rows = await self._request(
            "PATCH",
            "bot_config",
            params={"id": "eq.1"},
            json_body=patch,
            extra_headers={"Prefer": "return=representation"},
        )
        if not rows:
            raise DatabaseError("bot_config singleton row (id=1) not found")
        return BotConfig.from_dict(rows[0])

    # -------------------------------------------------------------------------
    # watched_tokens
    # -------------------------------------------------------------------------
    async def list_watched_tokens(
        self,
        *,
        chain: Optional[str] = None,
        active_only: bool = False,
    ) -> list[WatchedToken]:
        params: dict[str, str] = {"select": "*", "order": "id.asc"}
        if chain:
            params["chain"] = f"eq.{chain.lower()}"
        if active_only:
            params["is_active"] = "eq.true"

        rows = await self._request("GET", "watched_tokens", params=params)
        return [WatchedToken.from_dict(r) for r in (rows or [])]

    async def get_watched_token_by_id(self, token_id: int) -> Optional[WatchedToken]:
        rows = await self._request(
            "GET",
            "watched_tokens",
            params={"id": f"eq.{int(token_id)}", "select": "*"},
        )
        return WatchedToken.from_dict(rows[0]) if rows else None

    async def get_watched_token(self, chain: str, token_address: str) -> Optional[WatchedToken]:
        rows = await self._request(
            "GET",
            "watched_tokens",
            params={
                "chain": f"eq.{chain.lower()}",
                "token_address": f"ilike.{token_address}",
                "select": "*",
            },
        )
        return WatchedToken.from_dict(rows[0]) if rows else None

    async def upsert_watched_token(self, token: WatchedToken) -> WatchedToken:
        """Insert a new watched token or update an existing (chain, token_address)."""
        payload = token.to_insert_dict()
        rows = await self._request(
            "POST",
            "watched_tokens",
            params={"on_conflict": "chain,token_address"},
            json_body=payload,
            extra_headers={"Prefer": "resolution=merge-duplicates,return=representation"},
        )
        return WatchedToken.from_dict(rows[0])

    async def update_watched_token(self, token_id: int, **fields: Any) -> Optional[WatchedToken]:
        if not fields:
            return await self.get_watched_token_by_id(token_id)
        patch = dict(fields)
        patch["updated_at"] = utc_now_iso()
        rows = await self._request(
            "PATCH",
            "watched_tokens",
            params={"id": f"eq.{int(token_id)}"},
            json_body=patch,
            extra_headers={"Prefer": "return=representation"},
        )
        return WatchedToken.from_dict(rows[0]) if rows else None

    async def update_last_checked_block(self, token_ids: list[int], block_number: int) -> None:
        """Batch-update last_checked_block for all tokens synced up to `block_number`."""
        if not token_ids:
            return
        ids_csv = ",".join(str(int(tid)) for tid in token_ids)
        await self._request(
            "PATCH",
            "watched_tokens",
            params={"id": f"in.({ids_csv})"},
            json_body={
                "last_checked_block": int(block_number),
                "updated_at": utc_now_iso(),
            },
            extra_headers={"Prefer": "return=minimal"},
        )

    async def delete_watched_token(self, token_id: int) -> bool:
        rows = await self._request(
            "DELETE",
            "watched_tokens",
            params={"id": f"eq.{int(token_id)}"},
            extra_headers={"Prefer": "return=representation"},
        )
        return bool(rows)

    # -------------------------------------------------------------------------
    # processed_events (Atomic Persistent Deduplication)
    # -------------------------------------------------------------------------
    async def is_event_processed(self, tx_hash: str, log_index: int) -> bool:
        if self._dedup_cache.contains(tx_hash, log_index):
            return True
        rows = await self._request(
            "GET",
            "processed_events",
            params={
                "tx_hash": f"eq.{tx_hash.lower()}",
                "log_index": f"eq.{int(log_index)}",
                "select": "id",
                "limit": "1",
            },
        )
        exists = bool(rows)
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

        async with self._lock:
            if self._dedup_cache.contains(event.tx_hash, event.log_index):
                return False

            rows = await self._request(
                "POST",
                "processed_events",
                params={"on_conflict": "tx_hash,log_index"},
                json_body=event.to_insert_dict(),
                extra_headers={"Prefer": "resolution=ignore-duplicates,return=representation"},
            )
            self._dedup_cache.add(event.tx_hash, event.log_index)
            return bool(rows)

    async def mark_event_alert_sent(self, tx_hash: str, log_index: int, alert_sent: bool = True) -> None:
        await self._request(
            "PATCH",
            "processed_events",
            params={
                "tx_hash": f"eq.{tx_hash.lower()}",
                "log_index": f"eq.{int(log_index)}",
            },
            json_body={"alert_sent": bool(alert_sent)},
            extra_headers={"Prefer": "return=minimal"},
        )

    async def count_recent_alerts(self) -> int:
        rows = await self._request(
            "GET",
            "processed_events",
            params={"alert_sent": "eq.true", "select": "id", "limit": "1000"},
        )
        return len(rows or [])

    # -------------------------------------------------------------------------
    # worker_heartbeats
    # -------------------------------------------------------------------------
    async def upsert_worker_heartbeat(self, hb: WorkerHeartbeat) -> None:
        await self._request(
            "POST",
            "worker_heartbeats",
            params={"on_conflict": "worker_name"},
            json_body=hb.to_dict(),
            extra_headers={"Prefer": "resolution=merge-duplicates,return=minimal"},
        )

    async def list_worker_heartbeats(self) -> list[WorkerHeartbeat]:
        rows = await self._request(
            "GET",
            "worker_heartbeats",
            params={"select": "*", "order": "worker_name.asc"},
        )
        result: list[WorkerHeartbeat] = []
        for r in rows or []:
            result.append(
                WorkerHeartbeat(
                    worker_name=str(r["worker_name"]),
                    status=str(r.get("status", "unknown")),
                    last_heartbeat=str(r.get("last_heartbeat", "")),
                    restart_count=int(r.get("restart_count", 0)),
                    last_error=r.get("last_error"),
                )
            )
        return result


class InMemoryDatabase:
    """In-memory drop-in repository used for unit tests and dry-run verification."""

    def __init__(self, admin_id: int = 1, alert_chat_id: int = 1, default_min_usd: float = 1000.0) -> None:
        self._config = BotConfig(
            id=1,
            admin_id=admin_id,
            alert_chat_id=alert_chat_id,
            default_min_usd=default_min_usd,
            updated_at=utc_now_iso(),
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
        self._config.updated_at = utc_now_iso()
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
            if tok.chain.lower() == chain.lower() and tok.token_address.lower() == token_address.lower():
                return tok
        return None

    async def upsert_watched_token(self, token: WatchedToken) -> WatchedToken:
        existing = await self.get_watched_token(token.chain, token.token_address)
        if existing and existing.id is not None:
            token.id = existing.id
            token.created_at = existing.created_at
            token.updated_at = utc_now_iso()
            self._tokens[existing.id] = token
            return token

        token.id = self._next_token_id
        self._next_token_id += 1
        now = utc_now_iso()
        token.created_at = now
        token.updated_at = now
        self._tokens[token.id] = token
        return token

    async def update_watched_token(self, token_id: int, **fields: Any) -> Optional[WatchedToken]:
        tok = self._tokens.get(int(token_id))
        if not tok:
            return None
        for key, value in fields.items():
            if hasattr(tok, key):
                setattr(tok, key, value)
        tok.updated_at = utc_now_iso()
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

    async def mark_event_alert_sent(self, tx_hash: str, log_index: int, alert_sent: bool = True) -> None:
        key = (tx_hash.lower(), int(log_index))
        if key in self._events:
            self._events[key].alert_sent = bool(alert_sent)

    async def count_recent_alerts(self) -> int:
        return sum(1 for e in self._events.values() if e.alert_sent)

    async def upsert_worker_heartbeat(self, hb: WorkerHeartbeat) -> None:
        self._heartbeats[hb.worker_name] = hb

    async def list_worker_heartbeats(self) -> list[WorkerHeartbeat]:
        return sorted(self._heartbeats.values(), key=lambda h: h.worker_name)

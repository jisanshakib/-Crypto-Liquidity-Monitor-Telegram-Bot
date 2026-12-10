"""High-accuracy multi-chain EVM liquidity monitor with WS fast path and polling fallback."""

from __future__ import annotations

import asyncio
import json
import logging
import random
import re
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from decimal import Decimal
from typing import Any, Awaitable, Callable, Optional

from bot.abis import (
    SELECTOR_AGGREGATOR_DECIMALS,
    SELECTOR_DECIMALS,
    SELECTOR_GET_PAIR,
    SELECTOR_GET_RESERVES,
    SELECTOR_LATEST_ROUND_DATA,
    SELECTOR_NAME,
    SELECTOR_SYMBOL,
    SELECTOR_TOKEN0,
    SELECTOR_TOKEN1,
    TOPIC_MINT_V2,
    TOPIC_PAIR_CREATED,
    TOPIC_TRANSFER,
    ZERO_ADDRESS,
)
from bot.cache import TTLCache
from bot.models import (
    ChainConfig,
    DiscoveredPair,
    LiquidityAlert,
    LiquiditySnapshot,
    ProcessedEvent,
    TokenMetadata,
    TrackedAsset,
    WalletAlert,
    WalletEvent,
    WalletTransferRecord,
    WalletWindowReport,
    WatchedToken,
    WatchedWallet,
    utc_now_iso,
)
from bot.price_engine import (
    PriceEngine,
    calculate_added_liquidity_usd,
    calculate_pool_liquidity_usd,
    meets_usd_threshold,
    raw_to_human,
    to_decimal,
)

try:
    import aiohttp
except ImportError:  # pragma: no cover
    aiohttp = None  # type: ignore[assignment]

try:
    import websockets
except ImportError:  # pragma: no cover
    websockets = None  # type: ignore[assignment]

try:
    from eth_utils import to_checksum_address as _eth_checksum
except ImportError:  # pragma: no cover
    _eth_checksum = None

logger = logging.getLogger("bot.web3_monitor")

AlertCallback = Callable[[LiquidityAlert], Awaitable[bool]]
WalletAlertCallback = Callable[[WalletAlert], Awaitable[bool]]
HeartbeatCallback = Callable[[str, Optional[str]], None]

_HEX_ADDR_RE = re.compile(r"^0x[a-fA-F0-9]{40}$")


# =============================================================================
# Address & ABI Encoding / Decoding Utilities
# =============================================================================


def is_valid_evm_address(address: str) -> bool:
    return bool(address and _HEX_ADDR_RE.match(address.strip()))


def normalize_address(address: str) -> str:
    """Validate and normalize an EVM address (EIP-55 checksummed when eth_utils is installed)."""
    cleaned = address.strip()
    if not is_valid_evm_address(cleaned):
        raise ValueError(f"Invalid EVM address: {address!r}")
    if _eth_checksum is not None:
        return _eth_checksum(cleaned)
    return "0x" + cleaned[2:].lower()


def encode_address_word(address: str) -> str:
    """Encode an EVM address as a 32-byte (64 hex chars) ABI word."""
    cleaned = address.strip().lower().removeprefix("0x")
    return cleaned.rjust(64, "0")


def encode_get_pair_calldata(token_a: str, token_b: str) -> str:
    return SELECTOR_GET_PAIR + encode_address_word(token_a) + encode_address_word(token_b)


def decode_address_word(hex_data: str) -> str:
    raw = (hex_data or "").removeprefix("0x")
    if len(raw) < 40:
        return ZERO_ADDRESS
    addr = "0x" + raw[-40:]
    return normalize_address(addr)


def decode_uint256(hex_data: str) -> int:
    raw = (hex_data or "").removeprefix("0x")
    if not raw:
        return 0
    return int(raw[:64], 16)


def decode_int256(word_hex: str) -> int:
    val = int(word_hex, 16)
    if val >= (1 << 255):
        val -= 1 << 256
    return val


def decode_abi_string_or_bytes32(hex_data: str) -> str:
    """Decode ERC-20 string return value, with fallback for legacy bytes32 symbols/names."""
    raw = (hex_data or "").removeprefix("0x")
    if not raw:
        return ""
    try:
        data = bytes.fromhex(raw)
    except ValueError:
        return ""

    # Standard dynamic ABI string: [offset (32B)][length (32B)][utf-8 bytes...]
    if len(data) >= 64:
        offset = int.from_bytes(data[0:32], "big")
        if offset == 32 and len(data) >= 64:
            length = int.from_bytes(data[32:64], "big")
            if 0 <= length <= len(data) - 64:
                return data[64 : 64 + length].decode("utf-8", errors="ignore").strip("\x00 ").strip()

    # Legacy fixed bytes32 string (e.g., MKR, older ERC-20 contracts)
    return data[:32].rstrip(b"\x00").decode("utf-8", errors="ignore").strip()


def decode_get_reserves(hex_data: str) -> tuple[int, int, int]:
    """Decode UniswapV2Pair.getReserves() -> (reserve0, reserve1, blockTimestampLast)."""
    raw = (hex_data or "").removeprefix("0x")
    if len(raw) < 192:
        raise ValueError(f"Malformed getReserves response length: {len(raw)}")
    reserve0 = int(raw[0:64], 16)
    reserve1 = int(raw[64:128], 16)
    ts = int(raw[128:192], 16)
    return reserve0, reserve1, ts


def decode_latest_round_data(hex_data: str) -> tuple[int, int, int, int, int]:
    """Decode Chainlink latestRoundData() -> (roundId, answer, startedAt, updatedAt, answeredInRound)."""
    raw = (hex_data or "").removeprefix("0x")
    if len(raw) < 320:
        raise ValueError("Malformed latestRoundData response")
    round_id = int(raw[0:64], 16)
    answer = decode_int256(raw[64:128])
    started_at = int(raw[128:192], 16)
    updated_at = int(raw[192:256], 16)
    answered_in_round = int(raw[256:320], 16)
    return round_id, answer, started_at, updated_at, answered_in_round


def decode_pair_created_log(log: dict[str, Any]) -> tuple[str, str, str]:
    """Decode PairCreated(token0, token1, pair, uint) log -> (token0, token1, pair)."""
    topics = log.get("topics") or []
    if len(topics) < 3:
        raise ValueError("PairCreated log missing indexed token topics")
    token0 = decode_address_word(topics[1])
    token1 = decode_address_word(topics[2])
    raw_data = str(log.get("data") or "").removeprefix("0x")
    if len(raw_data) < 64:
        raise ValueError("PairCreated log data too short")
    pair = decode_address_word(raw_data[0:64])
    return token0, token1, pair


def decode_mint_log(log: dict[str, Any]) -> tuple[str, int, int]:
    """Decode UniswapV2 Mint(sender, amount0, amount1) log -> (sender, amount0, amount1)."""
    topics = log.get("topics") or []
    sender = decode_address_word(topics[1]) if len(topics) > 1 else ZERO_ADDRESS
    raw_data = str(log.get("data") or "").removeprefix("0x")
    if len(raw_data) < 128:
        raise ValueError("Mint log data too short")
    amount0 = int(raw_data[0:64], 16)
    amount1 = int(raw_data[64:128], 16)
    return sender, amount0, amount1


def decode_transfer_log(log: dict[str, Any]) -> tuple[str, str, int]:
    """Decode ERC-20 Transfer(from, to, value) log -> (from_addr, to_addr, raw_value)."""
    topics = log.get("topics") or []
    if len(topics) < 3:
        raise ValueError("ERC-20 Transfer log missing indexed from/to topics")
    from_addr = decode_address_word(topics[1])
    to_addr = decode_address_word(topics[2])
    raw_value = decode_uint256(str(log.get("data") or "0x0"))
    return from_addr, to_addr, raw_value


def encode_topic_address(address: str) -> str:
    """Encode an EVM address as a 0x-prefixed 32-byte log topic."""
    return "0x" + encode_address_word(address)


def parse_hex_int(value: Any) -> int:
    if isinstance(value, int):
        return value
    if isinstance(value, str):
        return int(value, 16) if value.startswith("0x") else int(value)
    return 0


# =============================================================================
# RPC Failover Pool
# =============================================================================


class RPCError(RuntimeError):
    """Raised when an RPC endpoint returns a JSON-RPC or transport error."""

    def __init__(self, message: str, code: Optional[int] = None, retryable: bool = True) -> None:
        super().__init__(message)
        self.code = code
        self.retryable = retryable


@dataclass
class _EndpointState:
    url: str
    failure_count: int = 0
    consecutive_failures: int = 0
    cooldown_until: float = 0.0
    total_requests: int = 0
    last_error: Optional[str] = None
    last_latency_ms: float = 0.0
    ema_latency_ms: float = 0.0
    circuit_open_count: int = 0

    def is_available(self, now: float) -> bool:
        return now >= self.cooldown_until

    def circuit_state(self, now: float) -> str:
        if now < self.cooldown_until:
            return "open"
        if self.consecutive_failures > 0:
            return "half_open"
        return "closed"

    def rank_score(self) -> float:
        """Lower score is better: prioritizes fastest healthy endpoints via EMA latency."""
        base = self.ema_latency_ms if self.ema_latency_ms > 0 else 250.0
        # Penalize endpoints with recent failures or slow latency (>2.5s)
        slow_penalty = 5000.0 if base > 2500.0 else 0.0
        return base + slow_penalty + (self.consecutive_failures * 1000.0)


class RPCFailoverPool:
    """Multi-endpoint HTTP RPC pool with circuit breaker, latency ranking, and 429 jitter backoff."""

    def __init__(
        self,
        chain_key: str,
        rpc_urls: list[str],
        timeout_seconds: float = 12.0,
        cooldown_seconds: float = 35.0,
        slow_threshold_ms: float = 4000.0,
    ) -> None:
        self.chain_key = chain_key
        self._endpoints = [_EndpointState(url=u) for u in rpc_urls if u]
        self._timeout = timeout_seconds
        self._cooldown = max(30.0, float(cooldown_seconds))
        self._slow_threshold_ms = float(slow_threshold_ms)
        self._cursor = 0
        self._req_id = 0
        self._session: Optional[Any] = None

    async def start(self) -> None:
        if aiohttp is not None and (self._session is None or self._session.closed):
            timeout = aiohttp.ClientTimeout(total=self._timeout)
            connector = aiohttp.TCPConnector(limit=40, ttl_dns_cache=300)
            self._session = aiohttp.ClientSession(
                timeout=timeout,
                connector=connector,
                headers={"Content-Type": "application/json"},
            )

    async def close(self) -> None:
        if self._session is not None and not self._session.closed:
            await self._session.close()
            self._session = None

    def _ordered_candidates(self) -> list[_EndpointState]:
        """Rank healthy endpoints fastest-first (EMA latency); append cooling endpoints last."""
        if not self._endpoints:
            return []
        now = time.monotonic()
        healthy = sorted(
            [ep for ep in self._endpoints if ep.is_available(now)],
            key=lambda e: e.rank_score(),
        )
        cooling = sorted(
            [ep for ep in self._endpoints if not ep.is_available(now)],
            key=lambda e: e.cooldown_until,
        )
        return healthy + cooling

    def _mark_failure(self, ep: _EndpointState, error_msg: str, *, is_rate_limit: bool = False) -> None:
        ep.failure_count += 1
        ep.consecutive_failures += 1
        ep.last_error = error_msg[:200]
        # Circuit breaker: cool down failing / rate-limited endpoint 30s-60s+ with jitter
        base = min(self._cooldown * (2 ** min(ep.consecutive_failures - 1, 2)), 120.0)
        if is_rate_limit:
            base = max(base, 45.0)
        jitter = random.uniform(0.0, 8.0)
        ep.cooldown_until = time.monotonic() + base + jitter
        ep.circuit_open_count += 1

    def _mark_success(self, ep: _EndpointState, latency_ms: float) -> None:
        ep.consecutive_failures = 0
        ep.cooldown_until = 0.0
        ep.last_error = None
        ep.last_latency_ms = round(latency_ms, 1)
        if ep.ema_latency_ms <= 0:
            ep.ema_latency_ms = ep.last_latency_ms
        else:
            ep.ema_latency_ms = round(0.7 * ep.ema_latency_ms + 0.3 * ep.last_latency_ms, 1)
        # Soft cooldown for chronically sluggish endpoints if faster peers exist
        if ep.ema_latency_ms > self._slow_threshold_ms and len(self._endpoints) > 1:
            ep.cooldown_until = time.monotonic() + 30.0

    async def rpc_call(
        self,
        method: str,
        params: list[Any],
        *,
        timeout_seconds: Optional[float] = None,
    ) -> Any:
        """Execute JSON-RPC call using fastest healthy endpoint with 429 jitter backoff & failover."""
        if not self._endpoints:
            raise RPCError(f"No HTTP RPC URLs configured for chain '{self.chain_key}'", retryable=False)
        if aiohttp is None:
            raise RPCError("aiohttp is required for HTTP RPC calls", retryable=False)
        if self._session is None or self._session.closed:
            await self.start()
        assert self._session is not None

        eff_timeout = float(timeout_seconds) if timeout_seconds is not None else self._timeout
        req_timeout = (
            aiohttp.ClientTimeout(total=eff_timeout) if timeout_seconds is not None else None
        )

        candidates = self._ordered_candidates()
        last_error: Optional[Exception] = None
        rate_limit_hits = 0

        for ep in candidates:
            self._req_id += 1
            payload = {
                "jsonrpc": "2.0",
                "id": self._req_id,
                "method": method,
                "params": params,
            }
            ep.total_requests += 1
            started = time.monotonic()
            try:
                post_kwargs: dict[str, Any] = {"json": payload}
                if req_timeout is not None:
                    post_kwargs["timeout"] = req_timeout
                async with self._session.post(ep.url, **post_kwargs) as resp:
                    latency_ms = (time.monotonic() - started) * 1000.0
                    if resp.status == 429:
                        rate_limit_hits += 1
                        self._mark_failure(ep, "HTTP 429 rate limited", is_rate_limit=True)
                        last_error = RPCError(f"Rate limited on {ep.url}", code=429)
                        if rate_limit_hits < len(candidates):
                            await asyncio.sleep(min(0.4 * rate_limit_hits, 2.0) + random.uniform(0.05, 0.25))
                        continue
                    if resp.status >= 500:
                        self._mark_failure(ep, f"HTTP {resp.status}")
                        last_error = RPCError(f"HTTP {resp.status} on {ep.url}", code=resp.status)
                        continue
                    if resp.status != 200:
                        body = await resp.text()
                        self._mark_failure(ep, f"HTTP {resp.status}: {body[:120]}")
                        last_error = RPCError(f"HTTP {resp.status} on {ep.url}: {body[:120]}")
                        continue

                    data = await resp.json(content_type=None)
                    if isinstance(data, dict) and "error" in data and data["error"] is not None:
                        err_obj = data["error"]
                        err_code = err_obj.get("code") if isinstance(err_obj, dict) else None
                        err_msg = (
                            err_obj.get("message", str(err_obj))
                            if isinstance(err_obj, dict)
                            else str(err_obj)
                        )
                        lowered = err_msg.lower()
                        if "revert" in lowered or "execution reverted" in lowered:
                            self._mark_success(ep, latency_ms)
                            raise RPCError(err_msg, code=err_code, retryable=False)
                        if method == "eth_getLogs" and any(
                            k in lowered
                            for k in (
                                "range",
                                "limit",
                                "too many",
                                "exceed",
                                "maximum",
                                "max block",
                                "more than",
                                "response size",
                                "block interval",
                                "log response",
                            )
                        ):
                            # Propagate immediately so _fetch_log_chunk_recursive splits the block span
                            raise RPCError(err_msg, code=err_code, retryable=False)

                        self._mark_failure(ep, f"RPC {err_code}: {err_msg}")
                        last_error = RPCError(err_msg, code=err_code)
                        continue

                    self._mark_success(ep, latency_ms)
                    self._cursor = self._endpoints.index(ep)
                    return data.get("result")

            except RPCError as exc:
                if not exc.retryable:
                    raise
                last_error = exc
                continue
            except asyncio.TimeoutError:
                err_msg = f"HTTP timeout ({eff_timeout:.1f}s) on {ep.url}"
                self._mark_failure(ep, err_msg)
                last_error = RPCError(err_msg)
                logger.debug(
                    "RPC endpoint timed out; failing over",
                    extra={"ctx": {"chain": self.chain_key, "url": ep.url, "timeout_s": eff_timeout}},
                )
                continue
            except Exception as exc:
                self._mark_failure(ep, str(exc))
                last_error = exc
                logger.debug(
                    "RPC endpoint failed; failing over",
                    extra={"ctx": {"chain": self.chain_key, "url": ep.url, "error": str(exc)}},
                )
                continue

        raise RPCError(
            f"All HTTP RPC endpoints failed for {self.chain_key} ({method}): {last_error}"
        )

    def get_health_summary(self) -> list[dict[str, Any]]:
        now = time.monotonic()
        return [
            {
                "url": ep.url,
                "healthy": ep.is_available(now),
                "circuit_state": ep.circuit_state(now),
                "cooldown_remaining_s": round(max(0.0, ep.cooldown_until - now), 1),
                "total_requests": ep.total_requests,
                "failure_count": ep.failure_count,
                "ema_latency_ms": ep.ema_latency_ms,
                "last_latency_ms": ep.last_latency_ms,
                "last_error": ep.last_error,
            }
            for ep in self._endpoints
        ]


# =============================================================================
# Web3 Liquidity Monitor
# =============================================================================


@dataclass
class _PairInfoCache:
    token0: str
    token1: str
    quote_address: str
    quote_symbol: str
    quote_decimals: int
    watched_is_token0: bool


class Web3LiquidityMonitor:
    """Multi-chain DEX liquidity detector, live reserve fetcher, and WS/polling engine."""

    def __init__(
        self,
        *,
        chains: dict[str, ChainConfig],
        db: Any,
        price_engine: PriceEngine,
        alert_callback: AlertCallback,
        wallet_alert_callback: Optional[WalletAlertCallback] = None,
        poll_interval_seconds: float = 8.0,
        ws_ping_interval_seconds: float = 20.0,
        ws_ping_timeout_seconds: float = 15.0,
        rpc_timeout_seconds: float = 12.0,
        rpc_cooldown_seconds: float = 30.0,
        max_catchup_blocks: int = 2000,
        confirmation_blocks: int = 0,
        reserve_delta_fallback_enabled: bool = True,
    ) -> None:
        self._chains = chains
        self._db = db
        self._price_engine = price_engine
        self._alert_callback = alert_callback
        self._wallet_alert_callback = wallet_alert_callback
        self._poll_interval = poll_interval_seconds
        self._ws_ping_interval = ws_ping_interval_seconds
        self._ws_ping_timeout = ws_ping_timeout_seconds
        self._max_catchup_blocks = max_catchup_blocks
        self._confirmation_blocks = max(0, int(confirmation_blocks))
        self._reserve_delta_fallback = reserve_delta_fallback_enabled

        self._rpc_pools: dict[str, RPCFailoverPool] = {
            key: RPCFailoverPool(
                chain_key=key,
                rpc_urls=cfg.rpc_urls,
                timeout_seconds=rpc_timeout_seconds,
                cooldown_seconds=rpc_cooldown_seconds,
            )
            for key, cfg in chains.items()
        }
        self._ws_cursors: dict[str, int] = {key: 0 for key in chains}
        self._ws_states: dict[str, list[_EndpointState]] = {
            key: [_EndpointState(url=u) for u in cfg.ws_urls if u]
            for key, cfg in chains.items()
        }
        self._watchlist_events: dict[str, asyncio.Event] = {
            key: asyncio.Event() for key in chains
        }
        # Bounded TTL caches prevent unbounded memory growth over 24/7 execution
        self._pair_info_cache: TTLCache[tuple[str, str], _PairInfoCache] = TTLCache(
            max_size=2000, ttl_seconds=21_600.0
        )
        self._token_meta_cache: TTLCache[tuple[str, str], TokenMetadata] = TTLCache(
            max_size=2000, ttl_seconds=21_600.0
        )
        self._pair_discovery_cache: TTLCache[tuple[str, str], list[DiscoveredPair]] = TTLCache(
            max_size=1000, ttl_seconds=300.0
        )
        self._block_ts_cache: TTLCache[tuple[str, int], int] = TTLCache(
            max_size=2000, ttl_seconds=3600.0
        )
        self._window_backfill_cache: TTLCache[tuple[str, str, str], tuple[int, int]] = TTLCache(
            max_size=500, ttl_seconds=300.0
        )
        self._active_watch_cache: TTLCache[
            str, tuple[list[WatchedToken], list[WatchedWallet]]
        ] = TTLCache(max_size=32, ttl_seconds=15.0)

        self._last_known_quote_reserves: dict[tuple[str, str], Decimal] = {}
        self._recent_mint_blocks: dict[tuple[str, str], int] = {}
        self._last_known_native_balances: dict[tuple[str, str], int] = {}
        self._last_bot_config: Optional[Any] = None

        # Register Chainlink on-chain oracle callback in PriceEngine
        self._price_engine.set_onchain_oracle(self.fetch_chainlink_price)

    def set_wallet_alert_callback(self, cb: WalletAlertCallback) -> None:
        self._wallet_alert_callback = cb

    async def start(self) -> None:
        for pool in self._rpc_pools.values():
            await pool.start()

    async def close(self) -> None:
        for pool in self._rpc_pools.values():
            await pool.close()

    def notify_watchlist_changed(self, chain_key: Optional[str] = None) -> None:
        """Invalidate watch caches and signal WebSocket listeners to update subscriptions."""
        if chain_key and chain_key.lower() in self._watchlist_events:
            ck = chain_key.lower()
            self._active_watch_cache.invalidate(ck)
            self._watchlist_events[ck].set()
        else:
            self._active_watch_cache.clear()
            for ev in self._watchlist_events.values():
                ev.set()

    async def _get_active_watch_state(
        self, chain_key: str, *, force_refresh: bool = False
    ) -> tuple[list[WatchedToken], list[WatchedWallet]]:
        """Load active watched tokens & wallets with short TTL cache (invalidated on admin edits)."""
        ck = chain_key.lower()
        if not force_refresh:
            cached = self._active_watch_cache.get(ck)
            if cached is not None:
                return cached
        watched, wallets = await asyncio.gather(
            self._db.list_watched_tokens(chain=ck, active_only=True),
            self._db.list_watched_wallets(chain=ck, active_only=True),
        )
        return self._active_watch_cache.set(ck, (watched, wallets))

    def get_rpc_health(self) -> dict[str, list[dict[str, Any]]]:
        return {k: pool.get_health_summary() for k, pool in self._rpc_pools.items()}

    def get_ws_health(self) -> dict[str, list[dict[str, Any]]]:
        now = time.monotonic()
        summary: dict[str, list[dict[str, Any]]] = {}
        for ck, states in self._ws_states.items():
            summary[ck] = [
                {
                    "url": st.url,
                    "healthy": st.is_available(now),
                    "circuit_state": st.circuit_state(now),
                    "failure_count": st.failure_count,
                    "last_error": st.last_error,
                }
                for st in states
            ]
        return summary

    # -------------------------------------------------------------------------
    # Low-Level EVM RPC Helpers
    # -------------------------------------------------------------------------
    async def _eth_call(self, chain_key: str, to_address: str, calldata: str) -> str:
        pool = self._rpc_pools[chain_key.lower()]
        result = await pool.rpc_call("eth_call", [{"to": to_address, "data": calldata}, "latest"])
        return str(result or "0x")

    async def get_latest_block(self, chain_key: str) -> int:
        pool = self._rpc_pools[chain_key.lower()]
        result = await pool.rpc_call("eth_blockNumber", [])
        return parse_hex_int(result)

    async def get_native_balance(self, chain_key: str, address: str) -> int:
        """Fetch raw wei native coin balance via eth_getBalance."""
        pool = self._rpc_pools[chain_key.lower()]
        result = await pool.rpc_call("eth_getBalance", [normalize_address(address), "latest"])
        return parse_hex_int(result)

    async def get_block_timestamp(self, chain_key: str, block_number: int) -> int:
        """Fetch UNIX timestamp (seconds) of a specific block with TTL caching."""
        ck = chain_key.lower()
        blk_num = max(0, int(block_number))
        cache_key = (ck, blk_num)
        cached = self._block_ts_cache.get(cache_key)
        if cached is not None:
            return cached

        pool = self._rpc_pools[ck]
        blk = await pool.rpc_call("eth_getBlockByNumber", [hex(blk_num), False])
        if isinstance(blk, dict) and blk.get("timestamp") is not None:
            ts = parse_hex_int(blk["timestamp"])
            return self._block_ts_cache.set(cache_key, ts)
        return int(time.time())

    async def resolve_chain_assets(self, chain_key: str) -> dict[str, TrackedAsset]:
        """Return all tracked assets for `chain_key`: inbuilt Native + Stablecoins + env extra + watched_tokens."""
        chain = self._chains[chain_key.lower()]
        assets: dict[str, TrackedAsset] = dict(chain.builtin_tokens)

        # Merge any watched ERC-20 tokens on this chain as selectable targets
        try:
            watched_tokens = await self._db.list_watched_tokens(chain=chain.key)
            for tok in watched_tokens:
                addr_l = tok.token_address.lower()
                if addr_l not in assets:
                    assets[addr_l] = TrackedAsset(
                        key=addr_l,
                        symbol=tok.symbol,
                        name=tok.name,
                        decimals=tok.decimals,
                        address=tok.token_address,
                        is_native=False,
                        is_stablecoin=addr_l in chain.stablecoins,
                    )
        except Exception:
            pass

        return assets

    async def _get_block_timestamp_iso(self, chain_key: str, block_number: int) -> str:
        """Resolve accurate UTC ISO-8601 timestamp for `block_number` using cached block lookups.

        Falls back to current UTC only if `block_number <= 0` or the RPC lookup fails/times out.
        """
        if block_number > 0:
            try:
                ts = await asyncio.wait_for(
                    self.get_block_timestamp(chain_key, block_number),
                    timeout=3.0,
                )
                if ts > 0:
                    return datetime.fromtimestamp(ts, tz=timezone.utc).isoformat()
            except Exception as exc:
                logger.debug(
                    "Block timestamp lookup failed; falling back to current UTC",
                    extra={
                        "ctx": {
                            "chain": chain_key,
                            "block": block_number,
                            "error": str(exc),
                        }
                    },
                )
        return utc_now_iso()

    def _resolve_target_token_spec(
        self, chain: ChainConfig, target_tokens: Optional[list[str]]
    ) -> tuple[bool, bool, set[str]]:
        """Normalize a wallet's `target_tokens` into `(allow_all, include_native, allowed_erc20_addrs)`.

        - `target_tokens is None`: returns `(True, True, set())` (unrestricted ad-hoc mode).
        - Empty list `[]`: returns `(False, False, set())` — never silently widens to `"ALL"`.
        - Explicit `"ALL"`: returns `(True, True, set())`.
        - Otherwise strictly matches `"NATIVE"` / `chain.native_symbol`, normalized EVM addresses,
          and built-in/stablecoin token symbols for `chain`.
        """
        if target_tokens is None:
            return True, True, set()
        if not target_tokens:
            return False, False, set()

        include_native = False
        allowed_erc20: set[str] = set()
        native_sym_up = chain.native_symbol.upper()

        for raw in target_tokens:
            s = str(raw).strip()
            if not s:
                continue
            up = s.upper()
            if up == "ALL":
                return True, True, set()
            if up == "NATIVE" or up == native_sym_up:
                include_native = True
                continue
            if is_valid_evm_address(s):
                allowed_erc20.add(s.lower())
                continue
            # Resolve symbol (e.g. "USDT", "USDC", "DAI") against chain's built-in assets & stablecoins
            for asset in chain.builtin_tokens.values():
                if asset.symbol.upper() == up:
                    if asset.is_native:
                        include_native = True
                    elif asset.address:
                        allowed_erc20.add(asset.address.lower())
            for addr_l, (sym, _) in chain.stablecoins.items():
                if sym.upper() == up:
                    allowed_erc20.add(addr_l.lower())

        return False, include_native, allowed_erc20

    async def resolve_wallet_target_assets(
        self, chain_key: str, target_tokens: list[str]
    ) -> list[TrackedAsset]:
        """Resolve a wallet's `target_tokens` list (`['ALL']` or specific keys/addresses/symbols) into TrackedAssets."""
        chain = self._chains[chain_key.lower()]
        assets = await self.resolve_chain_assets(chain.key)
        allow_all, include_native, allowed_erc20 = self._resolve_target_token_spec(
            chain, target_tokens
        )
        if allow_all:
            return list(assets.values())

        # Also resolve any custom watched-token symbols present in `assets`
        for raw in target_tokens:
            s = str(raw).strip()
            up = s.upper()
            if up and up not in ("ALL", "NATIVE") and not is_valid_evm_address(s):
                for asset in assets.values():
                    if asset.symbol.upper() == up:
                        if asset.is_native:
                            include_native = True
                        elif asset.address:
                            allowed_erc20.add(asset.address.lower())

        selected: list[TrackedAsset] = []
        if include_native and "NATIVE" in assets:
            selected.append(assets["NATIVE"])

        for addr_l in sorted(allowed_erc20):
            if addr_l in assets:
                selected.append(assets[addr_l])
            elif is_valid_evm_address(addr_l):
                meta = await self.fetch_token_metadata(chain.key, addr_l)
                selected.append(
                    TrackedAsset(
                        key=addr_l,
                        symbol=meta.symbol,
                        name=meta.name,
                        decimals=meta.decimals,
                        address=meta.address,
                        is_native=False,
                        is_stablecoin=addr_l in chain.stablecoins,
                    )
                )
        return selected

    async def fetch_chainlink_price(self, chain_key: str, feed_address: str) -> Optional[Decimal]:
        """Read USD price directly from an on-chain Chainlink AggregatorV3 feed."""
        try:
            dec_hex, round_hex = await asyncio.gather(
                self._eth_call(chain_key, feed_address, SELECTOR_AGGREGATOR_DECIMALS),
                self._eth_call(chain_key, feed_address, SELECTOR_LATEST_ROUND_DATA),
            )
            decimals = decode_uint256(dec_hex)
            _, answer, _, _, _ = decode_latest_round_data(round_hex)
            if answer <= 0:
                return None
            return Decimal(answer) / (Decimal(10) ** decimals)
        except Exception as exc:
            logger.debug(
                "Chainlink eth_call failed",
                extra={"ctx": {"chain": chain_key, "feed": feed_address, "error": str(exc)}},
            )
            return None

    # -------------------------------------------------------------------------
    # Token Metadata & Pair Auto-Discovery
    # -------------------------------------------------------------------------
    async def fetch_token_metadata(self, chain_key: str, token_address: str) -> TokenMetadata:
        """Fetch ERC-20 symbol, name, and decimals with TTL caching and graceful fallbacks."""
        chain_key = chain_key.lower()
        norm_addr = normalize_address(token_address)
        cache_key = (chain_key, norm_addr.lower())
        cached = self._token_meta_cache.get(cache_key)
        if cached is not None:
            return cached

        async def _safe_call(selector: str) -> str:
            try:
                return await self._eth_call(chain_key, norm_addr, selector)
            except Exception:
                return "0x"

        sym_hex, name_hex, dec_hex = await asyncio.gather(
            _safe_call(SELECTOR_SYMBOL),
            _safe_call(SELECTOR_NAME),
            _safe_call(SELECTOR_DECIMALS),
        )
        symbol = decode_abi_string_or_bytes32(sym_hex) or f"TKN-{norm_addr[2:6].upper()}"
        name = decode_abi_string_or_bytes32(name_hex) or symbol
        decimals = decode_uint256(dec_hex)
        if decimals <= 0 or decimals > 36:
            decimals = 18

        meta = TokenMetadata(address=norm_addr, symbol=symbol, name=name, decimals=decimals)
        return self._token_meta_cache.set(cache_key, meta)

    async def _resolve_quote_info(self, chain: ChainConfig, quote_address: str) -> tuple[str, int]:
        q_lower = quote_address.lower()
        if q_lower == chain.wrapped_native.lower():
            return f"W{chain.native_symbol}", 18
        if q_lower in chain.stablecoins:
            return chain.stablecoins[q_lower]
        meta = await self.fetch_token_metadata(chain.key, quote_address)
        return meta.symbol, meta.decimals

    async def _get_pair_info(
        self, chain: ChainConfig, pair_address: str, watched_token_address: str
    ) -> _PairInfoCache:
        cache_key = (chain.key, f"{pair_address.lower()}:{watched_token_address.lower()}")
        cached = self._pair_info_cache.get(cache_key)
        if cached is not None:
            return cached

        t0_hex, t1_hex = await asyncio.gather(
            self._eth_call(chain.key, pair_address, SELECTOR_TOKEN0),
            self._eth_call(chain.key, pair_address, SELECTOR_TOKEN1),
        )
        token0 = decode_address_word(t0_hex)
        token1 = decode_address_word(t1_hex)
        watched_lower = watched_token_address.lower()
        watched_is_t0 = token0.lower() == watched_lower
        quote_addr = token1 if watched_is_t0 else token0
        quote_symbol, quote_decimals = await self._resolve_quote_info(chain, quote_addr)

        info = _PairInfoCache(
            token0=token0,
            token1=token1,
            quote_address=quote_addr,
            quote_symbol=quote_symbol,
            quote_decimals=quote_decimals,
            watched_is_token0=watched_is_t0,
        )
        return self._pair_info_cache.set(cache_key, info)

    async def discover_pairs_for_token(
        self, chain_key: str, token_address: str, *, force_refresh: bool = False
    ) -> list[DiscoveredPair]:
        """Scan configured DEX factories on `chain_key` with bounded concurrency and TTL caching."""
        chain = self._chains[chain_key.lower()]
        norm_token = normalize_address(token_address)
        cache_key = (chain.key, norm_token.lower())
        if not force_refresh:
            cached = self._pair_discovery_cache.get(cache_key)
            if cached is not None:
                return list(cached)

        token_meta = await self.fetch_token_metadata(chain.key, norm_token)

        discovered: list[DiscoveredPair] = []
        seen_pairs: set[str] = set()
        probe_sem = asyncio.Semaphore(8)

        async def _probe(dex_name: str, factory_addr: str, quote_addr: str) -> None:
            if quote_addr.lower() == norm_token.lower():
                return
            async with probe_sem:
                try:
                    calldata = encode_get_pair_calldata(norm_token, quote_addr)
                    res_hex = await self._eth_call(chain.key, factory_addr, calldata)
                    pair_addr = decode_address_word(res_hex)
                    if pair_addr.lower() == ZERO_ADDRESS or pair_addr.lower() in seen_pairs:
                        return
                    seen_pairs.add(pair_addr.lower())

                    info = await self._get_pair_info(chain, pair_addr, norm_token)
                    reserves_hex = await self._eth_call(chain.key, pair_addr, SELECTOR_GET_RESERVES)
                    r0, r1, _ = decode_get_reserves(reserves_hex)

                    raw_tok = r0 if info.watched_is_token0 else r1
                    raw_quote = r1 if info.watched_is_token0 else r0
                    tok_human = raw_to_human(raw_tok, token_meta.decimals)
                    quote_human = raw_to_human(raw_quote, info.quote_decimals)
                    quote_price = await self._price_engine.get_quote_token_price_usd(
                        chain.key, info.quote_address
                    )
                    total_usd, _ = calculate_pool_liquidity_usd(
                        token_reserve_human=tok_human,
                        quote_reserve_human=quote_human,
                        quote_price_usd=quote_price,
                    )

                    discovered.append(
                        DiscoveredPair(
                            chain=chain.key,
                            pair_address=pair_addr,
                            dex_name=dex_name,
                            token0=info.token0,
                            token1=info.token1,
                            quote_address=info.quote_address,
                            quote_symbol=info.quote_symbol,
                            quote_decimals=info.quote_decimals,
                            reserve_token=tok_human,
                            reserve_quote=quote_human,
                            total_liquidity_usd=total_usd,
                        )
                    )
                except Exception as exc:
                    logger.debug(
                        "Pair discovery probe failed",
                        extra={
                            "ctx": {
                                "chain": chain.key,
                                "dex": dex_name,
                                "quote": quote_addr,
                                "error": str(exc),
                            }
                        },
                    )

        tasks = [
            _probe(factory.name, factory.factory_address, quote)
            for factory in chain.factories
            for quote in chain.quote_tokens
        ]
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)

        discovered.sort(key=lambda p: p.total_liquidity_usd, reverse=True)
        self._pair_discovery_cache.set(cache_key, discovered)
        return list(discovered)

    # -------------------------------------------------------------------------
    # Live Liquidity Snapshot Fetchers (for Admin Panel & Quick Check)
    # -------------------------------------------------------------------------
    async def fetch_live_liquidity_for_token(
        self,
        chain_key: str,
        token_address: str,
        *,
        pair_address: Optional[str] = None,
        dex_name: Optional[str] = None,
        known_symbol: Optional[str] = None,
        known_name: Optional[str] = None,
        known_decimals: Optional[int] = None,
    ) -> LiquiditySnapshot:
        """Fetch real-time on-chain pool reserves and USD liquidity for one token."""
        chain_key = chain_key.lower()
        chain = self._chains.get(chain_key)
        if chain is None:
            return LiquiditySnapshot(
                chain=chain_key,
                token_address=token_address,
                symbol=known_symbol or "UNKNOWN",
                name=known_name or "Unknown",
                decimals=known_decimals or 18,
                pair_address=pair_address,
                dex_name=dex_name,
                error=f"Unsupported chain: {chain_key}",
            )

        try:
            norm_token = normalize_address(token_address)
            if known_symbol and known_name and known_decimals is not None:
                meta = TokenMetadata(
                    address=norm_token,
                    symbol=known_symbol,
                    name=known_name,
                    decimals=known_decimals,
                )
            else:
                meta = await self.fetch_token_metadata(chain.key, norm_token)

            target_pair = pair_address
            target_dex = dex_name

            if not target_pair:
                pairs = await self.discover_pairs_for_token(chain.key, norm_token)
                if not pairs:
                    return LiquiditySnapshot(
                        chain=chain.key,
                        token_address=norm_token,
                        symbol=meta.symbol,
                        name=meta.name,
                        decimals=meta.decimals,
                        pair_address=None,
                        dex_name=None,
                        error="No active DEX liquidity pool found yet",
                    )
                best = pairs[0]
                target_pair = best.pair_address
                target_dex = best.dex_name

            info = await self._get_pair_info(chain, target_pair, norm_token)
            reserves_hex, block_num = await asyncio.gather(
                self._eth_call(chain.key, target_pair, SELECTOR_GET_RESERVES),
                self.get_latest_block(chain.key),
            )
            r0, r1, _ = decode_get_reserves(reserves_hex)
            raw_tok = r0 if info.watched_is_token0 else r1
            raw_quote = r1 if info.watched_is_token0 else r0

            tok_human = raw_to_human(raw_tok, meta.decimals)
            quote_human = raw_to_human(raw_quote, info.quote_decimals)
            quote_price = await self._price_engine.get_quote_token_price_usd(
                chain.key, info.quote_address
            )

            fallback_tok_price = Decimal("0")
            if quote_price <= 0:
                fallback_tok_price = await self._price_engine.get_token_price_usd(
                    chain.key, norm_token
                )

            total_usd, tok_price = calculate_pool_liquidity_usd(
                token_reserve_human=tok_human,
                quote_reserve_human=quote_human,
                quote_price_usd=quote_price,
                fallback_token_price_usd=fallback_tok_price,
            )

            return LiquiditySnapshot(
                chain=chain.key,
                token_address=norm_token,
                symbol=meta.symbol,
                name=meta.name,
                decimals=meta.decimals,
                pair_address=target_pair,
                dex_name=target_dex or "DEX V2",
                quote_symbol=info.quote_symbol,
                quote_address=info.quote_address,
                token_reserve=tok_human,
                quote_reserve=quote_human,
                quote_price_usd=quote_price,
                token_price_usd=tok_price,
                total_liquidity_usd=total_usd,
                block_number=block_num,
            )
        except Exception as exc:
            logger.warning(
                "Live liquidity fetch failed for token",
                extra={"ctx": {"chain": chain_key, "token": token_address, "error": str(exc)}},
            )
            return LiquiditySnapshot(
                chain=chain_key,
                token_address=token_address,
                symbol=known_symbol or "UNKNOWN",
                name=known_name or "Unknown",
                decimals=known_decimals or 18,
                pair_address=pair_address,
                dex_name=dex_name,
                error=str(exc)[:140],
            )

    async def fetch_all_watchlist_liquidity(self) -> list[LiquiditySnapshot]:
        """Concurrently fetch real-time liquidity for every token in the watchlist."""
        tokens = await self._db.list_watched_tokens()
        if not tokens:
            return []

        sem = asyncio.Semaphore(6)

        async def _guarded(tok: WatchedToken) -> LiquiditySnapshot:
            async with sem:
                snap = await self.fetch_live_liquidity_for_token(
                    tok.chain,
                    tok.token_address,
                    pair_address=tok.pair_address,
                    dex_name=tok.dex_name,
                    known_symbol=tok.symbol,
                    known_name=tok.name,
                    known_decimals=tok.decimals,
                )
                # Persist newly discovered pair automatically if token had no pair yet
                if not tok.pair_address and snap.pair_address and tok.id is not None:
                    try:
                        await self._db.update_watched_token(
                            tok.id,
                            pair_address=snap.pair_address,
                            dex_name=snap.dex_name,
                        )
                        self.notify_watchlist_changed(tok.chain)
                    except Exception:
                        pass
                return snap

        return list(await asyncio.gather(*[_guarded(t) for t in tokens]))

    # -------------------------------------------------------------------------
    # Event Processing Pipeline (Shared by WebSocket Fast Path & Block Poller)
    # -------------------------------------------------------------------------
    async def _process_log(
        self,
        chain: ChainConfig,
        log: dict[str, Any],
        watched_tokens: list[WatchedToken],
        watched_wallets: Optional[list[WatchedWallet]] = None,
    ) -> None:
        """Process a single PairCreated, Mint, or ERC-20 Transfer log with per-event error isolation."""
        if log.get("removed"):
            return
        topics = log.get("topics") or []
        if not topics:
            return

        topic0 = str(topics[0]).lower()
        try:
            if topic0 == TOPIC_PAIR_CREATED:
                await self._handle_pair_created_log(chain, log, watched_tokens)
            elif topic0 == TOPIC_MINT_V2:
                await self._handle_mint_log(chain, log, watched_tokens)
            elif topic0 == TOPIC_TRANSFER and watched_wallets:
                await self._handle_wallet_transfer_log(chain, log, watched_wallets)
        except Exception as exc:
            logger.error(
                "Isolated error while processing EVM log",
                extra={
                    "ctx": {
                        "chain": chain.key,
                        "topic0": topic0[:14],
                        "tx": log.get("transactionHash"),
                        "error": str(exc),
                    }
                },
            )

    async def _handle_pair_created_log(
        self,
        chain: ChainConfig,
        log: dict[str, Any],
        watched_tokens: list[WatchedToken],
    ) -> None:
        token0, token1, pair_addr = decode_pair_created_log(log)
        t0_lower, t1_lower = token0.lower(), token1.lower()

        matched = [
            t
            for t in watched_tokens
            if t.is_active and t.token_address.lower() in (t0_lower, t1_lower)
        ]
        if not matched:
            return

        factory_addr = str(log.get("address") or "").lower()
        dex_name = next(
            (f.name for f in chain.factories if f.factory_address.lower() == factory_addr),
            "DEX V2",
        )
        tx_hash = str(log.get("transactionHash") or "").lower()
        log_index = parse_hex_int(log.get("logIndex", 0))
        block_number = parse_hex_int(log.get("blockNumber", 0))

        for tok in matched:
            # Update DB with newly created pair if token was waiting for a pair
            if not tok.pair_address and tok.id is not None:
                await self._db.update_watched_token(
                    tok.id,
                    pair_address=pair_addr,
                    dex_name=dex_name,
                )
                tok.pair_address = pair_addr
                tok.dex_name = dex_name
                self._pair_discovery_cache.invalidate((chain.key, tok.token_address.lower()))
                self.notify_watchlist_changed(chain.key)

            # Inspect current pool reserves (initial mint may be in the same tx)
            snap = await self.fetch_live_liquidity_for_token(
                chain.key,
                tok.token_address,
                pair_address=pair_addr,
                dex_name=dex_name,
                known_symbol=tok.symbol,
                known_name=tok.name,
                known_decimals=tok.decimals,
            )

            event = ProcessedEvent(
                tx_hash=tx_hash,
                log_index=log_index,
                chain=chain.key,
                token_address=tok.token_address,
                pair_address=pair_addr,
                added_native=float(snap.quote_reserve),
                added_usd=float(snap.total_liquidity_usd),
                total_pool_usd=float(snap.total_liquidity_usd),
                alert_sent=False,
            )
            claimed = await self._db.claim_event_if_new(event)
            if not claimed:
                continue

            alert = LiquidityAlert(
                event_type="PAIR_CREATED",
                chain=chain.key,
                chain_name=chain.name,
                token_address=tok.token_address,
                token_symbol=tok.symbol,
                token_name=tok.name,
                dex_name=dex_name,
                pair_address=pair_addr,
                quote_symbol=snap.quote_symbol or chain.native_symbol,
                added_quote_amount=snap.quote_reserve,
                added_token_amount=snap.token_reserve,
                added_usd=snap.total_liquidity_usd,
                total_pool_usd=snap.total_liquidity_usd,
                tx_hash=tx_hash,
                log_index=log_index,
                block_number=block_number,
                explorer_url=chain.explorer_url,
                dexscreener_chain=chain.dexscreener_chain,
                min_usd_threshold=tok.min_usd_threshold,
            )
            await self._dispatch_liquidity_alert_safe(alert, tx_hash, log_index)

    async def _dispatch_liquidity_alert_safe(
        self, alert: LiquidityAlert, tx_hash: str, log_index: int
    ) -> bool:
        """Dispatch a liquidity alert; release dedup claim if delivery/enqueuing fails so it can retry."""
        try:
            sent = await self._alert_callback(alert)
        except Exception as exc:
            logger.warning(
                "Liquidity alert callback raised; releasing dedup claim for retry",
                extra={"ctx": {"chain": alert.chain, "tx_hash": tx_hash, "error": str(exc)[:160]}},
            )
            if hasattr(self._db, "release_unclaimed_event"):
                await self._db.release_unclaimed_event(tx_hash, log_index)
            return False

        if sent:
            try:
                await self._db.mark_event_alert_sent(tx_hash, log_index, True)
            except Exception as exc:
                logger.warning(
                    "Failed to mark processed_event alert_sent=True",
                    extra={"ctx": {"tx_hash": tx_hash, "error": str(exc)[:120]}},
                )
            return True

        logger.warning(
            "Liquidity alert not accepted for delivery; releasing dedup claim for retry",
            extra={"ctx": {"chain": alert.chain, "symbol": alert.token_symbol, "tx_hash": tx_hash}},
        )
        if hasattr(self._db, "release_unclaimed_event"):
            await self._db.release_unclaimed_event(tx_hash, log_index)
        return False

    async def _dispatch_wallet_alert_safe(self, alert: WalletAlert, event_key: str) -> bool:
        """Dispatch a wallet alert; release dedup claim if delivery/enqueuing fails so it can retry."""
        if self._wallet_alert_callback is None:
            return False
        try:
            sent = await self._wallet_alert_callback(alert)
        except Exception as exc:
            logger.warning(
                "Wallet alert callback raised; releasing dedup claim for retry",
                extra={"ctx": {"chain": alert.chain, "event_key": event_key, "error": str(exc)[:160]}},
            )
            if hasattr(self._db, "release_unclaimed_wallet_event"):
                await self._db.release_unclaimed_wallet_event(event_key)
            return False

        if sent:
            try:
                await self._db.mark_wallet_event_alert_sent(event_key, True)
            except Exception as exc:
                logger.warning(
                    "Failed to mark wallet_event alert_sent=True",
                    extra={"ctx": {"event_key": event_key, "error": str(exc)[:120]}},
                )
            return True

        logger.warning(
            "Wallet alert not accepted for delivery; releasing dedup claim for retry",
            extra={"ctx": {"chain": alert.chain, "wallet": alert.wallet_address, "event_key": event_key}},
        )
        if hasattr(self._db, "release_unclaimed_wallet_event"):
            await self._db.release_unclaimed_wallet_event(event_key)
        return False


    async def _handle_mint_log(
        self,
        chain: ChainConfig,
        log: dict[str, Any],
        watched_tokens: list[WatchedToken],
    ) -> None:
        pair_addr = normalize_address(str(log.get("address") or ZERO_ADDRESS))
        pair_lower = pair_addr.lower()

        matched = [
            t
            for t in watched_tokens
            if t.is_active and t.pair_address and t.pair_address.lower() == pair_lower
        ]
        if not matched:
            return

        _, amount0, amount1 = decode_mint_log(log)
        tx_hash = str(log.get("transactionHash") or "").lower()
        log_index = parse_hex_int(log.get("logIndex", 0))
        block_number = parse_hex_int(log.get("blockNumber", 0))

        for tok in matched:
            # Fast dedup pre-check before making extra RPC calls
            if await self._db.is_event_processed(tx_hash, log_index):
                continue

            info = await self._get_pair_info(chain, pair_addr, tok.token_address)
            raw_added_tok = amount0 if info.watched_is_token0 else amount1
            raw_added_quote = amount1 if info.watched_is_token0 else amount0

            added_tok_human = raw_to_human(raw_added_tok, tok.decimals)
            added_quote_human = raw_to_human(raw_added_quote, info.quote_decimals)

            # Query current pool reserves & live quote price for exact USD valuation
            reserves_hex = await self._eth_call(chain.key, pair_addr, SELECTOR_GET_RESERVES)
            r0, r1, _ = decode_get_reserves(reserves_hex)
            raw_res_tok = r0 if info.watched_is_token0 else r1
            raw_res_quote = r1 if info.watched_is_token0 else r0

            res_tok_human = raw_to_human(raw_res_tok, tok.decimals)
            res_quote_human = raw_to_human(raw_res_quote, info.quote_decimals)

            quote_price = await self._price_engine.get_quote_token_price_usd(
                chain.key, info.quote_address
            )
            fallback_tok_price = Decimal("0")
            if quote_price <= 0:
                fallback_tok_price = await self._price_engine.get_token_price_usd(
                    chain.key, tok.token_address
                )
            # Retry price resolution once after invalidating cache before giving up
            if quote_price <= 0 and fallback_tok_price <= 0 and (
                added_quote_human > 0 or added_tok_human > 0
            ):
                self._price_engine.invalidate_cache(f"native:{chain.coingecko_native_id}")
                self._price_engine.invalidate_cache(
                    f"token:{chain.key}:{info.quote_address.lower()}"
                )
                quote_price = await self._price_engine.get_quote_token_price_usd(
                    chain.key, info.quote_address
                )
                if quote_price <= 0:
                    fallback_tok_price = await self._price_engine.get_token_price_usd(
                        chain.key, tok.token_address
                    )
                if quote_price <= 0 and fallback_tok_price <= 0 and tok.min_usd_threshold > 0:
                    logger.warning(
                        "Skipping Mint dedup claim due to transient USD price unavailability; will retry",
                        extra={
                            "ctx": {
                                "chain": chain.key,
                                "symbol": tok.symbol,
                                "tx_hash": tx_hash,
                            }
                        },
                    )
                    continue

            total_pool_usd, implied_tok_price = calculate_pool_liquidity_usd(
                token_reserve_human=res_tok_human,
                quote_reserve_human=res_quote_human,
                quote_price_usd=quote_price,
                fallback_token_price_usd=fallback_tok_price,
            )
            added_usd = calculate_added_liquidity_usd(
                added_token_human=added_tok_human,
                added_quote_human=added_quote_human,
                quote_price_usd=quote_price,
                implied_token_price_usd=implied_tok_price,
            )

            # Track reserve & recent mint block for reserve-delta fallback suppression
            self._last_known_quote_reserves[(chain.key, pair_lower)] = res_quote_human
            self._recent_mint_blocks[(chain.key, pair_lower)] = block_number

            meets_threshold = meets_usd_threshold(added_usd, tok.min_usd_threshold)
            event = ProcessedEvent(
                tx_hash=tx_hash,
                log_index=log_index,
                chain=chain.key,
                token_address=tok.token_address,
                pair_address=pair_addr,
                added_native=float(added_quote_human),
                added_usd=float(added_usd),
                total_pool_usd=float(total_pool_usd),
                alert_sent=False,
            )
            claimed = await self._db.claim_event_if_new(event)
            if not claimed:
                continue

            if not meets_threshold:
                logger.info(
                    "Liquidity addition below threshold; suppressed",
                    extra={
                        "ctx": {
                            "chain": chain.key,
                            "symbol": tok.symbol,
                            "added_usd": round(float(added_usd), 2),
                            "threshold": tok.min_usd_threshold,
                        }
                    },
                )
                continue

            alert = LiquidityAlert(
                event_type="LIQUIDITY_ADDED",
                chain=chain.key,
                chain_name=chain.name,
                token_address=tok.token_address,
                token_symbol=tok.symbol,
                token_name=tok.name,
                dex_name=tok.dex_name or "DEX V2",
                pair_address=pair_addr,
                quote_symbol=info.quote_symbol,
                added_quote_amount=added_quote_human,
                added_token_amount=added_tok_human,
                added_usd=added_usd,
                total_pool_usd=total_pool_usd,
                tx_hash=tx_hash,
                log_index=log_index,
                block_number=block_number,
                explorer_url=chain.explorer_url,
                dexscreener_chain=chain.dexscreener_chain,
                min_usd_threshold=tok.min_usd_threshold,
            )
            await self._dispatch_liquidity_alert_safe(alert, tx_hash, log_index)

    # -------------------------------------------------------------------------
    # Target Wallet / Contract Transfer & Native Balance Monitoring
    # -------------------------------------------------------------------------
    async def _get_effective_priority_rule(self, wallet: WatchedWallet) -> tuple[bool, float]:
        """Resolve `(enabled, threshold_usd)` for Priority Outgoing Alerts with DB-blip fallback."""
        cfg = self._last_bot_config
        try:
            fresh_cfg = await self._db.get_bot_config()
            if fresh_cfg is not None:
                cfg = fresh_cfg
                self._last_bot_config = fresh_cfg
        except Exception as exc:
            logger.warning(
                "Transient DB error loading bot_config for priority rule; using cached/fallback",
                extra={"ctx": {"error": str(exc)[:120]}},
            )
        global_enabled = cfg.priority_outgoing_enabled if cfg else True
        global_min_usd = cfg.priority_outgoing_min_usd if cfg else wallet.min_usd_threshold

        enabled = bool(global_enabled and wallet.priority_outgoing_enabled)
        if wallet.priority_outgoing_threshold is not None:
            threshold = float(wallet.priority_outgoing_threshold)
        elif cfg is not None:
            threshold = float(global_min_usd)
        else:
            threshold = float(wallet.min_usd_threshold)
        return enabled, threshold

    def _wallet_targets_asset(
        self,
        chain: ChainConfig,
        wallet: WatchedWallet,
        *,
        token_address: Optional[str] = None,
        is_native: bool = False,
    ) -> bool:
        """Strictly verify whether `wallet`'s configured target tokens include this ERC-20 or native asset.

        Returns False for any token NOT explicitly included in `wallet.target_tokens`
        (unless `"ALL"` mode was explicitly chosen for this wallet).
        """
        allow_all, include_native, allowed_erc20 = self._resolve_target_token_spec(
            chain, wallet.target_tokens
        )
        if allow_all:
            return True
        if is_native:
            return include_native
        if not token_address:
            return False
        return token_address.strip().lower() in allowed_erc20

    async def _handle_wallet_transfer_log(
        self,
        chain: ChainConfig,
        log: dict[str, Any],
        watched_wallets: list[WatchedWallet],
    ) -> None:
        """Evaluate an ERC-20 Transfer log for incoming increases & priority outgoing transfers.

        Strictly enforces each watched wallet's configured `target_tokens` filter for BOTH
        incoming (`IN`) and outgoing (`OUT` / Priority Outgoing) events.
        """
        token_addr = normalize_address(str(log.get("address") or ZERO_ADDRESS))
        token_lower = token_addr.lower()
        from_addr, to_addr, raw_val = decode_transfer_log(log)
        if raw_val <= 0:
            return

        from_lower = from_addr.lower()
        to_lower = to_addr.lower()
        tx_hash = str(log.get("transactionHash") or "").lower()
        log_index = parse_hex_int(log.get("logIndex", 0))
        block_number = parse_hex_int(log.get("blockNumber", 0))

        # Match wallets on either receiving (IN) or sending (OUT) side with strict target-token filtering
        matched: list[tuple[WatchedWallet, str, str]] = []
        for w in watched_wallets:
            if not w.is_active:
                continue
            if not self._wallet_targets_asset(chain, w, token_address=token_lower, is_native=False):
                continue
            w_lower = w.wallet_address.lower()
            if w_lower == to_lower:
                matched.append((w, "IN", from_addr))
            if w_lower == from_lower:
                matched.append((w, "OUT", to_addr))

        if not matched:
            return

        assets = await self.resolve_chain_assets(chain.key)
        asset = assets.get(token_lower)
        if asset is None:
            meta = await self.fetch_token_metadata(chain.key, token_addr)
            asset = TrackedAsset(
                key=token_lower,
                symbol=meta.symbol,
                name=meta.name,
                decimals=meta.decimals,
                address=meta.address,
                is_native=False,
                is_stablecoin=token_lower in chain.stablecoins,
            )

        amount_human = raw_to_human(raw_val, asset.decimals)
        price_usd = await self._price_engine.get_quote_token_price_usd(chain.key, token_addr)
        if price_usd <= 0 and raw_val > 0:
            # Retry once after invalidating cache in case of transient price API hiccup
            self._price_engine.invalidate_cache(f"token:{chain.key}:{token_lower}")
            if token_lower == chain.wrapped_native.lower():
                self._price_engine.invalidate_cache(f"native:{chain.coingecko_native_id}")
            price_usd = await self._price_engine.get_quote_token_price_usd(chain.key, token_addr)
        amount_usd = amount_human * price_usd if price_usd > 0 else Decimal("0")
        ts_iso = await self._get_block_timestamp_iso(chain.key, block_number)

        for wallet, direction, counterparty in matched:
            event_key = f"{tx_hash}:{log_index}:{wallet.wallet_address.lower()}:{direction}"
            prio_enabled, prio_threshold = await self._get_effective_priority_rule(wallet)

            # Never permanently consume a non-zero transfer as $0 when USD pricing is transiently unavailable
            needs_price = (
                (direction == "IN" and float(wallet.min_usd_threshold) > 0)
                or (direction == "OUT" and prio_enabled and float(prio_threshold) > 0)
            )
            if price_usd <= 0 and raw_val > 0 and needs_price:
                logger.warning(
                    "Skipping wallet transfer dedup claim due to transient USD price unavailability; will retry",
                    extra={
                        "ctx": {
                            "chain": chain.key,
                            "wallet": wallet.wallet_address,
                            "symbol": asset.symbol,
                            "direction": direction,
                            "tx_hash": tx_hash,
                        }
                    },
                )
                continue

            is_prio_out = (
                direction == "OUT"
                and prio_enabled
                and meets_usd_threshold(amount_usd, prio_threshold)
            )
            should_alert_in = (
                direction == "IN"
                and meets_usd_threshold(amount_usd, wallet.min_usd_threshold)
            )

            ev = WalletEvent(
                event_key=event_key,
                tx_hash=tx_hash,
                log_index=log_index,
                chain=chain.key,
                wallet_address=wallet.wallet_address,
                direction=direction,
                counterparty=counterparty,
                token_symbol=asset.symbol,
                token_address=token_addr,
                amount=float(amount_human),
                amount_usd=float(amount_usd),
                block_number=block_number,
                block_timestamp=ts_iso,
                alert_sent=False,
                is_priority_outgoing=is_prio_out,
            )
            claimed = await self._db.claim_wallet_event_if_new(ev)
            if not claimed:
                continue

            if (should_alert_in or is_prio_out) and self._wallet_alert_callback is not None:
                alert = WalletAlert(
                    direction=direction,
                    is_priority_outgoing=is_prio_out,
                    chain=chain.key,
                    chain_name=chain.name,
                    wallet_address=wallet.wallet_address,
                    wallet_label=wallet.label,
                    counterparty=counterparty,
                    token_symbol=asset.symbol,
                    token_name=asset.name,
                    token_address=token_addr,
                    amount=amount_human,
                    amount_usd=amount_usd,
                    threshold_usd=prio_threshold if is_prio_out else float(wallet.min_usd_threshold),
                    tx_hash=tx_hash,
                    log_index=log_index,
                    block_number=block_number,
                    block_timestamp=ts_iso,
                    explorer_url=chain.explorer_url,
                )
                await self._dispatch_wallet_alert_safe(alert, event_key)

    async def _check_wallet_native_balances(
        self,
        chain: ChainConfig,
        watched_wallets: list[WatchedWallet],
        latest_block: int,
    ) -> None:
        """Concurrently detect native coin (ETH/BNB/POL) balance increases and priority outflows."""
        native_wallets = [
            w
            for w in watched_wallets
            if w.is_active and self._wallet_targets_asset(chain, w, is_native=True)
        ]
        if not native_wallets:
            return

        native_price = await self._price_engine.get_native_price_usd(chain.key)
        if native_price <= 0:
            # Retry once after invalidating native price cache
            self._price_engine.invalidate_cache(f"native:{chain.coingecko_native_id}")
            native_price = await self._price_engine.get_native_price_usd(chain.key)

        ts_iso = await self._get_block_timestamp_iso(chain.key, latest_block)
        sem = asyncio.Semaphore(6)

        async def _check_one(wallet: WatchedWallet) -> None:
            cache_key = (chain.key, wallet.wallet_address.lower())
            async with sem:
                try:
                    cur_wei = await self.get_native_balance(chain.key, wallet.wallet_address)
                    prev_wei = self._last_known_native_balances.get(cache_key)

                    if prev_wei is None:
                        # Always record initial baseline even if native price is transiently unavailable
                        self._last_known_native_balances[cache_key] = cur_wei
                        return

                    if cur_wei == prev_wei:
                        return

                    if native_price <= 0:
                        # Preserve prev_wei baseline so deltas during transient price outages are NEVER lost
                        logger.warning(
                            "Deferring native balance delta alert due to unavailable USD price; preserving baseline",
                            extra={"ctx": {"chain": chain.key, "wallet": wallet.wallet_address}},
                        )
                        return

                    self._last_known_native_balances[cache_key] = cur_wei

                    delta_wei = cur_wei - prev_wei
                    direction = "IN" if delta_wei > 0 else "OUT"
                    amount_human = raw_to_human(abs(delta_wei), 18)
                    amount_usd = amount_human * native_price if native_price > 0 else Decimal("0")

                    prio_enabled, prio_threshold = await self._get_effective_priority_rule(wallet)
                    is_prio_out = (
                        direction == "OUT"
                        and prio_enabled
                        and meets_usd_threshold(amount_usd, prio_threshold)
                    )
                    should_alert_in = (
                        direction == "IN"
                        and meets_usd_threshold(amount_usd, wallet.min_usd_threshold)
                    )

                    # Record significant native deltas (>= $1) for 24h/48h/72h history & alerting
                    if amount_usd < Decimal("1") and not (should_alert_in or is_prio_out):
                        return

                    synthetic_tx = (
                        f"0xnative_{chain.key}_{wallet.wallet_address.lower()[2:18]}"
                        f"_{latest_block}_{direction.lower()}"
                    )
                    event_key = f"{synthetic_tx}:0:{wallet.wallet_address.lower()}:{direction}"
                    ev = WalletEvent(
                        event_key=event_key,
                        tx_hash=synthetic_tx,
                        log_index=0,
                        chain=chain.key,
                        wallet_address=wallet.wallet_address,
                        direction=direction,
                        counterparty=None,
                        token_symbol=chain.native_symbol,
                        token_address=None,
                        amount=float(amount_human),
                        amount_usd=float(amount_usd),
                        block_number=latest_block,
                        block_timestamp=ts_iso,
                        alert_sent=False,
                        is_priority_outgoing=is_prio_out,
                    )
                    if not await self._db.claim_wallet_event_if_new(ev):
                        return

                    if (should_alert_in or is_prio_out) and self._wallet_alert_callback is not None:
                        alert = WalletAlert(
                            direction=direction,
                            is_priority_outgoing=is_prio_out,
                            chain=chain.key,
                            chain_name=chain.name,
                            wallet_address=wallet.wallet_address,
                            wallet_label=wallet.label,
                            counterparty=None,
                            token_symbol=chain.native_symbol,
                            token_name=f"{chain.name} Native ({chain.native_symbol})",
                            token_address=None,
                            amount=amount_human,
                            amount_usd=amount_usd,
                            threshold_usd=prio_threshold
                            if is_prio_out
                            else float(wallet.min_usd_threshold),
                            tx_hash=synthetic_tx,
                            log_index=0,
                            block_number=latest_block,
                            block_timestamp=ts_iso,
                            explorer_url=chain.explorer_url,
                        )
                        delivered = await self._dispatch_wallet_alert_safe(alert, event_key)
                        if not delivered:
                            # Roll back baseline so the next poll pass retries this native alert
                            self._last_known_native_balances[cache_key] = prev_wei
                except Exception as exc:
                    logger.debug(
                        "Native wallet balance check error (isolated)",
                        extra={
                            "ctx": {
                                "chain": chain.key,
                                "wallet": wallet.wallet_address,
                                "error": str(exc),
                            }
                        },
                    )

        await asyncio.gather(*[_check_one(w) for w in native_wallets], return_exceptions=True)

    async def poll_wallets_once(self, chain_key: str, latest_block: Optional[int] = None) -> int:
        """Poll ERC-20 transfers and native coin balance changes for all active watched wallets."""
        chain = self._chains[chain_key.lower()]
        wallets = await self._db.list_watched_wallets(chain=chain.key, active_only=True)
        if not wallets:
            return latest_block or 0

        raw_head = (
            latest_block if latest_block and latest_block > 0 else await self.get_latest_block(chain.key)
        )
        head = max(0, raw_head - self._confirmation_blocks)

        uninit_ids = [w.id for w in wallets if w.last_checked_block <= 0 and w.id is not None]
        if uninit_ids:
            await self._db.update_wallet_last_checked_block(uninit_ids, head)
            for w in wallets:
                if w.last_checked_block <= 0:
                    w.last_checked_block = head

        # Check native coin balance deltas concurrently on every poll pass
        await self._check_wallet_native_balances(chain, wallets, head)

        persisted_cursor = await self._db.get_chain_cursor(chain.key, "wallets")
        min_wallet_blk = min(w.last_checked_block for w in wallets)
        effective_cursor = max(min_wallet_blk, persisted_cursor) if persisted_cursor > 0 else min_wallet_blk
        if effective_cursor >= head:
            return head

        from_block = max(effective_cursor + 1, head - self._max_catchup_blocks)

        # Collect union of target ERC-20 addresses across active wallets & only include ERC-20-targeting wallets
        target_erc20_set: set[str] = set()
        erc20_wallets: list[WatchedWallet] = []
        for w in wallets:
            resolved = await self.resolve_wallet_target_assets(chain.key, w.target_tokens)
            wallet_erc20s = [
                normalize_address(asset.address)
                for asset in resolved
                if not asset.is_native and asset.address
            ]
            if wallet_erc20s:
                target_erc20_set.update(wallet_erc20s)
                erc20_wallets.append(w)

        target_erc20s = sorted(target_erc20_set)
        padded_wallets = [encode_topic_address(w.wallet_address) for w in erc20_wallets]

        poll_ok = True
        if target_erc20s and padded_wallets:
            in_res, out_res = await asyncio.gather(
                self._get_logs_adaptive(
                    chain,
                    from_block,
                    head,
                    target_erc20s,
                    [TOPIC_TRANSFER, None, padded_wallets],
                ),
                self._get_logs_adaptive(
                    chain,
                    from_block,
                    head,
                    target_erc20s,
                    [TOPIC_TRANSFER, padded_wallets, None],
                ),
                return_exceptions=True,
            )
            if isinstance(in_res, Exception):
                poll_ok = False
                logger.warning(
                    "Wallet incoming ERC-20 poll failed; retaining block cursor for retry",
                    extra={"ctx": {"chain": chain.key, "error": str(in_res)}},
                )
            else:
                for log in in_res:
                    await self._handle_wallet_transfer_log(chain, log, wallets)

            if isinstance(out_res, Exception):
                poll_ok = False
                logger.warning(
                    "Wallet outgoing ERC-20 poll failed; retaining block cursor for retry",
                    extra={"ctx": {"chain": chain.key, "error": str(out_res)}},
                )
            else:
                for log in out_res:
                    await self._handle_wallet_transfer_log(chain, log, wallets)

        if poll_ok:
            active_ids = [w.id for w in wallets if w.id is not None]
            if active_ids:
                await self._db.update_wallet_last_checked_block(active_ids, head)
            try:
                await self._db.set_chain_cursor(chain.key, "wallets", head)
            except Exception:
                pass
        return head

    # -------------------------------------------------------------------------
    # 24h / 48h / 72h Incoming & Outgoing Transaction Inspector
    # -------------------------------------------------------------------------
    @staticmethod
    def _safe_window_chunk_size(chain: ChainConfig) -> int:
        """Choose a safe per-chain `eth_getLogs` block span that avoids hard timeouts on public RPCs.

        - Ethereum / slow chains (>=10s/block): 1,000 blocks (24h ~8 chunks, 48h ~15, 72h ~22)
        - Medium chains (BSC / Base / Polygon): 1,500–2,000 blocks
        - Fast L2s (Arbitrum): 2,500–5,000 blocks
        """
        if chain.key == "ethereum" or chain.block_time_seconds >= 10.0:
            return min(1_000, max(chain.max_log_block_range, 1_000))
        if chain.block_time_seconds >= 1.5:
            return min(2_000, max(chain.max_log_block_range, 1_500))
        return min(5_000, max(chain.max_log_block_range, 2_500))

    async def estimate_block_for_timestamp(
        self, chain_key: str, target_timestamp: int
    ) -> tuple[int, int, int, int]:
        """Locate the approximate start block for `target_timestamp` via fast bounded binary search.

        Returns `(start_block, start_ts, latest_block, latest_ts)`.
        """
        chain = self._chains[chain_key.lower()]
        latest_block = await asyncio.wait_for(self.get_latest_block(chain.key), timeout=3.0)
        try:
            latest_ts = await asyncio.wait_for(
                self.get_block_timestamp(chain.key, latest_block), timeout=2.5
            )
        except Exception:
            latest_ts = int(time.time())

        if target_timestamp >= latest_ts or latest_block <= 1:
            return latest_block, latest_ts, latest_block, latest_ts

        seconds_back = max(1, latest_ts - target_timestamp)
        est_blocks = int(seconds_back / max(0.25, chain.block_time_seconds))
        guess = max(1, latest_block - est_blocks)
        lo = max(1, latest_block - int(est_blocks * 2.0) - 100)
        hi = latest_block

        best_block = guess
        best_ts = target_timestamp

        # Up to 3 fast timeout-bounded probes (converges within minutes without burning report budget)
        for _ in range(3):
            mid = max(1, min(hi, guess))
            try:
                mid_ts = await asyncio.wait_for(
                    self.get_block_timestamp(chain.key, mid), timeout=2.5
                )
            except Exception:
                break
            best_block, best_ts = mid, mid_ts
            diff = mid_ts - target_timestamp
            if abs(diff) <= 300:  # Within 5 minutes is plenty accurate
                break
            if mid_ts > target_timestamp:
                hi = mid - 1
            else:
                lo = mid + 1
            if lo > hi:
                break
            guess = (lo + hi) // 2

        return best_block, best_ts, latest_block, latest_ts

    async def fetch_wallet_window_report(
        self,
        chain_key: str,
        wallet_address: str,
        *,
        hours: int = 24,
        target_tokens: Optional[list[str]] = None,
        wallet_label: Optional[str] = None,
        max_rpc_chunks: Optional[int] = None,
        hard_timeout_seconds: Optional[float] = None,
        special_outgoing_usd: Decimal = Decimal("100"),
        max_scan_blocks: int = 1_200_000,
    ) -> WalletWindowReport:
        """Fast, HT-resilient count-focused 24h / 48h / 72h wallet activity summary.

        1. Strictly resolves the wallet's `target_tokens` filter (or all tracked tokens only when
           `target_tokens` is `None` or explicitly contains `"ALL"`).
        2. Queries indexed PostgreSQL `wallet_events` FIRST with `block_timestamp >= now - hours`
           and strict target-token filtering for instant counts.
        3. Runs safe, small-chunk supplemental on-chain `eth_getLogs` across only the uncovered
           portion of the true `[start_block, latest_block]` window (24h / 48h / 72h) with short
           per-request timeouts (`3.5s`), bounded concurrency, and progressive chunk ingestion.
        4. Persists all discovered historical events into PostgreSQL `wallet_events` (even if an
           overall timeout occurs partway through) so subsequent 48h and 72h queries are instant
           and accurate without hitting `HT`.
        """
        chain = self._chains[chain_key.lower()]
        norm_wallet = normalize_address(wallet_address)
        eff_hours = max(1, int(hours))
        if hard_timeout_seconds is not None:
            eff_hard_timeout = max(0.05, float(hard_timeout_seconds))
        elif eff_hours <= 24:
            eff_hard_timeout = 9.5
        elif eff_hours <= 48:
            eff_hard_timeout = 14.0
        else:
            eff_hard_timeout = 18.0

        now_ts = int(time.time())
        cutoff_ts = now_ts - eff_hours * 3600

        # Resolve strict target-token filter for both DB lookup and supplemental on-chain scan
        eff_targets = ["ALL"] if target_tokens is None else list(target_tokens)
        allow_all, include_native, allowed_erc20_spec = self._resolve_target_token_spec(
            chain, eff_targets
        )
        resolved_assets = await self.resolve_wallet_target_assets(chain.key, eff_targets)
        assets_by_addr = {
            a.address.lower(): a for a in resolved_assets if not a.is_native and a.address
        }
        eff_include_native = True if allow_all else (
            include_native or any(a.is_native for a in resolved_assets)
        )
        allowed_erc20_for_db: Optional[list[str]] = (
            None if allow_all else sorted(allowed_erc20_spec | set(assets_by_addr.keys()))
        )

        # 1. Instant DB-indexed events load (strictly filtered by cutoff_utc & target tokens)
        db_events = await self._db.list_wallet_events_since(
            chain.key,
            norm_wallet,
            eff_hours,
            allowed_token_addresses=allowed_erc20_for_db,
            include_native=eff_include_native,
        )
        records: dict[tuple[str, int, str], WalletTransferRecord] = {}
        for ev in db_events:
            key = (ev.tx_hash.lower(), int(ev.log_index), ev.direction.upper())
            records[key] = WalletTransferRecord(
                direction=ev.direction.upper(),
                token_symbol=ev.token_symbol,
                token_address=ev.token_address,
                amount=to_decimal(ev.amount),
                amount_usd=to_decimal(ev.amount_usd),
                tx_hash=ev.tx_hash.lower(),
                counterparty=ev.counterparty,
                block_number=ev.block_number,
                block_timestamp=ev.block_timestamp,
            )

        effective_from = 0
        latest_block = 0
        timed_out = False
        had_partial_chunk_errors = False
        note: Optional[str] = None
        backfill_events: dict[str, WalletEvent] = {}
        backfill_cache_key = (
            chain.key,
            norm_wallet.lower(),
            ",".join(sorted(assets_by_addr.keys())),
        )
        prev_cov = self._window_backfill_cache.get(backfill_cache_key)

        async def _supplemental_onchain_scan() -> None:
            nonlocal effective_from, latest_block, note, had_partial_chunk_errors
            start_block, start_ts, head_blk, latest_ts = await self.estimate_block_for_timestamp(
                chain.key, cutoff_ts
            )
            latest_block = head_blk
            effective_from = start_block

            # Only clamp against extreme anomaly spans; never clamp true 24h/48h/72h windows to tiny spans
            safety_cap = max(1, int(max_scan_blocks))
            if max_rpc_chunks is not None:
                safety_cap = min(
                    safety_cap,
                    max(chain.max_log_block_range, 1_000) * max(1, int(max_rpc_chunks)),
                )
            if latest_block - start_block > safety_cap:
                effective_from = latest_block - safety_cap
                note = (
                    f"Indexed DB covers full {eff_hours}h; supplemental on-chain scan capped "
                    f"to latest {safety_cap:,} blocks."
                )

            erc20_addrs = [normalize_address(a) for a in sorted(assets_by_addr.keys())]
            if not erc20_addrs:
                return

            # Compute only uncovered sub-ranges if a recent scan already backfilled part of this window
            scan_ranges: list[tuple[int, int]] = []
            if prev_cov is not None:
                cov_from, cov_to = prev_cov
                if effective_from < cov_from:
                    scan_ranges.append((effective_from, min(latest_block, cov_from)))
                if latest_block > cov_to:
                    scan_ranges.append((max(effective_from, cov_to + 1), latest_block))
            else:
                scan_ranges.append((effective_from, latest_block))

            if not scan_ranges:
                return

            window_chunk_size = self._safe_window_chunk_size(chain)
            padded_wallet = encode_topic_address(norm_wallet)
            price_cache: dict[str, Decimal] = {}

            async def _token_price(addr: str) -> Decimal:
                kl = addr.lower()
                if kl not in price_cache:
                    price_cache[kl] = await self._price_engine.get_quote_token_price_usd(
                        chain.key, addr
                    )
                return price_cache[kl]

            def _interp_ts(blk_num: int) -> int:
                if latest_block <= start_block:
                    return latest_ts
                span_blks = latest_block - start_block
                span_secs = max(0, latest_ts - start_ts)
                ratio = (blk_num - start_block) / span_blks
                return int(start_ts + ratio * span_secs)

            async def _ingest_logs(logs: list[dict[str, Any]], direction: str) -> None:
                for log in logs:
                    try:
                        tx_hash = str(log.get("transactionHash") or "").lower()
                        log_idx = parse_hex_int(log.get("logIndex", 0))
                        key = (tx_hash, log_idx, direction)
                        if key in records:
                            continue
                        t_addr = normalize_address(str(log.get("address") or ZERO_ADDRESS))
                        asset = assets_by_addr.get(t_addr.lower())
                        if asset is None:
                            continue
                        from_a, to_a, raw_v = decode_transfer_log(log)
                        if raw_v <= 0:
                            continue
                        blk = parse_hex_int(log.get("blockNumber", 0))
                        est_ts = _interp_ts(blk)
                        if est_ts < cutoff_ts:
                            continue
                        amt = raw_to_human(raw_v, asset.decimals)
                        px = await _token_price(t_addr)
                        usd = amt * px if px > 0 else Decimal("0")
                        counterparty = from_a if direction == "IN" else to_a
                        ts_iso = datetime.fromtimestamp(est_ts, tz=timezone.utc).isoformat()
                        records[key] = WalletTransferRecord(
                            direction=direction,
                            token_symbol=asset.symbol,
                            token_address=t_addr,
                            amount=amt,
                            amount_usd=usd,
                            tx_hash=tx_hash,
                            counterparty=counterparty,
                            block_number=blk,
                            block_timestamp=ts_iso,
                        )
                        # Only backfill events older than 120s so historical backfill never races with live alerts
                        if est_ts <= now_ts - 120:
                            event_key = f"{tx_hash}:{log_idx}:{norm_wallet.lower()}:{direction}"
                            backfill_events[event_key] = WalletEvent(
                                event_key=event_key,
                                tx_hash=tx_hash,
                                log_index=log_idx,
                                chain=chain.key,
                                wallet_address=norm_wallet,
                                direction=direction,
                                counterparty=counterparty,
                                token_symbol=asset.symbol,
                                token_address=t_addr,
                                amount=float(amt),
                                amount_usd=float(usd),
                                block_number=blk,
                                block_timestamp=ts_iso,
                                alert_sent=True,
                                is_priority_outgoing=False,
                            )
                    except Exception:
                        continue

            async def _on_in_chunk(chunk_logs: list[dict[str, Any]]) -> None:
                await _ingest_logs(chunk_logs, "IN")

            async def _on_out_chunk(chunk_logs: list[dict[str, Any]]) -> None:
                await _ingest_logs(chunk_logs, "OUT")

            for scan_from, scan_to in scan_ranges:
                if scan_from > scan_to:
                    continue
                in_res, out_res = await asyncio.gather(
                    self._get_logs_adaptive(
                        chain,
                        scan_from,
                        scan_to,
                        erc20_addrs,
                        [TOPIC_TRANSFER, None, padded_wallet],
                        max_concurrency=2,
                        chunk_size_override=window_chunk_size,
                        per_request_timeout=3.5,
                        on_chunk=_on_in_chunk,
                        partial_ok=True,
                    ),
                    self._get_logs_adaptive(
                        chain,
                        scan_from,
                        scan_to,
                        erc20_addrs,
                        [TOPIC_TRANSFER, padded_wallet, None],
                        max_concurrency=2,
                        chunk_size_override=window_chunk_size,
                        per_request_timeout=3.5,
                        on_chunk=_on_out_chunk,
                        partial_ok=True,
                    ),
                    return_exceptions=True,
                )
                if isinstance(in_res, Exception):
                    had_partial_chunk_errors = True
                    logger.warning(
                        "Wallet window incoming eth_getLogs error",
                        extra={"ctx": {"chain": chain.key, "hours": eff_hours, "error": str(in_res)}},
                    )
                else:
                    # Also ingest returned list (idempotent; handles test mocks that ignore on_chunk)
                    await _ingest_logs(in_res, "IN")

                if isinstance(out_res, Exception):
                    had_partial_chunk_errors = True
                    logger.warning(
                        "Wallet window outgoing eth_getLogs error",
                        extra={"ctx": {"chain": chain.key, "hours": eff_hours, "error": str(out_res)}},
                    )
                else:
                    await _ingest_logs(out_res, "OUT")

        # 2. Enforce strict hard timeout on supplemental on-chain catch-up; always persist discovered events
        try:
            await asyncio.wait_for(
                _supplemental_onchain_scan(),
                timeout=eff_hard_timeout,
            )
        except asyncio.TimeoutError:
            timed_out = True
            note = (
                f"On-chain RPC timed out after {eff_hard_timeout:.0f}s — "
                f"showing indexed DB + partial scanned counts for the last {eff_hours}h."
            )
            logger.warning(
                "Wallet window report on-chain scan timed out; returning DB + partial counts",
                extra={
                    "ctx": {
                        "chain": chain.key,
                        "wallet": norm_wallet,
                        "hours": eff_hours,
                        "backfilled": len(backfill_events),
                    }
                },
            )
        except Exception as exc:
            timed_out = True
            note = (
                f"On-chain RPC unavailable ({str(exc)[:60]}) — "
                f"showing indexed DB counts for the last {eff_hours}h."
            )
            logger.warning(
                "Wallet window report on-chain scan failed; returning DB counts",
                extra={"ctx": {"chain": chain.key, "hours": eff_hours, "error": str(exc)}},
            )
        finally:
            # Persist all discovered historical events into wallet_events so future 24h/48h/72h queries are instant
            if backfill_events:
                try:
                    if hasattr(self._db, "bulk_upsert_wallet_events"):
                        await self._db.bulk_upsert_wallet_events(list(backfill_events.values()))
                    else:
                        for ev in backfill_events.values():
                            await self._db.claim_wallet_event_if_new(ev)
                except Exception as exc:
                    logger.debug(
                        "Failed to backfill wallet_events to DB",
                        extra={"ctx": {"chain": chain.key, "error": str(exc)}},
                    )

        # Update recent backfill coverage cache ONLY if the scan completed cleanly
        if not timed_out and not had_partial_chunk_errors and effective_from > 0 and latest_block > 0:
            if prev_cov is not None:
                merged_from = min(prev_cov[0], effective_from)
                merged_to = max(prev_cov[1], latest_block)
            else:
                merged_from, merged_to = effective_from, latest_block
            self._window_backfill_cache.set(backfill_cache_key, (merged_from, merged_to))

        incoming: list[WalletTransferRecord] = []
        outgoing: list[WalletTransferRecord] = []
        total_in_usd = Decimal("0")
        total_out_usd = Decimal("0")
        in_by_tok: dict[str, Decimal] = {}
        out_by_tok: dict[str, Decimal] = {}
        special_outgoing_gt_100 = 0

        for rec in sorted(
            records.values(), key=lambda r: (r.block_number, r.block_timestamp), reverse=True
        ):
            if rec.direction == "IN":
                incoming.append(rec)
                total_in_usd += rec.amount_usd
                in_by_tok[rec.token_symbol] = in_by_tok.get(rec.token_symbol, Decimal("0")) + rec.amount
            else:
                outgoing.append(rec)
                total_out_usd += rec.amount_usd
                out_by_tok[rec.token_symbol] = (
                    out_by_tok.get(rec.token_symbol, Decimal("0")) + rec.amount
                )
                if rec.amount_usd > special_outgoing_usd:
                    special_outgoing_gt_100 += 1

        in_cnt = len(incoming)
        out_cnt = len(outgoing)
        logger.info(
            "Wallet window report computed",
            extra={
                "ctx": {
                    "chain": chain.key,
                    "wallet": norm_wallet,
                    "hours": eff_hours,
                    "from_block": effective_from,
                    "to_block": latest_block,
                    "total_count": in_cnt + out_cnt,
                    "incoming_count": in_cnt,
                    "outgoing_count": out_cnt,
                    "special_outgoing_gt_100_count": special_outgoing_gt_100,
                    "backfilled_events": len(backfill_events),
                    "timed_out": timed_out,
                }
            },
        )
        return WalletWindowReport(
            chain=chain.key,
            chain_name=chain.name,
            wallet_address=norm_wallet,
            wallet_label=wallet_label,
            hours=eff_hours,
            explorer_url=chain.explorer_url,
            from_block=effective_from,
            to_block=latest_block,
            total_count=in_cnt + out_cnt,
            incoming_count=in_cnt,
            outgoing_count=out_cnt,
            special_outgoing_gt_100_count=special_outgoing_gt_100,
            timed_out=timed_out,
            incoming=incoming,
            outgoing=outgoing,
            total_in_usd=total_in_usd,
            total_out_usd=total_out_usd,
            in_totals_by_token=in_by_tok,
            out_totals_by_token=out_by_tok,
            note=note,
        )

    # -------------------------------------------------------------------------
    # Worker 1: WebSocket Real-Time Event Subscription Listener
    # -------------------------------------------------------------------------
    def _next_ws_endpoint(self, chain: ChainConfig) -> Optional[_EndpointState]:
        states = self._ws_states.get(chain.key) or []
        if not states:
            return None
        now = time.monotonic()
        healthy = sorted(
            [s for s in states if s.is_available(now)],
            key=lambda s: s.rank_score(),
        )
        if healthy:
            return healthy[0]
        return min(states, key=lambda s: s.cooldown_until)

    def _next_ws_url(self, chain: ChainConfig) -> Optional[str]:
        ep = self._next_ws_endpoint(chain)
        return ep.url if ep is not None else None

    async def run_ws_listener(self, chain_key: str, heartbeat: HeartbeatCallback) -> None:
        """Primary real-time WebSocket subscription worker with per-endpoint circuit breaker."""
        chain = self._chains[chain_key.lower()]
        worker_name = f"ws_{chain.key}"

        if websockets is None or not chain.ws_urls:
            logger.warning(
                "WebSocket unavailable for chain; relying on block poller",
                extra={"ctx": {"chain": chain.key}},
            )
            while True:
                heartbeat("running", None)
                await asyncio.sleep(30.0)

        backoff = 2.0
        while True:
            heartbeat("running", None)
            watched, watched_wallets = await self._get_active_watch_state(chain.key)
            if not watched and not watched_wallets:
                ev = self._watchlist_events[chain.key]
                ev.clear()
                try:
                    await asyncio.wait_for(ev.wait(), timeout=20.0)
                except asyncio.TimeoutError:
                    pass
                continue

            ws_ep = self._next_ws_endpoint(chain)
            assert ws_ep is not None
            ws_url = ws_ep.url
            started = time.monotonic()
            try:
                logger.info(
                    "Connecting WebSocket listener",
                    extra={
                        "ctx": {
                            "chain": chain.key,
                            "url": ws_url,
                            "tokens": len(watched),
                            "wallets": len(watched_wallets),
                        }
                    },
                )
                async with websockets.connect(
                    ws_url,
                    ping_interval=self._ws_ping_interval,
                    ping_timeout=self._ws_ping_timeout,
                    close_timeout=5,
                    max_size=4 * 1024 * 1024,
                ) as ws:
                    connect_ms = (time.monotonic() - started) * 1000.0
                    ws_ep.consecutive_failures = 0
                    ws_ep.cooldown_until = 0.0
                    ws_ep.last_error = None
                    ws_ep.last_latency_ms = round(connect_ms, 1)
                    ws_ep.ema_latency_ms = (
                        connect_ms
                        if ws_ep.ema_latency_ms <= 0
                        else round(0.7 * ws_ep.ema_latency_ms + 0.3 * connect_ms, 1)
                    )
                    backoff = 2.0
                    heartbeat("running", None)
                    await self._subscribe_and_stream(ws, chain, watched, watched_wallets, heartbeat)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                err_str = f"WS {ws_url}: {exc}"
                ws_ep.failure_count += 1
                ws_ep.consecutive_failures += 1
                ws_ep.last_error = str(exc)[:200]
                ws_ep.cooldown_until = time.monotonic() + min(30.0 * ws_ep.consecutive_failures, 60.0) + random.uniform(0.0, 5.0)
                heartbeat("degraded", err_str[:200])
                logger.warning(
                    "WebSocket disconnected; rotating endpoint",
                    extra={
                        "ctx": {
                            "worker": worker_name,
                            "chain": chain.key,
                            "backoff_sec": backoff,
                            "error": str(exc),
                        }
                    },
                )
                await asyncio.sleep(backoff + random.uniform(0.0, 1.0))
                backoff = min(backoff * 2.0, 60.0)

    async def _subscribe_and_stream(
        self,
        ws: Any,
        chain: ChainConfig,
        watched: list[WatchedToken],
        watched_wallets: list[WatchedWallet],
        heartbeat: HeartbeatCallback,
    ) -> None:
        req_id = 1
        sub_ids: list[str] = []

        # 1. Subscribe to PairCreated across configured DEX factories
        factory_addrs = [f.factory_address for f in chain.factories]
        if factory_addrs and watched:
            await ws.send(
                json.dumps(
                    {
                        "jsonrpc": "2.0",
                        "id": req_id,
                        "method": "eth_subscribe",
                        "params": [
                            "logs",
                            {"address": factory_addrs, "topics": [TOPIC_PAIR_CREATED]},
                        ],
                    }
                )
            )
            req_id += 1

        # 2. Subscribe to Mint events on all active watched pairs
        pair_addrs = sorted(
            {t.pair_address for t in watched if t.is_active and t.pair_address}
        )
        if pair_addrs:
            await ws.send(
                json.dumps(
                    {
                        "jsonrpc": "2.0",
                        "id": req_id,
                        "method": "eth_subscribe",
                        "params": [
                            "logs",
                            {"address": pair_addrs, "topics": [TOPIC_MINT_V2]},
                        ],
                    }
                )
            )
            req_id += 1

        # 3. Subscribe to ERC-20 Transfer logs (incoming & outgoing) for watched target wallets
        if watched_wallets:
            erc20_set: set[str] = set()
            erc20_wallets: list[WatchedWallet] = []
            for w in watched_wallets:
                wallet_erc20s = [
                    normalize_address(asset.address)
                    for asset in await self.resolve_wallet_target_assets(chain.key, w.target_tokens)
                    if not asset.is_native and asset.address
                ]
                if wallet_erc20s:
                    erc20_set.update(wallet_erc20s)
                    erc20_wallets.append(w)
            erc20_list = sorted(erc20_set)
            padded_wallets = [encode_topic_address(w.wallet_address) for w in erc20_wallets]
            if erc20_list and padded_wallets:
                for topic_filter in (
                    [TOPIC_TRANSFER, None, padded_wallets],
                    [TOPIC_TRANSFER, padded_wallets, None],
                ):
                    await ws.send(
                        json.dumps(
                            {
                                "jsonrpc": "2.0",
                                "id": req_id,
                                "method": "eth_subscribe",
                                "params": [
                                    "logs",
                                    {"address": erc20_list, "topics": topic_filter},
                                ],
                            }
                        )
                    )
                    req_id += 1

        ev = self._watchlist_events[chain.key]
        ev.clear()

        while True:
            # Break out cleanly to re-subscribe whenever watchlist or target wallets change
            if ev.is_set():
                logger.info(
                    "Watchlist updated; refreshing WebSocket subscriptions",
                    extra={"ctx": {"chain": chain.key}},
                )
                return

            try:
                raw_msg = await asyncio.wait_for(ws.recv(), timeout=15.0)
            except asyncio.TimeoutError:
                heartbeat("running", None)
                continue

            heartbeat("running", None)
            msg = json.loads(raw_msg)

            if "result" in msg and isinstance(msg["result"], str):
                sub_ids.append(msg["result"])
                continue

            if msg.get("method") == "eth_subscription":
                log_obj = (msg.get("params") or {}).get("result")
                if not isinstance(log_obj, dict) or log_obj.get("removed"):
                    continue
                topics = log_obj.get("topics") or []
                if not topics:
                    continue
                topic0 = str(topics[0]).lower()
                if topic0 not in (TOPIC_PAIR_CREATED, TOPIC_MINT_V2, TOPIC_TRANSFER):
                    continue
                latest_watched, latest_wallets = await self._get_active_watch_state(chain.key)
                await self._process_log(chain, log_obj, latest_watched, latest_wallets)

    # -------------------------------------------------------------------------
    # Worker 2: Block Poller, Catch-Up & Reserve-Delta Fallback Loop
    # -------------------------------------------------------------------------
    async def _fetch_log_chunk_recursive(
        self,
        chain: ChainConfig,
        start_blk: int,
        end_blk: int,
        addresses: list[str],
        topics: list[Any],
        sem: asyncio.Semaphore,
        *,
        per_request_timeout: Optional[float] = None,
        max_split_depth: int = 5,
        _depth: int = 0,
    ) -> list[dict[str, Any]]:
        """Fetch a single block range with midpoint splitting on RPC range/limit OR timeout (`HT`) errors."""
        pool = self._rpc_pools[chain.key]
        log_filter = {
            "fromBlock": hex(start_blk),
            "toBlock": hex(end_blk),
            "address": addresses,
            "topics": topics,
        }
        try:
            async with sem:
                if per_request_timeout is not None:
                    try:
                        chunk_logs = await asyncio.wait_for(
                            pool.rpc_call(
                                "eth_getLogs",
                                [log_filter],
                                timeout_seconds=per_request_timeout,
                            ),
                            timeout=per_request_timeout + 1.0,
                        )
                    except TypeError:
                        # Fallback for test mocks whose rpc_call signature omits `timeout_seconds`
                        chunk_logs = await asyncio.wait_for(
                            pool.rpc_call("eth_getLogs", [log_filter]),
                            timeout=per_request_timeout,
                        )
                else:
                    chunk_logs = await pool.rpc_call("eth_getLogs", [log_filter])
            return chunk_logs if isinstance(chunk_logs, list) else []
        except (RPCError, asyncio.TimeoutError) as exc:
            msg = "timeout" if isinstance(exc, asyncio.TimeoutError) else str(exc).lower()
            span = end_blk - start_blk
            is_range_err = any(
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
                    "block interval",
                    "log response",
                )
            )
            is_timeout_err = isinstance(exc, asyncio.TimeoutError) or any(
                k in msg
                for k in ("timeout", "timed out", "deadline", "too large", "aborted", "hard timeout")
            )
            min_span = 10 if is_range_err else 50
            if _depth < max_split_depth and span >= min_span and (is_range_err or is_timeout_err):
                mid = start_blk + (span // 2)
                logger.warning(
                    "Splitting eth_getLogs block range due to RPC limit/timeout",
                    extra={
                        "ctx": {
                            "chain": chain.key,
                            "span": span,
                            "mid": mid,
                            "depth": _depth + 1,
                            "reason": "timeout" if is_timeout_err else "range_limit",
                        }
                    },
                )
                left, right = await asyncio.gather(
                    self._fetch_log_chunk_recursive(
                        chain,
                        start_blk,
                        mid,
                        addresses,
                        topics,
                        sem,
                        per_request_timeout=per_request_timeout,
                        max_split_depth=max_split_depth,
                        _depth=_depth + 1,
                    ),
                    self._fetch_log_chunk_recursive(
                        chain,
                        mid + 1,
                        end_blk,
                        addresses,
                        topics,
                        sem,
                        per_request_timeout=per_request_timeout,
                        max_split_depth=max_split_depth,
                        _depth=_depth + 1,
                    ),
                )
                return left + right
            raise

    async def _get_logs_adaptive(
        self,
        chain: ChainConfig,
        from_block: int,
        to_block: int,
        addresses: list[str],
        topics: list[Any],
        *,
        max_concurrency: int = 1,
        chunk_size_override: Optional[int] = None,
        per_request_timeout: Optional[float] = None,
        on_chunk: Optional[Callable[[list[dict[str, Any]]], Awaitable[None]]] = None,
        partial_ok: bool = False,
    ) -> list[dict[str, Any]]:
        """Query eth_getLogs in safe chunks with bounded concurrency, progressive callback, & auto-splitting."""
        if not addresses or from_block > to_block:
            return []

        chunk_size = (
            max(1, int(chunk_size_override))
            if chunk_size_override is not None
            else max(1, chain.max_log_block_range)
        )
        ranges: list[tuple[int, int]] = []
        cursor = from_block
        while cursor <= to_block:
            end = min(cursor + chunk_size - 1, to_block)
            ranges.append((cursor, end))
            cursor = end + 1

        sem = asyncio.Semaphore(max(1, int(max_concurrency)))

        async def _run_one(start_b: int, end_b: int) -> list[dict[str, Any]]:
            try:
                logs = await self._fetch_log_chunk_recursive(
                    chain,
                    start_b,
                    end_b,
                    addresses,
                    topics,
                    sem,
                    per_request_timeout=per_request_timeout,
                )
                if on_chunk is not None and logs:
                    await on_chunk(logs)
                return logs
            except Exception as exc:
                if partial_ok:
                    logger.warning(
                        "Skipping failed eth_getLogs chunk (partial_ok enabled)",
                        extra={
                            "ctx": {
                                "chain": chain.key,
                                "from": start_b,
                                "to": end_b,
                                "error": str(exc)[:140],
                            }
                        },
                    )
                    return []
                raise

        if max_concurrency <= 1 or len(ranges) == 1:
            results: list[dict[str, Any]] = []
            for start_b, end_b in ranges:
                results.extend(await _run_one(start_b, end_b))
            return results

        chunk_lists = await asyncio.gather(*[_run_one(s, e) for s, e in ranges])
        merged: list[dict[str, Any]] = []
        for lst in chunk_lists:
            merged.extend(lst)
        return merged

    async def _check_reserve_delta_fallback(
        self,
        chain: ChainConfig,
        watched: list[WatchedToken],
        latest_block: int,
    ) -> None:
        """Concurrently check for significant liquidity reserve jumps if logs were missed."""
        eligible = [t for t in watched if t.is_active and t.pair_address]
        if not eligible:
            return

        sem = asyncio.Semaphore(6)

        async def _check_one(tok: WatchedToken) -> None:
            assert tok.pair_address is not None
            pair_lower = tok.pair_address.lower()
            cache_key = (chain.key, pair_lower)
            async with sem:
                try:
                    info = await self._get_pair_info(chain, tok.pair_address, tok.token_address)
                    reserves_hex = await self._eth_call(
                        chain.key, tok.pair_address, SELECTOR_GET_RESERVES
                    )
                    r0, r1, _ = decode_get_reserves(reserves_hex)
                    raw_tok = r0 if info.watched_is_token0 else r1
                    raw_quote = r1 if info.watched_is_token0 else r0
                    res_tok_human = raw_to_human(raw_tok, tok.decimals)
                    res_quote_human = raw_to_human(raw_quote, info.quote_decimals)

                    prev_quote = self._last_known_quote_reserves.get(cache_key)
                    self._last_known_quote_reserves[cache_key] = res_quote_human

                    if prev_quote is None or res_quote_human <= prev_quote:
                        return

                    # Skip if a Mint event already covered this pair recently
                    last_mint_blk = self._recent_mint_blocks.get(cache_key, 0)
                    if latest_block - last_mint_blk <= 20:
                        return

                    delta_quote = res_quote_human - prev_quote
                    quote_price = await self._price_engine.get_quote_token_price_usd(
                        chain.key, info.quote_address
                    )
                    if quote_price <= 0:
                        return

                    # Only trigger fallback on substantial reserve increases (>= 15% and >= threshold)
                    pct_jump = (delta_quote / prev_quote) if prev_quote > 0 else Decimal("1")
                    est_added_usd = delta_quote * quote_price * Decimal("2")
                    if pct_jump < Decimal("0.15") or not meets_usd_threshold(
                        est_added_usd, tok.min_usd_threshold
                    ):
                        return

                    total_pool_usd, _ = calculate_pool_liquidity_usd(
                        token_reserve_human=res_tok_human,
                        quote_reserve_human=res_quote_human,
                        quote_price_usd=quote_price,
                    )

                    synthetic_tx = f"0xreserve_{chain.key}_{pair_lower[2:18]}_{latest_block}"
                    event = ProcessedEvent(
                        tx_hash=synthetic_tx,
                        log_index=0,
                        chain=chain.key,
                        token_address=tok.token_address,
                        pair_address=tok.pair_address,
                        added_native=float(delta_quote),
                        added_usd=float(est_added_usd),
                        total_pool_usd=float(total_pool_usd),
                        alert_sent=False,
                    )
                    if not await self._db.claim_event_if_new(event):
                        return

                    alert = LiquidityAlert(
                        event_type="RESERVE_INCREASE",
                        chain=chain.key,
                        chain_name=chain.name,
                        token_address=tok.token_address,
                        token_symbol=tok.symbol,
                        token_name=tok.name,
                        dex_name=tok.dex_name or "DEX V2",
                        pair_address=tok.pair_address,
                        quote_symbol=info.quote_symbol,
                        added_quote_amount=delta_quote,
                        added_token_amount=Decimal("0"),
                        added_usd=est_added_usd,
                        total_pool_usd=total_pool_usd,
                        tx_hash=synthetic_tx,
                        log_index=0,
                        block_number=latest_block,
                        explorer_url=chain.explorer_url,
                        dexscreener_chain=chain.dexscreener_chain,
                        min_usd_threshold=tok.min_usd_threshold,
                    )
                    sent = await self._dispatch_liquidity_alert_safe(alert, synthetic_tx, 0)
                    if not sent:
                        # Roll back last known reserve so the next poll pass retries if delivery failed
                        self._last_known_quote_reserves[cache_key] = prev_quote
                except Exception as exc:
                    logger.debug(
                        "Reserve-delta fallback error (isolated)",
                        extra={"ctx": {"chain": chain.key, "token": tok.symbol, "error": str(exc)}},
                    )

        await asyncio.gather(*[_check_one(t) for t in eligible], return_exceptions=True)

    async def poll_chain_once(self, chain_key: str) -> int:
        """Execute a reorg-safe catch-up & polling pass for DEX tokens and target wallets."""
        chain = self._chains[chain_key.lower()]
        watched, wallets = await self._get_active_watch_state(chain.key, force_refresh=True)
        if not watched and not wallets:
            return 0

        raw_head = await self.get_latest_block(chain.key)
        safe_head = max(0, raw_head - self._confirmation_blocks)

        async def _poll_tokens() -> None:
            if not watched:
                return
            uninitialized_ids = [
                t.id for t in watched if t.last_checked_block <= 0 and t.id is not None
            ]
            if uninitialized_ids:
                await self._db.update_last_checked_block(uninitialized_ids, safe_head)
                for t in watched:
                    if t.last_checked_block <= 0:
                        t.last_checked_block = safe_head

            min_checked = min(t.last_checked_block for t in watched)
            persisted_tok_cursor = await self._db.get_chain_cursor(chain.key, "tokens")
            effective_tok_cursor = (
                max(min_checked, persisted_tok_cursor) if persisted_tok_cursor > 0 else min_checked
            )
            if effective_tok_cursor >= safe_head:
                return

            from_block = max(effective_tok_cursor + 1, safe_head - self._max_catchup_blocks)
            factory_addrs = [f.factory_address for f in chain.factories]
            pair_addrs = sorted({t.pair_address for t in watched if t.pair_address})

            async def _fetch_pairs() -> list[dict[str, Any]]:
                if not factory_addrs:
                    return []
                return await self._get_logs_adaptive(
                    chain, from_block, safe_head, factory_addrs, [TOPIC_PAIR_CREATED]
                )

            async def _fetch_mints() -> list[dict[str, Any]]:
                if not pair_addrs:
                    return []
                return await self._get_logs_adaptive(
                    chain, from_block, safe_head, pair_addrs, [TOPIC_MINT_V2]
                )

            pair_res, mint_res = await asyncio.gather(
                _fetch_pairs(), _fetch_mints(), return_exceptions=True
            )
            tokens_poll_ok = True
            if isinstance(pair_res, Exception):
                tokens_poll_ok = False
                logger.warning(
                    "Factory PairCreated poll failed; retaining block cursor for retry",
                    extra={"ctx": {"chain": chain.key, "error": str(pair_res)}},
                )
            else:
                for log in pair_res:
                    await self._process_log(chain, log, watched)

            if isinstance(mint_res, Exception):
                tokens_poll_ok = False
                logger.warning(
                    "Pair Mint poll failed; retaining block cursor for retry",
                    extra={"ctx": {"chain": chain.key, "error": str(mint_res)}},
                )
            else:
                for log in mint_res:
                    await self._process_log(chain, log, watched)

            if self._reserve_delta_fallback and pair_addrs:
                await self._check_reserve_delta_fallback(chain, watched, safe_head)

            if tokens_poll_ok:
                active_ids = [t.id for t in watched if t.id is not None]
                if active_ids:
                    await self._db.update_last_checked_block(active_ids, safe_head)
                try:
                    await self._db.set_chain_cursor(chain.key, "tokens", safe_head)
                except Exception:
                    pass

        async def _poll_wallets() -> None:
            if not wallets:
                return
            await self.poll_wallets_once(chain.key, latest_block=raw_head)

        # Isolate token polling and wallet polling so one failure never stalls the other
        token_err, wallet_err = await asyncio.gather(
            _poll_tokens(), _poll_wallets(), return_exceptions=True
        )
        if isinstance(token_err, Exception):
            logger.warning(
                "Token polling error (isolated)",
                extra={"ctx": {"chain": chain.key, "error": str(token_err)}},
            )
        if isinstance(wallet_err, Exception):
            logger.warning(
                "Wallet polling error (isolated)",
                extra={"ctx": {"chain": chain.key, "error": str(wallet_err)}},
            )

        return safe_head

    async def run_block_poller(self, chain_key: str, heartbeat: HeartbeatCallback) -> None:
        """Continuous catch-up and fallback polling loop for one EVM chain."""
        chain = self._chains[chain_key.lower()]
        while True:
            try:
                await self.poll_chain_once(chain.key)
                heartbeat("running", None)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                err_msg = str(exc)[:200]
                heartbeat("degraded", err_msg)
                logger.warning(
                    "Block poller cycle failed; will retry",
                    extra={"ctx": {"chain": chain.key, "error": err_msg}},
                )
            await asyncio.sleep(self._poll_interval)

"""High-accuracy multi-chain EVM liquidity monitor with WS fast path and polling fallback."""

from __future__ import annotations

import asyncio
import json
import logging
import re
import time
from dataclasses import dataclass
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
    ZERO_ADDRESS,
)
from bot.models import (
    ChainConfig,
    DiscoveredPair,
    LiquidityAlert,
    LiquiditySnapshot,
    ProcessedEvent,
    TokenMetadata,
    WatchedToken,
)
from bot.price_engine import (
    PriceEngine,
    calculate_added_liquidity_usd,
    calculate_pool_liquidity_usd,
    raw_to_human,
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

    def is_available(self, now: float) -> bool:
        return now >= self.cooldown_until


class RPCFailoverPool:
    """Manages multiple HTTP JSON-RPC endpoints per chain with automatic failover."""

    def __init__(
        self,
        chain_key: str,
        rpc_urls: list[str],
        timeout_seconds: float = 12.0,
        cooldown_seconds: float = 30.0,
    ) -> None:
        self.chain_key = chain_key
        self._endpoints = [_EndpointState(url=u) for u in rpc_urls if u]
        self._timeout = timeout_seconds
        self._cooldown = cooldown_seconds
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
        if not self._endpoints:
            return []
        now = time.monotonic()
        n = len(self._endpoints)
        rotated = [self._endpoints[(self._cursor + i) % n] for i in range(n)]
        healthy = [ep for ep in rotated if ep.is_available(now)]
        cooling = sorted(
            [ep for ep in rotated if not ep.is_available(now)],
            key=lambda e: e.cooldown_until,
        )
        return healthy + cooling

    def _mark_failure(self, ep: _EndpointState, error_msg: str) -> None:
        ep.failure_count += 1
        ep.consecutive_failures += 1
        ep.last_error = error_msg[:200]
        backoff = min(self._cooldown * (2 ** min(ep.consecutive_failures - 1, 3)), 300.0)
        ep.cooldown_until = time.monotonic() + backoff

    def _mark_success(self, ep: _EndpointState, latency_ms: float) -> None:
        ep.consecutive_failures = 0
        ep.cooldown_until = 0.0
        ep.last_error = None
        ep.last_latency_ms = round(latency_ms, 1)

    async def rpc_call(self, method: str, params: list[Any]) -> Any:
        """Execute a JSON-RPC method with automatic failover across all endpoints."""
        if not self._endpoints:
            raise RPCError(f"No HTTP RPC URLs configured for chain '{self.chain_key}'", retryable=False)
        if aiohttp is None:
            raise RPCError("aiohttp is required for HTTP RPC calls", retryable=False)
        if self._session is None or self._session.closed:
            await self.start()
        assert self._session is not None

        candidates = self._ordered_candidates()
        last_error: Optional[Exception] = None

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
                async with self._session.post(ep.url, json=payload) as resp:
                    latency_ms = (time.monotonic() - started) * 1000.0
                    if resp.status == 429:
                        self._mark_failure(ep, "HTTP 429 rate limited")
                        last_error = RPCError(f"Rate limited on {ep.url}", code=429)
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
                        # Execution reverted is a deterministic contract error, not an endpoint outage
                        lowered = err_msg.lower()
                        if "revert" in lowered or "execution reverted" in lowered:
                            self._mark_success(ep, latency_ms)
                            raise RPCError(err_msg, code=err_code, retryable=False)
                        if "range" in lowered or "limit" in lowered or "too many" in lowered:
                            raise RPCError(err_msg, code=err_code, retryable=True)

                        self._mark_failure(ep, f"RPC {err_code}: {err_msg}")
                        last_error = RPCError(err_msg, code=err_code)
                        continue

                    self._mark_success(ep, latency_ms)
                    # Stick with healthy primary endpoint
                    self._cursor = self._endpoints.index(ep)
                    return data.get("result")

            except RPCError as exc:
                if not exc.retryable:
                    raise
                last_error = exc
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
                "total_requests": ep.total_requests,
                "failure_count": ep.failure_count,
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
        poll_interval_seconds: float = 8.0,
        ws_ping_interval_seconds: float = 20.0,
        ws_ping_timeout_seconds: float = 15.0,
        rpc_timeout_seconds: float = 12.0,
        rpc_cooldown_seconds: float = 30.0,
        max_catchup_blocks: int = 2000,
        reserve_delta_fallback_enabled: bool = True,
    ) -> None:
        self._chains = chains
        self._db = db
        self._price_engine = price_engine
        self._alert_callback = alert_callback
        self._poll_interval = poll_interval_seconds
        self._ws_ping_interval = ws_ping_interval_seconds
        self._ws_ping_timeout = ws_ping_timeout_seconds
        self._max_catchup_blocks = max_catchup_blocks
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
        self._watchlist_events: dict[str, asyncio.Event] = {
            key: asyncio.Event() for key in chains
        }
        self._pair_info_cache: dict[tuple[str, str], _PairInfoCache] = {}
        self._token_meta_cache: dict[tuple[str, str], TokenMetadata] = {}
        self._last_known_quote_reserves: dict[tuple[str, str], Decimal] = {}
        self._recent_mint_blocks: dict[tuple[str, str], int] = {}

        # Register Chainlink on-chain oracle callback in PriceEngine
        self._price_engine.set_onchain_oracle(self.fetch_chainlink_price)

    async def start(self) -> None:
        for pool in self._rpc_pools.values():
            await pool.start()

    async def close(self) -> None:
        for pool in self._rpc_pools.values():
            await pool.close()

    def notify_watchlist_changed(self, chain_key: Optional[str] = None) -> None:
        """Signal WebSocket listeners to immediately update subscriptions."""
        if chain_key and chain_key.lower() in self._watchlist_events:
            self._watchlist_events[chain_key.lower()].set()
        else:
            for ev in self._watchlist_events.values():
                ev.set()

    def get_rpc_health(self) -> dict[str, list[dict[str, Any]]]:
        return {k: pool.get_health_summary() for k, pool in self._rpc_pools.items()}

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
        """Fetch ERC-20 symbol, name, and decimals with graceful fallbacks."""
        chain_key = chain_key.lower()
        norm_addr = normalize_address(token_address)
        cache_key = (chain_key, norm_addr.lower())
        if cache_key in self._token_meta_cache:
            return self._token_meta_cache[cache_key]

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
        self._token_meta_cache[cache_key] = meta
        return meta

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
        if cache_key in self._pair_info_cache:
            return self._pair_info_cache[cache_key]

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
        self._pair_info_cache[cache_key] = info
        return info

    async def discover_pairs_for_token(
        self, chain_key: str, token_address: str
    ) -> list[DiscoveredPair]:
        """Scan all configured DEX factories on `chain_key` for existing liquidity pairs."""
        chain = self._chains[chain_key.lower()]
        norm_token = normalize_address(token_address)
        token_meta = await self.fetch_token_metadata(chain.key, norm_token)

        discovered: list[DiscoveredPair] = []
        seen_pairs: set[str] = set()

        async def _probe(dex_name: str, factory_addr: str, quote_addr: str) -> None:
            if quote_addr.lower() == norm_token.lower():
                return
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
        return discovered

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
    ) -> None:
        """Process a single PairCreated or Mint log with per-event error isolation."""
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
            sent = await self._alert_callback(alert)
            if sent:
                await self._db.mark_event_alert_sent(tx_hash, log_index, True)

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

            meets_threshold = float(added_usd) >= float(tok.min_usd_threshold)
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
            sent = await self._alert_callback(alert)
            if sent:
                await self._db.mark_event_alert_sent(tx_hash, log_index, True)

    # -------------------------------------------------------------------------
    # Worker 1: WebSocket Real-Time Event Subscription Listener
    # -------------------------------------------------------------------------
    def _next_ws_url(self, chain: ChainConfig) -> Optional[str]:
        if not chain.ws_urls:
            return None
        idx = self._ws_cursors.get(chain.key, 0) % len(chain.ws_urls)
        url = chain.ws_urls[idx]
        self._ws_cursors[chain.key] = (idx + 1) % len(chain.ws_urls)
        return url

    async def run_ws_listener(self, chain_key: str, heartbeat: HeartbeatCallback) -> None:
        """Primary real-time WebSocket subscription worker for a single chain."""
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
            watched = await self._db.list_watched_tokens(chain=chain.key, active_only=True)
            if not watched:
                # Idle gracefully until admin adds an active token on this chain
                ev = self._watchlist_events[chain.key]
                ev.clear()
                try:
                    await asyncio.wait_for(ev.wait(), timeout=20.0)
                except asyncio.TimeoutError:
                    pass
                continue

            ws_url = self._next_ws_url(chain)
            assert ws_url is not None
            try:
                logger.info(
                    "Connecting WebSocket listener",
                    extra={"ctx": {"chain": chain.key, "url": ws_url, "tokens": len(watched)}},
                )
                async with websockets.connect(
                    ws_url,
                    ping_interval=self._ws_ping_interval,
                    ping_timeout=self._ws_ping_timeout,
                    close_timeout=5,
                    max_size=4 * 1024 * 1024,
                ) as ws:
                    backoff = 2.0
                    heartbeat("running", None)
                    await self._subscribe_and_stream(ws, chain, watched, heartbeat)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                err_str = f"WS {ws_url}: {exc}"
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
                await asyncio.sleep(backoff)
                backoff = min(backoff * 2.0, 60.0)

    async def _subscribe_and_stream(
        self,
        ws: Any,
        chain: ChainConfig,
        watched: list[WatchedToken],
        heartbeat: HeartbeatCallback,
    ) -> None:
        req_id = 1
        sub_ids: list[str] = []

        # 1. Subscribe to PairCreated across configured DEX factories
        factory_addrs = [f.factory_address for f in chain.factories]
        if factory_addrs:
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

        ev = self._watchlist_events[chain.key]
        ev.clear()

        while True:
            # Break out cleanly to re-subscribe whenever watchlist changes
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
                if isinstance(log_obj, dict):
                    # Refresh watched tokens list from DB to stay consistent
                    latest_watched = await self._db.list_watched_tokens(
                        chain=chain.key, active_only=True
                    )
                    await self._process_log(chain, log_obj, latest_watched)

    # -------------------------------------------------------------------------
    # Worker 2: Block Poller, Catch-Up & Reserve-Delta Fallback Loop
    # -------------------------------------------------------------------------
    async def _get_logs_adaptive(
        self,
        chain: ChainConfig,
        from_block: int,
        to_block: int,
        addresses: list[str],
        topics: list[str],
    ) -> list[dict[str, Any]]:
        """Query eth_getLogs in safe chunks, splitting recursively if RPC rejects range size."""
        if not addresses or from_block > to_block:
            return []

        pool = self._rpc_pools[chain.key]
        results: list[dict[str, Any]] = []
        chunk_size = max(1, chain.max_log_block_range)
        cursor = from_block

        while cursor <= to_block:
            end = min(cursor + chunk_size - 1, to_block)
            log_filter = {
                "fromBlock": hex(cursor),
                "toBlock": hex(end),
                "address": addresses,
                "topics": topics,
            }
            try:
                chunk_logs = await pool.rpc_call("eth_getLogs", [log_filter])
                if isinstance(chunk_logs, list):
                    results.extend(chunk_logs)
                cursor = end + 1
            except RPCError as exc:
                msg = str(exc).lower()
                if chunk_size > 10 and ("range" in msg or "limit" in msg or "too many" in msg):
                    chunk_size = max(10, chunk_size // 2)
                    logger.warning(
                        "Shrinking eth_getLogs block chunk size due to RPC limit",
                        extra={"ctx": {"chain": chain.key, "new_chunk_size": chunk_size}},
                    )
                    continue
                raise

        return results

    async def _check_reserve_delta_fallback(
        self,
        chain: ChainConfig,
        watched: list[WatchedToken],
        latest_block: int,
    ) -> None:
        """Fallback check for significant liquidity reserve jumps if logs were missed."""
        for tok in watched:
            if not tok.is_active or not tok.pair_address:
                continue
            pair_lower = tok.pair_address.lower()
            cache_key = (chain.key, pair_lower)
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
                    continue

                # Skip if a Mint event already covered this pair recently
                last_mint_blk = self._recent_mint_blocks.get(cache_key, 0)
                if latest_block - last_mint_blk <= 20:
                    continue

                delta_quote = res_quote_human - prev_quote
                quote_price = await self._price_engine.get_quote_token_price_usd(
                    chain.key, info.quote_address
                )
                if quote_price <= 0:
                    continue

                # Only trigger fallback on substantial reserve increases (>= 15% and >= threshold)
                pct_jump = (delta_quote / prev_quote) if prev_quote > 0 else Decimal("1")
                est_added_usd = delta_quote * quote_price * Decimal("2")
                if pct_jump < Decimal("0.15") or float(est_added_usd) < float(tok.min_usd_threshold):
                    continue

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
                    continue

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
                sent = await self._alert_callback(alert)
                if sent:
                    await self._db.mark_event_alert_sent(synthetic_tx, 0, True)
            except Exception as exc:
                logger.debug(
                    "Reserve-delta fallback error (isolated)",
                    extra={"ctx": {"chain": chain.key, "token": tok.symbol, "error": str(exc)}},
                )

    async def poll_chain_once(self, chain_key: str) -> int:
        """Execute a single catch-up & polling pass for `chain_key`. Returns latest block."""
        chain = self._chains[chain_key.lower()]
        watched = await self._db.list_watched_tokens(chain=chain.key, active_only=True)
        if not watched:
            return 0

        latest_block = await self.get_latest_block(chain.key)

        # Initialize newly added tokens that have last_checked_block == 0
        uninitialized_ids = [t.id for t in watched if t.last_checked_block <= 0 and t.id is not None]
        if uninitialized_ids:
            await self._db.update_last_checked_block(uninitialized_ids, latest_block)
            for t in watched:
                if t.last_checked_block <= 0:
                    t.last_checked_block = latest_block

        min_checked = min(t.last_checked_block for t in watched)
        if min_checked >= latest_block:
            return latest_block

        from_block = max(min_checked + 1, latest_block - self._max_catchup_blocks)

        # 1. Fetch PairCreated logs from factories if any active tokens are watched
        factory_addrs = [f.factory_address for f in chain.factories]
        if factory_addrs:
            try:
                pair_logs = await self._get_logs_adaptive(
                    chain, from_block, latest_block, factory_addrs, [TOPIC_PAIR_CREATED]
                )
                for log in pair_logs:
                    await self._process_log(chain, log, watched)
            except Exception as exc:
                logger.warning(
                    "Factory PairCreated poll failed",
                    extra={"ctx": {"chain": chain.key, "error": str(exc)}},
                )

        # 2. Fetch Mint logs on all active watched pairs
        pair_addrs = sorted({t.pair_address for t in watched if t.pair_address})
        if pair_addrs:
            try:
                mint_logs = await self._get_logs_adaptive(
                    chain, from_block, latest_block, pair_addrs, [TOPIC_MINT_V2]
                )
                for log in mint_logs:
                    await self._process_log(chain, log, watched)
            except Exception as exc:
                logger.warning(
                    "Pair Mint poll failed",
                    extra={"ctx": {"chain": chain.key, "error": str(exc)}},
                )

        # 3. Optional reserve-delta fallback check
        if self._reserve_delta_fallback and pair_addrs:
            await self._check_reserve_delta_fallback(chain, watched, latest_block)

        # 4. Persist synced block checkpoint for all active tokens on this chain
        active_ids = [t.id for t in watched if t.id is not None]
        if active_ids:
            await self._db.update_last_checked_block(active_ids, latest_block)

        return latest_block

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

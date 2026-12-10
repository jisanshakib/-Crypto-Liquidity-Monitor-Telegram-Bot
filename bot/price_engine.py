"""Multi-source USD price oracle with TTL caching, fallbacks, and liquidity math."""

from __future__ import annotations

import asyncio
import logging
import random
import time
from dataclasses import dataclass
from decimal import Decimal, InvalidOperation
from typing import Any, Awaitable, Callable, Optional

from bot.models import ChainConfig

try:
    import aiohttp
except ImportError:  # pragma: no cover
    aiohttp = None  # type: ignore[assignment]

logger = logging.getLogger("bot.price_engine")

OnChainOracleFn = Callable[[str, str], Awaitable[Optional[Decimal]]]

DEFILLAMA_CHAIN_MAP = {
    "bsc": "bsc",
    "base": "base",
    "ethereum": "ethereum",
    "arbitrum": "arbitrum",
    "polygon": "polygon",
}


@dataclass
class _CachedPrice:
    price_usd: Decimal
    source: str
    fetched_at: float


class PriceEngine:
    """Fetches and caches native/token USD prices with multi-provider failover.

    Provider priority for native assets:
      1. DefiLlama Coins API (fast, generous rate limit)
      2. CoinGecko Simple Price API (optional API key support)
      3. On-chain Chainlink USD Price Feed (decentralized fallback)
      4. Last known cached price (stale-while-error fallback)
    """

    def __init__(
        self,
        chains: dict[str, ChainConfig],
        cache_ttl_seconds: float = 60.0,
        coingecko_api_key: Optional[str] = None,
        timeout_seconds: float = 10.0,
        onchain_oracle_fn: Optional[OnChainOracleFn] = None,
    ) -> None:
        self._chains = chains
        self._ttl = cache_ttl_seconds
        self._coingecko_api_key = coingecko_api_key
        self._timeout = timeout_seconds
        self._onchain_oracle_fn = onchain_oracle_fn
        self._session: Optional[Any] = None
        self._cache: dict[str, _CachedPrice] = {}
        self._locks: dict[str, asyncio.Lock] = {}

    def set_onchain_oracle(self, fn: OnChainOracleFn) -> None:
        """Register an async callback `(chain_key, feed_address) -> Decimal | None`."""
        self._onchain_oracle_fn = fn

    async def start(self) -> None:
        if aiohttp is not None and (self._session is None or self._session.closed):
            timeout = aiohttp.ClientTimeout(total=self._timeout)
            self._session = aiohttp.ClientSession(
                timeout=timeout,
                headers={"Accept": "application/json", "User-Agent": "LiquidityRadarBot/1.0"},
            )

    async def close(self) -> None:
        if self._session is not None and not self._session.closed:
            await self._session.close()
            self._session = None

    def _get_lock(self, key: str) -> asyncio.Lock:
        lock = self._locks.get(key)
        if lock is None:
            # Prune idle locks if cache grew large over long 24/7 uptime
            if len(self._locks) >= 2000:
                for old_k in [k for k, lk in list(self._locks.items()) if not lk.locked()][:500]:
                    self._locks.pop(old_k, None)
            lock = asyncio.Lock()
            self._locks[key] = lock
        return lock

    def _get_fresh_cached(self, key: str) -> Optional[Decimal]:
        entry = self._cache.get(key)
        if entry and (time.monotonic() - entry.fetched_at) <= self._ttl:
            return entry.price_usd
        return None

    def invalidate_cache(self, key: Optional[str] = None) -> None:
        """Clear a specific cached price entry or the entire price cache."""
        if key is None:
            self._cache.clear()
        else:
            self._cache.pop(key, None)

    def _set_cache(self, key: str, price: Decimal, source: str) -> Decimal:
        if len(self._cache) >= 2000 and key not in self._cache:
            # Evict oldest entry to keep memory strictly bounded 24/7
            oldest_key = min(self._cache.items(), key=lambda item: item[1].fetched_at)[0]
            self._cache.pop(oldest_key, None)
        self._cache[key] = _CachedPrice(
            price_usd=price,
            source=source,
            fetched_at=time.monotonic(),
        )
        return price

    async def get_native_price_usd(self, chain_key: str) -> Decimal:
        """Return USD price for a chain's native asset (BNB, ETH, POL, etc.)."""
        chain = self._chains.get(chain_key.lower())
        if chain is None:
            return Decimal("0")

        cache_key = f"native:{chain.coingecko_native_id}"
        cached = self._get_fresh_cached(cache_key)
        if cached is not None:
            return cached

        async with self._get_lock(cache_key):
            cached = self._get_fresh_cached(cache_key)
            if cached is not None:
                return cached

            # 1. DefiLlama
            price = await self._fetch_defillama_price(chain.defillama_native_key)
            if price and price > 0:
                return self._set_cache(cache_key, price, "defillama")

            # 2. CoinGecko
            price = await self._fetch_coingecko_price(chain.coingecko_native_id)
            if price and price > 0:
                return self._set_cache(cache_key, price, "coingecko")

            # 3. On-chain Chainlink oracle
            if self._onchain_oracle_fn and chain.chainlink_native_usd_feed:
                try:
                    price = await self._onchain_oracle_fn(
                        chain.key, chain.chainlink_native_usd_feed
                    )
                    if price and price > 0:
                        return self._set_cache(cache_key, price, "chainlink")
                except Exception as exc:
                    logger.warning(
                        "Chainlink price fallback failed",
                        extra={"ctx": {"chain": chain.key, "error": str(exc)}},
                    )

            # 4. Stale cache fallback
            stale = self._cache.get(cache_key)
            if stale and stale.price_usd > 0:
                logger.warning(
                    "All price providers failed; using stale cached native price",
                    extra={
                        "ctx": {
                            "chain": chain.key,
                            "price_usd": str(stale.price_usd),
                            "age_sec": round(time.monotonic() - stale.fetched_at, 1),
                        }
                    },
                )
                return stale.price_usd

            logger.error("Unable to resolve native USD price", extra={"ctx": {"chain": chain.key}})
            return Decimal("0")

    async def get_quote_token_price_usd(self, chain_key: str, token_address: str) -> Decimal:
        """Resolve USD price for a quote asset (stablecoin, wrapped native, or ERC-20)."""
        chain = self._chains.get(chain_key.lower())
        if chain is None:
            return Decimal("0")

        addr_lower = token_address.lower()

        # Instant lookup for known stablecoins
        if addr_lower in chain.stablecoins:
            return Decimal("1.0")

        # Wrapped native asset
        if addr_lower == chain.wrapped_native.lower():
            return await self.get_native_price_usd(chain.key)

        return await self.get_token_price_usd(chain.key, token_address)

    async def get_token_price_usd(self, chain_key: str, token_address: str) -> Decimal:
        """Fetch USD price for an arbitrary ERC-20 token via DefiLlama / DexScreener."""
        chain = self._chains.get(chain_key.lower())
        if chain is None:
            return Decimal("0")

        addr_lower = token_address.lower()
        cache_key = f"token:{chain.key}:{addr_lower}"
        cached = self._get_fresh_cached(cache_key)
        if cached is not None:
            return cached

        async with self._get_lock(cache_key):
            cached = self._get_fresh_cached(cache_key)
            if cached is not None:
                return cached

            llama_chain = DEFILLAMA_CHAIN_MAP.get(chain.key, chain.key)
            price = await self._fetch_defillama_price(f"{llama_chain}:{addr_lower}")
            if price and price > 0:
                return self._set_cache(cache_key, price, "defillama")

            price = await self._fetch_dexscreener_price(chain.dexscreener_chain, addr_lower)
            if price and price > 0:
                return self._set_cache(cache_key, price, "dexscreener")

            stale = self._cache.get(cache_key)
            if stale and stale.price_usd > 0:
                return stale.price_usd

            return Decimal("0")

    async def _http_get_json(
        self,
        url: str,
        *,
        params: Optional[dict[str, str]] = None,
        headers: Optional[dict[str, str]] = None,
        max_attempts: int = 2,
    ) -> Optional[Any]:
        """Execute an HTTP GET JSON call with graceful jittered backoff on HTTP 429/5xx."""
        if aiohttp is None:
            return None
        if self._session is None or self._session.closed:
            await self.start()
        assert self._session is not None

        for attempt in range(1, max_attempts + 1):
            try:
                async with self._session.get(url, params=params, headers=headers) as resp:
                    if resp.status == 200:
                        return await resp.json(content_type=None)
                    if resp.status in (429, 500, 502, 503, 504) and attempt < max_attempts:
                        retry_after = resp.headers.get("Retry-After")
                        base = float(retry_after) if (retry_after and retry_after.isdigit()) else 0.75 * (2 ** (attempt - 1))
                        await asyncio.sleep(min(base, 4.0) + random.uniform(0.05, 0.35))
                        continue
                    return None
            except Exception:
                if attempt < max_attempts:
                    await asyncio.sleep(0.5 * attempt + random.uniform(0.05, 0.25))
                    continue
                return None
        return None

    async def _fetch_defillama_price(self, coin_key: str) -> Optional[Decimal]:
        url = f"https://coins.llama.fi/prices/current/{coin_key}"
        try:
            data = await self._http_get_json(url)
            coin = (data or {}).get("coins", {}).get(coin_key)
            if coin and coin.get("price") is not None:
                return to_decimal(coin["price"])
        except Exception as exc:
            logger.debug(
                "DefiLlama price lookup failed",
                extra={"ctx": {"coin_key": coin_key, "error": str(exc)}},
            )
        return None

    async def _fetch_coingecko_price(self, coingecko_id: str) -> Optional[Decimal]:
        url = "https://api.coingecko.com/api/v3/simple/price"
        params = {"ids": coingecko_id, "vs_currencies": "usd"}
        headers: dict[str, str] = {}
        if self._coingecko_api_key:
            headers["x-cg-demo-api-key"] = self._coingecko_api_key

        try:
            data = await self._http_get_json(url, params=params, headers=headers)
            usd = (data or {}).get(coingecko_id, {}).get("usd")
            if usd is not None:
                return to_decimal(usd)
        except Exception as exc:
            logger.debug(
                "CoinGecko price lookup failed",
                extra={"ctx": {"id": coingecko_id, "error": str(exc)}},
            )
        return None

    async def _fetch_dexscreener_price(
        self, dexscreener_chain: str, token_address: str
    ) -> Optional[Decimal]:
        url = f"https://api.dexscreener.com/latest/dex/tokens/{token_address}"
        try:
            data = await self._http_get_json(url)
            pairs = (data or {}).get("pairs") or []
            matching = [
                p
                for p in pairs
                if str(p.get("chainId", "")).lower() == dexscreener_chain.lower()
                and p.get("priceUsd")
            ]
            if not matching:
                matching = [p for p in pairs if p.get("priceUsd")]
            if not matching:
                return None
            # Choose highest-liquidity pair for the cleanest reference price
            best = max(
                matching,
                key=lambda p: to_decimal((p.get("liquidity") or {}).get("usd")),
            )
            return to_decimal(best.get("priceUsd"))
        except Exception as exc:
            logger.debug(
                "DexScreener price lookup failed",
                extra={"ctx": {"token": token_address, "error": str(exc)}},
            )
        return None


# -----------------------------------------------------------------------------
# Pure Liquidity Valuation Helpers (Decimal-safe)
# -----------------------------------------------------------------------------


def to_decimal(value: Any, default: Decimal = Decimal("0")) -> Decimal:
    """Safely convert numeric or string inputs into a finite Decimal without binary float drift."""
    if value is None:
        return default
    if isinstance(value, Decimal):
        return value if value.is_finite() else default
    try:
        dec = Decimal(str(value).strip())
        return dec if dec.is_finite() else default
    except (InvalidOperation, ValueError, TypeError):
        return default


def meets_usd_threshold(amount_usd: Decimal | float | int, threshold_usd: Decimal | float | int) -> bool:
    """Exact Decimal threshold comparison (`amount_usd >= threshold_usd`)."""
    return to_decimal(amount_usd) >= to_decimal(threshold_usd)


def raw_to_human(raw_amount: int, decimals: int) -> Decimal:
    """Convert raw EVM uint256 token amount into human-readable Decimal."""
    if raw_amount <= 0:
        return Decimal("0")
    scale = Decimal(10) ** max(0, int(decimals))
    return Decimal(raw_amount) / scale


def calculate_pool_liquidity_usd(
    *,
    token_reserve_human: Decimal,
    quote_reserve_human: Decimal,
    quote_price_usd: Decimal,
    fallback_token_price_usd: Decimal = Decimal("0"),
) -> tuple[Decimal, Decimal]:
    """Compute `(total_pool_usd, implied_token_price_usd)` for a V2 constant-product pool.

    In a 50/50 constant-product AMM, total pool liquidity equals `2 * quote_reserve * quote_price`.
    """
    if quote_price_usd > 0 and quote_reserve_human > 0:
        quote_side_usd = quote_reserve_human * quote_price_usd
        total_pool_usd = quote_side_usd * Decimal("2")
        token_price_usd = (
            quote_side_usd / token_reserve_human
            if token_reserve_human > 0
            else Decimal("0")
        )
        return total_pool_usd, token_price_usd

    if fallback_token_price_usd > 0 and token_reserve_human > 0:
        token_side_usd = token_reserve_human * fallback_token_price_usd
        return token_side_usd * Decimal("2"), fallback_token_price_usd

    return Decimal("0"), Decimal("0")


def calculate_added_liquidity_usd(
    *,
    added_token_human: Decimal,
    added_quote_human: Decimal,
    quote_price_usd: Decimal,
    implied_token_price_usd: Decimal = Decimal("0"),
) -> Decimal:
    """Compute exact USD value of liquidity added in a DEX Mint event.

    Uses both sides (`added_quote * quote_price + added_token * token_price`) when
    an implied token price is available from current pool reserves, falling back to
    `2 * added_quote * quote_price` for initial pool mints.
    """
    if quote_price_usd <= 0:
        if implied_token_price_usd > 0 and added_token_human > 0:
            return added_token_human * implied_token_price_usd * Decimal("2")
        return Decimal("0")

    quote_added_usd = added_quote_human * quote_price_usd
    if implied_token_price_usd > 0 and added_token_human > 0:
        token_added_usd = added_token_human * implied_token_price_usd
        return quote_added_usd + token_added_usd

    return quote_added_usd * Decimal("2")

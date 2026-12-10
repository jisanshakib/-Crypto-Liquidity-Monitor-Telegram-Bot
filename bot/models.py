"""Core domain data models shared across all bot subsystems."""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime, timezone
from decimal import Decimal
from typing import Any, Optional


def utc_now() -> datetime:
    return datetime.now(timezone.utc)


def utc_now_iso() -> str:
    return utc_now().isoformat()


@dataclass
class TrackedAsset:
    """Inbuilt or env-configured asset (native coin or ERC-20 token) on an EVM chain."""

    key: str  # "NATIVE" or lowercase contract address "0x..."
    symbol: str
    name: str
    decimals: int = 18
    address: Optional[str] = None  # None for native asset
    is_native: bool = False
    is_stablecoin: bool = False


@dataclass
class DexFactoryConfig:
    """Configuration for a Uniswap V2-compatible DEX factory on a chain."""

    name: str
    factory_address: str
    router_address: Optional[str] = None
    version: str = "v2"


@dataclass
class ChainConfig:
    """Configuration for an EVM blockchain network."""

    key: str  # e.g., "bsc", "base", "ethereum"
    name: str  # e.g., "BNB Smart Chain"
    chain_id: int
    native_symbol: str  # e.g., "BNB", "ETH"
    wrapped_native: str  # Checksummed WBNB / WETH address
    coingecko_native_id: str  # e.g., "binancecoin", "ethereum"
    defillama_native_key: str  # e.g., "coingecko:binancecoin"
    dexscreener_chain: str  # e.g., "bsc", "base", "ethereum"
    explorer_url: str  # e.g., "https://bscscan.com"
    rpc_urls: list[str] = field(default_factory=list)
    ws_urls: list[str] = field(default_factory=list)
    factories: list[DexFactoryConfig] = field(default_factory=list)
    stablecoins: dict[str, tuple[str, int]] = field(default_factory=dict)  # lower_addr -> (symbol, decimals)
    quote_tokens: list[str] = field(default_factory=list)  # Ordered priority list of quote addresses for pair discovery
    chainlink_native_usd_feed: Optional[str] = None
    block_time_seconds: float = 3.0
    max_log_block_range: int = 500
    builtin_tokens: dict[str, TrackedAsset] = field(default_factory=dict)  # key ("NATIVE" | lower_addr) -> TrackedAsset


@dataclass
class TokenMetadata:
    """On-chain ERC-20 token metadata."""

    address: str
    symbol: str
    name: str
    decimals: int


@dataclass
class DiscoveredPair:
    """A DEX liquidity pair discovered on-chain for a token."""

    chain: str
    pair_address: str
    dex_name: str
    token0: str
    token1: str
    quote_address: str
    quote_symbol: str
    quote_decimals: int
    reserve_token: Decimal = Decimal("0")
    reserve_quote: Decimal = Decimal("0")
    total_liquidity_usd: Decimal = Decimal("0")


@dataclass
class WatchedToken:
    """Row representation of the `watched_tokens` Supabase table."""

    chain: str
    token_address: str
    symbol: str
    name: str
    decimals: int = 18
    pair_address: Optional[str] = None
    dex_name: Optional[str] = None
    min_usd_threshold: float = 1000.0
    is_active: bool = True
    last_checked_block: int = 0
    id: Optional[int] = None
    created_at: Optional[str] = None
    updated_at: Optional[str] = None

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> "WatchedToken":
        return cls(
            id=data.get("id"),
            chain=str(data["chain"]).lower(),
            token_address=str(data["token_address"]),
            symbol=str(data.get("symbol") or "UNKNOWN"),
            name=str(data.get("name") or "Unknown Token"),
            decimals=int(data.get("decimals") if data.get("decimals") is not None else 18),
            pair_address=data.get("pair_address") or None,
            dex_name=data.get("dex_name") or None,
            min_usd_threshold=float(data.get("min_usd_threshold") or 0.0),
            is_active=bool(data.get("is_active", True)),
            last_checked_block=int(data.get("last_checked_block") or 0),
            created_at=data.get("created_at"),
            updated_at=data.get("updated_at"),
        )

    def to_insert_dict(self) -> dict[str, Any]:
        return {
            "chain": self.chain.lower(),
            "token_address": self.token_address,
            "symbol": self.symbol,
            "name": self.name,
            "decimals": self.decimals,
            "pair_address": self.pair_address,
            "dex_name": self.dex_name,
            "min_usd_threshold": float(self.min_usd_threshold),
            "is_active": self.is_active,
            "last_checked_block": int(self.last_checked_block),
            "updated_at": utc_now_iso(),
        }


@dataclass
class ProcessedEvent:
    """Row representation of the `processed_events` Supabase table."""

    tx_hash: str
    log_index: int
    chain: str
    token_address: str
    pair_address: str
    added_native: float
    added_usd: float
    total_pool_usd: float
    alert_sent: bool = False
    id: Optional[int] = None
    created_at: Optional[str] = None

    def to_insert_dict(self) -> dict[str, Any]:
        return {
            "tx_hash": self.tx_hash.lower(),
            "log_index": int(self.log_index),
            "chain": self.chain.lower(),
            "token_address": self.token_address,
            "pair_address": self.pair_address,
            "added_native": float(self.added_native),
            "added_usd": float(self.added_usd),
            "total_pool_usd": float(self.total_pool_usd),
            "alert_sent": bool(self.alert_sent),
        }


@dataclass
class BotConfig:
    """Row representation of the `bot_config` Supabase table."""

    admin_id: int
    alert_chat_id: int
    default_min_usd: float = 1000.0
    priority_outgoing_enabled: bool = True
    priority_outgoing_min_usd: float = 500.0
    id: int = 1
    updated_at: Optional[str] = None

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> "BotConfig":
        return cls(
            id=int(data.get("id", 1)),
            admin_id=int(data["admin_id"]),
            alert_chat_id=int(data["alert_chat_id"]),
            default_min_usd=float(data.get("default_min_usd", 1000.0)),
            priority_outgoing_enabled=bool(data.get("priority_outgoing_enabled", True)),
            priority_outgoing_min_usd=float(data.get("priority_outgoing_min_usd", 500.0)),
            updated_at=data.get("updated_at"),
        )


@dataclass
class WatchedWallet:
    """Row representation of the `watched_wallets` table (target wallet/contract rules)."""

    chain: str
    wallet_address: str
    label: Optional[str] = None
    target_tokens: list[str] = field(default_factory=lambda: ["ALL"])
    min_usd_threshold: float = 500.0
    priority_outgoing_enabled: bool = True
    priority_outgoing_threshold: Optional[float] = None
    is_active: bool = True
    last_checked_block: int = 0
    id: Optional[int] = None
    created_at: Optional[str] = None
    updated_at: Optional[str] = None

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> "WatchedWallet":
        raw_targets = data.get("target_tokens")
        if isinstance(raw_targets, str):
            import json as _json

            try:
                raw_targets = _json.loads(raw_targets)
            except Exception:
                raw_targets = ["ALL"]
        if isinstance(raw_targets, list):
            targets = [str(t) for t in raw_targets]
        else:
            targets = ["ALL"]
        prio_thresh = data.get("priority_outgoing_threshold")
        return cls(
            id=data.get("id"),
            chain=str(data["chain"]).lower(),
            wallet_address=str(data["wallet_address"]),
            label=data.get("label") or None,
            target_tokens=targets,
            min_usd_threshold=float(data.get("min_usd_threshold") or 0.0),
            priority_outgoing_enabled=bool(data.get("priority_outgoing_enabled", True)),
            priority_outgoing_threshold=float(prio_thresh) if prio_thresh is not None else None,
            is_active=bool(data.get("is_active", True)),
            last_checked_block=int(data.get("last_checked_block") or 0),
            created_at=data.get("created_at"),
            updated_at=data.get("updated_at"),
        )


@dataclass
class WalletEvent:
    """Row representation of `wallet_events` (deduplicated wallet inflow/outflow history)."""

    event_key: str
    tx_hash: str
    log_index: int
    chain: str
    wallet_address: str
    direction: str  # "IN" | "OUT"
    token_symbol: str
    amount: float
    amount_usd: float
    block_number: int
    block_timestamp: str = field(default_factory=utc_now_iso)
    counterparty: Optional[str] = None
    token_address: Optional[str] = None
    alert_sent: bool = False
    is_priority_outgoing: bool = False
    id: Optional[int] = None
    created_at: Optional[str] = None

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> "WalletEvent":
        return cls(
            id=data.get("id"),
            event_key=str(data["event_key"]),
            tx_hash=str(data["tx_hash"]),
            log_index=int(data.get("log_index") or 0),
            chain=str(data["chain"]).lower(),
            wallet_address=str(data["wallet_address"]),
            direction=str(data["direction"]).upper(),
            counterparty=data.get("counterparty") or None,
            token_symbol=str(data["token_symbol"]),
            token_address=data.get("token_address") or None,
            amount=float(data.get("amount") or 0.0),
            amount_usd=float(data.get("amount_usd") or 0.0),
            block_number=int(data.get("block_number") or 0),
            block_timestamp=str(data.get("block_timestamp") or utc_now_iso()),
            alert_sent=bool(data.get("alert_sent", False)),
            is_priority_outgoing=bool(data.get("is_priority_outgoing", False)),
            created_at=data.get("created_at"),
        )


@dataclass
class WalletAlert:
    """Structured wallet token-increase or priority-outgoing alert payload."""

    direction: str  # "IN" | "OUT"
    is_priority_outgoing: bool
    chain: str
    chain_name: str
    wallet_address: str
    wallet_label: Optional[str]
    counterparty: Optional[str]
    token_symbol: str
    token_name: str
    token_address: Optional[str]
    amount: Decimal
    amount_usd: Decimal
    threshold_usd: float
    tx_hash: str
    log_index: int
    block_number: int
    block_timestamp: str
    explorer_url: str


@dataclass
class WalletTransferRecord:
    """Single incoming or outgoing transfer item in a 24h/48h/72h wallet window report."""

    direction: str  # "IN" | "OUT"
    token_symbol: str
    token_address: Optional[str]
    amount: Decimal
    amount_usd: Decimal
    tx_hash: str
    counterparty: Optional[str]
    block_number: int
    block_timestamp: str


@dataclass
class WalletWindowReport:
    """Fast count-focused 24h / 48h / 72h activity summary for a target wallet."""

    chain: str
    chain_name: str
    wallet_address: str
    wallet_label: Optional[str]
    hours: int
    explorer_url: str
    from_block: int
    to_block: int
    total_count: int = 0
    incoming_count: int = 0
    outgoing_count: int = 0
    special_outgoing_gt_100_count: int = 0
    timed_out: bool = False
    incoming: list[WalletTransferRecord] = field(default_factory=list)
    outgoing: list[WalletTransferRecord] = field(default_factory=list)
    total_in_usd: Decimal = Decimal("0")
    total_out_usd: Decimal = Decimal("0")
    in_totals_by_token: dict[str, Decimal] = field(default_factory=dict)
    out_totals_by_token: dict[str, Decimal] = field(default_factory=dict)
    note: Optional[str] = None


@dataclass
class BotAdmin:
    """Row representation of the `bot_admins` table (delegated admins managed by Owner)."""

    user_id: int
    added_by: int
    label: Optional[str] = None
    created_at: Optional[str] = None

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> "BotAdmin":
        return cls(
            user_id=int(data["user_id"]),
            added_by=int(data["added_by"]),
            label=data.get("label") or None,
            created_at=data.get("created_at"),
        )


@dataclass
class BotUser:
    """Row representation of the `bot_users` table (public opt-in DM subscribers)."""

    chat_id: int
    username: Optional[str] = None
    first_name: Optional[str] = None
    is_active: bool = True
    created_at: Optional[str] = None
    updated_at: Optional[str] = None

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> "BotUser":
        return cls(
            chat_id=int(data["chat_id"]),
            username=data.get("username") or None,
            first_name=data.get("first_name") or None,
            is_active=bool(data.get("is_active", True)),
            created_at=data.get("created_at"),
            updated_at=data.get("updated_at"),
        )


@dataclass
class WorkerHeartbeat:
    """Row representation of the `worker_heartbeats` Supabase table."""

    worker_name: str
    status: str = "starting"  # starting | running | degraded | stalled | restarting | stopped | failed
    last_heartbeat: str = field(default_factory=utc_now_iso)
    restart_count: int = 0
    last_error: Optional[str] = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "worker_name": self.worker_name,
            "status": self.status,
            "last_heartbeat": self.last_heartbeat,
            "restart_count": self.restart_count,
            "last_error": self.last_error,
        }


@dataclass
class LiquiditySnapshot:
    """Real-time liquidity measurement for a token and its DEX pool."""

    chain: str
    token_address: str
    symbol: str
    name: str
    decimals: int
    pair_address: Optional[str]
    dex_name: Optional[str]
    quote_symbol: str = ""
    quote_address: Optional[str] = None
    token_reserve: Decimal = Decimal("0")
    quote_reserve: Decimal = Decimal("0")
    quote_price_usd: Decimal = Decimal("0")
    token_price_usd: Decimal = Decimal("0")
    total_liquidity_usd: Decimal = Decimal("0")
    block_number: int = 0
    error: Optional[str] = None


@dataclass
class LiquidityAlert:
    """Structured event payload dispatched to Telegram alert channels."""

    event_type: str  # "PAIR_CREATED" | "LIQUIDITY_ADDED" | "RESERVE_INCREASE"
    chain: str
    chain_name: str
    token_address: str
    token_symbol: str
    token_name: str
    dex_name: str
    pair_address: str
    quote_symbol: str
    added_quote_amount: Decimal
    added_token_amount: Decimal
    added_usd: Decimal
    total_pool_usd: Decimal
    tx_hash: str
    log_index: int
    block_number: int
    explorer_url: str
    dexscreener_chain: str
    min_usd_threshold: float = 0.0

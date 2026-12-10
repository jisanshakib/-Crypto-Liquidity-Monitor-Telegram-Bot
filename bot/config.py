"""Application configuration, chain registries, and environment parsing."""

from __future__ import annotations

import json
import os
from dataclasses import dataclass, field
from typing import Optional

from bot.models import ChainConfig, DexFactoryConfig, TrackedAsset

try:
    from dotenv import load_dotenv

    load_dotenv()
except ImportError:
    pass


def _parse_csv_env(name: str, defaults: list[str]) -> list[str]:
    """Parse comma-separated URLs from an environment variable, falling back to defaults."""
    raw = os.getenv(name, "").strip()
    if not raw:
        return list(defaults)
    items = [part.strip() for part in raw.split(",") if part.strip()]
    return items or list(defaults)


def _parse_int_env(name: str, default: int) -> int:
    raw = os.getenv(name, "").strip()
    if not raw:
        return default
    try:
        return int(raw)
    except ValueError:
        return default


def _parse_float_env(name: str, default: float) -> float:
    raw = os.getenv(name, "").strip()
    if not raw:
        return default
    try:
        return float(raw)
    except ValueError:
        return default


def build_default_chains() -> dict[str, ChainConfig]:
    """Build default multi-chain EVM registry with env-var RPC/WS overrides."""
    bsc = ChainConfig(
        key="bsc",
        name="BNB Smart Chain",
        chain_id=56,
        native_symbol="BNB",
        wrapped_native="0xbb4CdB9CBd36B01bD1cBaEBF2De08d9173bc095c",
        coingecko_native_id="binancecoin",
        defillama_native_key="coingecko:binancecoin",
        dexscreener_chain="bsc",
        explorer_url="https://bscscan.com",
        rpc_urls=_parse_csv_env(
            "BSC_RPC_URLS",
            [
                "https://bsc-dataseed.binance.org",
                "https://bsc-dataseed1.defibit.io",
                "https://bsc-dataseed1.ninicoin.io",
                "https://bsc-rpc.publicnode.com",
            ],
        ),
        ws_urls=_parse_csv_env(
            "BSC_WS_URLS",
            [
                "wss://bsc-rpc.publicnode.com",
            ],
        ),
        factories=[
            DexFactoryConfig(
                name="PancakeSwap V2",
                factory_address="0xcA143Ce32Fe78f1f7019d7d551a6402fC5350c73",
                router_address="0x10ED43C718714eb63d5aA57B78B54704E256024E",
            ),
            DexFactoryConfig(
                name="BiSwap V2",
                factory_address="0x858E3312ed3A876947EA49d572A7C42DE08af7EE",
                router_address="0x3a6d8cA21D1CF76F653A67577FA0D27453350dD8",
            ),
        ],
        stablecoins={
            "0x55d398326f99059ff775485246999027b3197955": ("USDT", 18),
            "0x8ac76a51cc950d9822d68b83fe1ad97b32cd580d": ("USDC", 18),
            "0xe9e7cea3dedca5984780bafc599bd69add087d56": ("BUSD", 18),
            "0xc5f0f7b66764f6ec8c8dff7ba683102295e16409": ("FDUSD", 18),
            "0x1af3f329e8be154074d8769d1ffa4ee058b1dbc3": ("DAI", 18),
        },
        quote_tokens=[
            "0xbb4CdB9CBd36B01bD1cBaEBF2De08d9173bc095c",  # WBNB
            "0x55d398326f99059fF775485246999027B3197955",  # USDT
            "0x8AC76a51cc950d9822D68b83fE1Ad97B32Cd580d",  # USDC
            "0xe9e7CEA3DedcA5984780Bafc599bD69ADd087D56",  # BUSD
        ],
        chainlink_native_usd_feed="0x0567F2323251f0Aab15c8dFb1967E4e8A7D42aeE",
        block_time_seconds=3.0,
        max_log_block_range=_parse_int_env("BSC_MAX_LOG_RANGE", 500),
    )

    base = ChainConfig(
        key="base",
        name="Base",
        chain_id=8453,
        native_symbol="ETH",
        wrapped_native="0x4200000000000000000000000000000000000006",
        coingecko_native_id="ethereum",
        defillama_native_key="coingecko:ethereum",
        dexscreener_chain="base",
        explorer_url="https://basescan.org",
        rpc_urls=_parse_csv_env(
            "BASE_RPC_URLS",
            [
                "https://mainnet.base.org",
                "https://base-rpc.publicnode.com",
                "https://1rpc.io/base",
            ],
        ),
        ws_urls=_parse_csv_env(
            "BASE_WS_URLS",
            [
                "wss://base-rpc.publicnode.com",
            ],
        ),
        factories=[
            DexFactoryConfig(
                name="Uniswap V2 (Base)",
                factory_address="0x8909Dc15e40173Ff4699343b6eB8132c65e18eC6",
                router_address="0x4752ba5DBc23f44D87826276BF6Fd6b1C372aD24",
            ),
            DexFactoryConfig(
                name="BaseSwap V2",
                factory_address="0xFDa619b6d20975be80A10332cD39b9a4b0FAa8BB",
                router_address="0x327Df1E6de05895d2ab08513aaDD9313Fe505d86",
            ),
            DexFactoryConfig(
                name="SushiSwap V2 (Base)",
                factory_address="0x71524B4f93c58fcbF659783284E38825f0622859",
            ),
        ],
        stablecoins={
            "0x833589fcd6edb6e08f4c7c32d4f71b54bda02913": ("USDC", 6),
            "0xd9aaec86b65d86f6a7b5b1b0c42ffa531710b6ca": ("USDbC", 6),
            "0x50c5725949a6f0c72e6c4a641f24049a917db0cb": ("DAI", 18),
        },
        quote_tokens=[
            "0x4200000000000000000000000000000000000006",  # WETH
            "0x833589fCD6eDb6E08f4c7C32D4f71b54bdA02913",  # USDC
            "0xd9aAEc86B65D86f6A7B5B1b0c42FFA531710b6CA",  # USDbC
        ],
        chainlink_native_usd_feed="0x71041dddad3595F9CEd3DcCFBe3D1F4b0a16Bb70",
        block_time_seconds=2.0,
        max_log_block_range=_parse_int_env("BASE_MAX_LOG_RANGE", 500),
    )

    ethereum = ChainConfig(
        key="ethereum",
        name="Ethereum",
        chain_id=1,
        native_symbol="ETH",
        wrapped_native="0xC02aaA39b223FE8D0A0e5C4F27eAD9083C756Cc2",
        coingecko_native_id="ethereum",
        defillama_native_key="coingecko:ethereum",
        dexscreener_chain="ethereum",
        explorer_url="https://etherscan.io",
        rpc_urls=_parse_csv_env(
            "ETH_RPC_URLS",
            [
                "https://ethereum-rpc.publicnode.com",
                "https://1rpc.io/eth",
                "https://rpc.ankr.com/eth",
            ],
        ),
        ws_urls=_parse_csv_env(
            "ETH_WS_URLS",
            [
                "wss://ethereum-rpc.publicnode.com",
            ],
        ),
        factories=[
            DexFactoryConfig(
                name="Uniswap V2",
                factory_address="0x5C69bEe701ef814a2B6a3EDD4B1652CB9cc5aA6f",
                router_address="0x7a250d5630B4cF539739dF2C5dAcb4c659F2488D",
            ),
            DexFactoryConfig(
                name="SushiSwap V2",
                factory_address="0xC0AEe478e3658e2610c5F7A4A2E1777cE9e4f2Ac",
                router_address="0xd9e1cE17f2641f24aE83637ab66a2cca9C378B9F",
            ),
        ],
        stablecoins={
            "0xa0b86991c6218b36c1d19d4a2e9eb0ce3606eb48": ("USDC", 6),
            "0xdac17f958d2ee523a2206206994597c13d831ec7": ("USDT", 6),
            "0x6b175474e89094c44da98b954eedeac495271d0f": ("DAI", 18),
        },
        quote_tokens=[
            "0xC02aaA39b223FE8D0A0e5C4F27eAD9083C756Cc2",  # WETH
            "0xA0b86991c6218b36c1d19D4a2e9Eb0cE3606eB48",  # USDC
            "0xdAC17F958D2ee523a2206206994597C13D831ec7",  # USDT
        ],
        chainlink_native_usd_feed="0x5f4eC3Df9cbd43714FE2740f5E3616155c5b8419",
        block_time_seconds=12.0,
        max_log_block_range=_parse_int_env("ETH_MAX_LOG_RANGE", 200),
    )

    arbitrum = ChainConfig(
        key="arbitrum",
        name="Arbitrum One",
        chain_id=42161,
        native_symbol="ETH",
        wrapped_native="0x82aF49447D8a07e3bd95BD0d56f35241523fBab1",
        coingecko_native_id="ethereum",
        defillama_native_key="coingecko:ethereum",
        dexscreener_chain="arbitrum",
        explorer_url="https://arbiscan.io",
        rpc_urls=_parse_csv_env(
            "ARB_RPC_URLS",
            [
                "https://arb1.arbitrum.io/rpc",
                "https://arbitrum-one-rpc.publicnode.com",
            ],
        ),
        ws_urls=_parse_csv_env(
            "ARB_WS_URLS",
            [
                "wss://arbitrum-one-rpc.publicnode.com",
            ],
        ),
        factories=[
            DexFactoryConfig(
                name="Uniswap V2 (Arbitrum)",
                factory_address="0xf1D7CC64Fb4452F05c498126312eBE29f30Fbcf9",
            ),
            DexFactoryConfig(
                name="Camelot V2",
                factory_address="0x6EcCab422D763aC031210895C81787E87B43A652",
            ),
            DexFactoryConfig(
                name="SushiSwap V2 (Arbitrum)",
                factory_address="0xc35DADB65012eC5796536bD9864eD8773aBc74C4",
            ),
        ],
        stablecoins={
            "0xaf88d065e77c8cc2239327c5edb3a432268e5831": ("USDC", 6),
            "0xff970a61a04b1ca14834a43f5de4533ebddb5cc8": ("USDC.e", 6),
            "0xfd086bc7cd5c481dcc9c85ebe478a1c0b69fcbb9": ("USDT", 6),
            "0xda10009cbd5d07dd0cecc66161fc93d7c9000da1": ("DAI", 18),
        },
        quote_tokens=[
            "0x82aF49447D8a07e3bd95BD0d56f35241523fBab1",  # WETH
            "0xaf88d065e77c8cC2239327C5EDb3A432268e5831",  # USDC
            "0xFd086bC7CD5C481DCC9C85ebE478A1C0b69FCbb9",  # USDT
        ],
        chainlink_native_usd_feed="0x639Fe6ab55C921f74e7fac1ee960C0B6293ba612",
        block_time_seconds=0.5,
        max_log_block_range=_parse_int_env("ARB_MAX_LOG_RANGE", 1000),
    )

    polygon = ChainConfig(
        key="polygon",
        name="Polygon PoS",
        chain_id=137,
        native_symbol="POL",
        wrapped_native="0x0d500B1d8E8eF31E21C99d1Db9A6444d3ADf1270",
        coingecko_native_id="polygon-ecosystem-token",
        defillama_native_key="coingecko:polygon-ecosystem-token",
        dexscreener_chain="polygon",
        explorer_url="https://polygonscan.com",
        rpc_urls=_parse_csv_env(
            "POLYGON_RPC_URLS",
            [
                "https://polygon-bor-rpc.publicnode.com",
                "https://1rpc.io/matic",
            ],
        ),
        ws_urls=_parse_csv_env(
            "POLYGON_WS_URLS",
            [
                "wss://polygon-bor-rpc.publicnode.com",
            ],
        ),
        factories=[
            DexFactoryConfig(
                name="QuickSwap V2",
                factory_address="0x5757371414417b8C6CAad45bAeF941aBc7d3Ab32",
            ),
            DexFactoryConfig(
                name="SushiSwap V2 (Polygon)",
                factory_address="0xc35DADB65012eC5796536bD9864eD8773aBc74C4",
            ),
        ],
        stablecoins={
            "0x3c499c542cef5e3811e1192ce70d8cc03d5c3359": ("USDC", 6),
            "0xc2132d05d31c914a87c6611c10748aeb04b58e8f": ("USDT", 6),
            "0x8f3cf7ad23cd3cadbd9735aff958023239c6a063": ("DAI", 18),
        },
        quote_tokens=[
            "0x0d500B1d8E8eF31E21C99d1Db9A6444d3ADf1270",  # WPOL
            "0x3c499c542cEF5E3811e1192ce70d8cC03d5c3359",  # USDC
            "0xc2132D05D31c914a87C6611C10748AEb04B58e8F",  # USDT
        ],
        chainlink_native_usd_feed="0xAB594600376Ec9fD91F8e885dADF0CE036862dE0",
        block_time_seconds=2.0,
        max_log_block_range=_parse_int_env("POLYGON_MAX_LOG_RANGE", 500),
    )

    chains: dict[str, ChainConfig] = {
        "bsc": bsc,
        "base": base,
        "ethereum": ethereum,
        "arbitrum": arbitrum,
        "polygon": polygon,
    }

    # Optional dynamic custom chains injected via JSON env var
    custom_raw = os.getenv("CUSTOM_CHAINS_JSON", "").strip()
    if custom_raw:
        try:
            custom_list = json.loads(custom_raw)
            for item in custom_list:
                key = str(item["key"]).lower()
                factories = [
                    DexFactoryConfig(
                        name=f["name"],
                        factory_address=f["factory_address"],
                        router_address=f.get("router_address"),
                    )
                    for f in item.get("factories", [])
                ]
                stables = {
                    k.lower(): (v[0], int(v[1]))
                    for k, v in item.get("stablecoins", {}).items()
                }
                chains[key] = ChainConfig(
                    key=key,
                    name=item["name"],
                    chain_id=int(item["chain_id"]),
                    native_symbol=item["native_symbol"],
                    wrapped_native=item["wrapped_native"],
                    coingecko_native_id=item.get("coingecko_native_id", "ethereum"),
                    defillama_native_key=item.get("defillama_native_key", "coingecko:ethereum"),
                    dexscreener_chain=item.get("dexscreener_chain", key),
                    explorer_url=item["explorer_url"].rstrip("/"),
                    rpc_urls=list(item.get("rpc_urls", [])),
                    ws_urls=list(item.get("ws_urls", [])),
                    factories=factories,
                    stablecoins=stables,
                    quote_tokens=list(item.get("quote_tokens", [item["wrapped_native"]])),
                    chainlink_native_usd_feed=item.get("chainlink_native_usd_feed"),
                    block_time_seconds=float(item.get("block_time_seconds", 3.0)),
                    max_log_block_range=int(item.get("max_log_block_range", 500)),
                )
        except Exception as exc:
            raise ValueError(f"Invalid CUSTOM_CHAINS_JSON configuration: {exc}") from exc

    # Filter enabled chains if ENABLED_CHAINS is explicitly provided
    enabled_raw = os.getenv("ENABLED_CHAINS", "").strip()
    if enabled_raw:
        allowed = {c.strip().lower() for c in enabled_raw.split(",") if c.strip()}
        chains = {k: v for k, v in chains.items() if k in allowed}

    # Populate inbuilt tracked assets (Native + Stablecoins) & env extra tokens per chain
    _populate_chain_tracked_assets(chains)
    return chains


def _populate_chain_tracked_assets(chains: dict[str, ChainConfig]) -> None:
    """Populate `chain.builtin_tokens` with native coins, built-in stablecoins, and env overrides."""
    env_aliases = {
        "bsc": ("BSC_EXTRA_TOKENS",),
        "base": ("BASE_EXTRA_TOKENS",),
        "ethereum": ("ETH_EXTRA_TOKENS", "ETHEREUM_EXTRA_TOKENS"),
        "arbitrum": ("ARB_EXTRA_TOKENS", "ARBITRUM_EXTRA_TOKENS"),
        "polygon": ("POLYGON_EXTRA_TOKENS",),
    }

    for key, chain in chains.items():
        assets: dict[str, TrackedAsset] = {
            "NATIVE": TrackedAsset(
                key="NATIVE",
                symbol=chain.native_symbol,
                name=f"{chain.name} Native ({chain.native_symbol})",
                decimals=18,
                address=None,
                is_native=True,
                is_stablecoin=False,
            )
        }
        for addr_lower, (sym, dec) in chain.stablecoins.items():
            norm_lower = addr_lower.lower()
            assets[norm_lower] = TrackedAsset(
                key=norm_lower,
                symbol=sym,
                name=f"{sym} Stablecoin",
                decimals=int(dec),
                address=norm_lower,
                is_native=False,
                is_stablecoin=True,
            )

        # Per-chain comma-separated env var: `SYMBOL:0xAddr:18` or `0xAddr`
        var_names = env_aliases.get(key, (f"{key.upper()}_EXTRA_TOKENS",))
        for var_name in var_names:
            raw_csv = os.getenv(var_name, "").strip()
            if not raw_csv:
                continue
            for entry in raw_csv.split(","):
                item = entry.strip()
                if not item:
                    continue
                parts = [p.strip() for p in item.split(":")]
                if len(parts) == 1 and parts[0].startswith("0x") and len(parts[0]) == 42:
                    addr_l = parts[0].lower()
                    assets[addr_l] = TrackedAsset(
                        key=addr_l,
                        symbol=f"TKN-{addr_l[2:6].upper()}",
                        name=f"Custom Token {addr_l[:8]}",
                        decimals=18,
                        address=addr_l,
                    )
                elif len(parts) >= 2 and parts[1].startswith("0x") and len(parts[1]) == 42:
                    sym = parts[0].upper()
                    addr_l = parts[1].lower()
                    dec = int(parts[2]) if len(parts) >= 3 and parts[2].isdigit() else 18
                    assets[addr_l] = TrackedAsset(
                        key=addr_l,
                        symbol=sym,
                        name=sym,
                        decimals=dec,
                        address=addr_l,
                    )

        chain.builtin_tokens = assets

    # Global EXTRA_TOKENS_JSON supporting either:
    #   [{"chain": "bsc", "address": "0x...", "symbol": "CAKE", "decimals": 18, ...}]
    # or {"bsc": [{"address": "0x...", "symbol": "CAKE", "decimals": 18}]}
    extra_json_raw = os.getenv("EXTRA_TOKENS_JSON", "").strip()
    if extra_json_raw:
        try:
            parsed = json.loads(extra_json_raw)
        except Exception as exc:
            raise ValueError(f"Invalid EXTRA_TOKENS_JSON configuration: {exc}") from exc

        entries: list[tuple[str, dict[str, object]]] = []
        if isinstance(parsed, list):
            for obj in parsed:
                if isinstance(obj, dict) and obj.get("chain") and obj.get("address"):
                    entries.append((str(obj["chain"]).lower(), obj))
        elif isinstance(parsed, dict):
            for chain_k, tok_list in parsed.items():
                if isinstance(tok_list, list):
                    for obj in tok_list:
                        if isinstance(obj, dict) and obj.get("address"):
                            entries.append((str(chain_k).lower(), obj))

        for chain_k, obj in entries:
            chain_obj = chains.get(chain_k)
            if chain_obj is None:
                continue
            addr_l = str(obj["address"]).strip().lower()
            if not (addr_l.startswith("0x") and len(addr_l) == 42):
                continue
            sym = str(obj.get("symbol") or f"TKN-{addr_l[2:6].upper()}")
            name = str(obj.get("name") or sym)
            dec = int(obj.get("decimals") if obj.get("decimals") is not None else 18)
            is_stable = bool(obj.get("is_stablecoin", False))
            chain_obj.builtin_tokens[addr_l] = TrackedAsset(
                key=addr_l,
                symbol=sym,
                name=name,
                decimals=dec,
                address=addr_l,
                is_native=False,
                is_stablecoin=is_stable,
            )
            if is_stable:
                chain_obj.stablecoins[addr_l] = (sym, dec)


@dataclass
class Settings:
    """Validated runtime settings for the entire application."""

    telegram_bot_token: str
    admin_id: int
    alert_chat_id: int
    database_url: str

    default_min_usd: float = 1000.0
    default_wallet_min_usd: float = 500.0
    priority_outgoing_enabled: bool = True
    priority_outgoing_min_usd: float = 500.0
    public_notifications_enabled: bool = True
    port: int = 8080
    host: str = "0.0.0.0"

    # Database pool & retention tuning
    db_pool_min_size: int = 1
    db_pool_max_size: int = 10
    db_command_timeout_seconds: float = 15.0
    db_retention_days: int = 10
    db_cleanup_interval_hours: float = 6.0

    # Logging
    log_level: str = "INFO"
    log_format: str = "json"  # "json" | "console"

    # Web3 / Polling tuning
    poll_interval_seconds: float = 8.0
    ws_ping_interval_seconds: float = 20.0
    ws_ping_timeout_seconds: float = 15.0
    rpc_timeout_seconds: float = 12.0
    rpc_cooldown_seconds: float = 30.0
    max_catchup_blocks: int = 2000
    confirmation_blocks: int = 0
    reserve_delta_fallback_enabled: bool = True

    # Price cache tuning
    price_cache_ttl_seconds: float = 60.0
    coingecko_api_key: Optional[str] = None

    # Watchdog / self-healing & periodic health check tuning
    watchdog_check_interval_seconds: float = 10.0
    watchdog_heartbeat_timeout_seconds: float = 90.0
    watchdog_persist_interval_seconds: float = 20.0
    watchdog_base_backoff_seconds: float = 2.0
    watchdog_max_backoff_seconds: float = 120.0
    health_check_interval_seconds: float = 60.0
    health_check_probe_timeout_seconds: float = 3.0
    health_check_cycle_timeout_seconds: float = 8.0
    health_check_failure_threshold: int = 2
    health_check_alert_cooldown_seconds: float = 600.0
    # Internal operational/watchdog/health Telegram notifications muted by default (logged only)
    enable_internal_system_alerts: bool = False

    # Isolated nFXCF (Plume FALX) participant-counter subsystem settings
    nfxcf_enabled: bool = True
    nfxcf_poll_interval_seconds: float = 600.0
    nfxcf_chunk_size: int = 5000
    nfxcf_chat_id: Optional[int] = None
    nfxcf_eth_rpc_urls: list[str] = field(default_factory=list)

    # Chains
    chains: dict[str, ChainConfig] = field(default_factory=build_default_chains)

    @classmethod
    def from_env(cls) -> "Settings":
        token = os.getenv("TELEGRAM_BOT_TOKEN", "").strip()
        admin_id_raw = os.getenv("ADMIN_ID", "").strip()
        alert_chat_raw = os.getenv("ALERT_CHAT_ID", "").strip()
        database_url = (
            os.getenv("DATABASE_URL", "").strip()
            or os.getenv("SUPABASE_DB_URL", "").strip()
        )

        missing = []
        if not token:
            missing.append("TELEGRAM_BOT_TOKEN")
        if not admin_id_raw:
            missing.append("ADMIN_ID")
        if not database_url:
            missing.append("DATABASE_URL (or SUPABASE_DB_URL)")

        if missing:
            raise ValueError(
                f"Missing required environment variable(s): {', '.join(missing)}"
            )

        if database_url.startswith("postgres://"):
            database_url = "postgresql://" + database_url[len("postgres://") :]
        elif not database_url.startswith("postgresql://"):
            raise ValueError(
                "DATABASE_URL must be a valid PostgreSQL connection string "
                "starting with 'postgresql://' or 'postgres://'"
            )

        try:
            admin_id = int(admin_id_raw)
        except ValueError as exc:
            raise ValueError("ADMIN_ID must be a valid integer Telegram user ID") from exc

        try:
            alert_chat_id = int(alert_chat_raw) if alert_chat_raw else admin_id
        except ValueError as exc:
            raise ValueError("ALERT_CHAT_ID must be a valid integer Telegram chat ID") from exc

        return cls(
            telegram_bot_token=token,
            admin_id=admin_id,
            alert_chat_id=alert_chat_id,
            database_url=database_url,
            default_min_usd=_parse_float_env("DEFAULT_MIN_USD", 1000.0),
            default_wallet_min_usd=_parse_float_env("DEFAULT_WALLET_MIN_USD", 500.0),
            priority_outgoing_enabled=os.getenv("PRIORITY_OUTGOING_ENABLED", "true").strip().lower()
            in ("1", "true", "yes"),
            priority_outgoing_min_usd=_parse_float_env("PRIORITY_OUTGOING_MIN_USD", 500.0),
            public_notifications_enabled=os.getenv("PUBLIC_NOTIFICATIONS_ENABLED", "true")
            .strip()
            .lower()
            in ("1", "true", "yes"),
            port=_parse_int_env("PORT", 8080),
            host=os.getenv("HOST", "0.0.0.0").strip() or "0.0.0.0",
            db_pool_min_size=_parse_int_env("DB_POOL_MIN_SIZE", 1),
            db_pool_max_size=_parse_int_env("DB_POOL_MAX_SIZE", 10),
            db_command_timeout_seconds=_parse_float_env("DB_COMMAND_TIMEOUT", 15.0),
            db_retention_days=max(4, _parse_int_env("DB_RETENTION_DAYS", 10)),
            db_cleanup_interval_hours=max(1.0, _parse_float_env("DB_CLEANUP_INTERVAL_HOURS", 6.0)),
            log_level=os.getenv("LOG_LEVEL", "INFO").strip().upper(),
            log_format=os.getenv("LOG_FORMAT", "json").strip().lower(),
            poll_interval_seconds=_parse_float_env("POLL_INTERVAL_SECONDS", 8.0),
            ws_ping_interval_seconds=_parse_float_env("WS_PING_INTERVAL_SECONDS", 20.0),
            ws_ping_timeout_seconds=_parse_float_env("WS_PING_TIMEOUT_SECONDS", 15.0),
            rpc_timeout_seconds=_parse_float_env("RPC_TIMEOUT_SECONDS", 12.0),
            rpc_cooldown_seconds=_parse_float_env("RPC_COOLDOWN_SECONDS", 30.0),
            max_catchup_blocks=_parse_int_env("MAX_CATCHUP_BLOCKS", 2000),
            confirmation_blocks=max(0, _parse_int_env("CONFIRMATION_BLOCKS", 0)),
            reserve_delta_fallback_enabled=os.getenv("RESERVE_DELTA_FALLBACK", "true")
            .strip()
            .lower()
            in ("1", "true", "yes"),
            price_cache_ttl_seconds=_parse_float_env("PRICE_CACHE_TTL_SECONDS", 60.0),
            coingecko_api_key=os.getenv("COINGECKO_API_KEY", "").strip() or None,
            watchdog_check_interval_seconds=_parse_float_env("WATCHDOG_CHECK_INTERVAL", 10.0),
            watchdog_heartbeat_timeout_seconds=_parse_float_env(
                "WATCHDOG_HEARTBEAT_TIMEOUT", 90.0
            ),
            watchdog_persist_interval_seconds=_parse_float_env(
                "WATCHDOG_PERSIST_INTERVAL", 20.0
            ),
            watchdog_base_backoff_seconds=_parse_float_env("WATCHDOG_BASE_BACKOFF", 2.0),
            watchdog_max_backoff_seconds=_parse_float_env("WATCHDOG_MAX_BACKOFF", 120.0),
            health_check_interval_seconds=max(
                10.0, _parse_float_env("HEALTH_CHECK_INTERVAL_SECONDS", 60.0)
            ),
            health_check_probe_timeout_seconds=max(
                1.0, _parse_float_env("HEALTH_CHECK_PROBE_TIMEOUT", 3.0)
            ),
            health_check_cycle_timeout_seconds=max(
                2.0, _parse_float_env("HEALTH_CHECK_CYCLE_TIMEOUT", 8.0)
            ),
            health_check_failure_threshold=max(
                1, _parse_int_env("HEALTH_CHECK_FAILURE_THRESHOLD", 2)
            ),
            health_check_alert_cooldown_seconds=max(
                60.0, _parse_float_env("HEALTH_CHECK_ALERT_COOLDOWN", 600.0)
            ),
            enable_internal_system_alerts=os.getenv(
                "ENABLE_INTERNAL_SYSTEM_ALERTS", "false"
            ).strip().lower()
            in ("1", "true", "yes"),
            nfxcf_enabled=os.getenv("NFXCF_ENABLED", "true").strip().lower()
            in ("1", "true", "yes"),
            nfxcf_poll_interval_seconds=max(
                60.0, _parse_float_env("NFXCF_POLL_INTERVAL_SECONDS", 600.0)
            ),
            nfxcf_chunk_size=max(
                100, min(5000, _parse_int_env("NFXCF_CHUNK_SIZE", 5000))
            ),
            nfxcf_chat_id=(
                int(os.getenv("NFXCF_CHAT_ID", "").strip())
                if os.getenv("NFXCF_CHAT_ID", "").strip().lstrip("-").isdigit()
                else None
            ),
            nfxcf_eth_rpc_urls=_parse_csv_env("NFXCF_ETH_RPC_URLS", []),
            chains=build_default_chains(),
        )

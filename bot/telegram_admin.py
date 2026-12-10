"""Role-based Telegram Control Panel (Owner/Admin), Public DM Opt-In, and Alert Broadcaster."""

from __future__ import annotations

import asyncio
import html
import itertools
import logging
import random
import re
from dataclasses import dataclass, field
from decimal import Decimal
from typing import Any, Optional

from bot.config import Settings
from bot.health_monitor import format_system_health_html
from bot.nfxcf_monitor import (
    format_nfxcf_count_bn,
    format_nfxcf_help_bn,
    format_nfxcf_reward_bn,
    format_nfxcf_today_bn,
)
from bot.models import (
    BotConfig,
    DiscoveredPair,
    LiquidityAlert,
    LiquiditySnapshot,
    TokenMetadata,
    TrackedAsset,
    WalletAlert,
    WatchedToken,
    WatchedWallet,
    utc_now_iso,
)
from bot.price_engine import to_decimal
from bot.watchdog import HeartbeatCallback, WatchdogSupervisor
from bot.web3_monitor import Web3LiquidityMonitor, is_valid_evm_address, normalize_address

try:
    from telegram import (
        InlineKeyboardButton,
        InlineKeyboardMarkup,
        KeyboardButton,
        ReplyKeyboardMarkup,
        Update,
    )
    from telegram.constants import ParseMode
    from telegram.error import BadRequest, Forbidden, RetryAfter, TelegramError
    from telegram.ext import (
        Application,
        CallbackQueryHandler,
        CommandHandler,
        ContextTypes,
        MessageHandler,
        filters,
    )
except ImportError:  # pragma: no cover - allows importing formatters/gating in minimal test envs
    InlineKeyboardButton = None  # type: ignore[assignment]
    InlineKeyboardMarkup = None  # type: ignore[assignment]
    KeyboardButton = None  # type: ignore[assignment]
    ReplyKeyboardMarkup = None  # type: ignore[assignment]
    Update = None  # type: ignore[assignment]
    ParseMode = None  # type: ignore[assignment]

    class TelegramError(Exception):  # type: ignore[no-redef]
        pass

    class BadRequest(TelegramError):  # type: ignore[no-redef]
        pass

    class Forbidden(TelegramError):  # type: ignore[no-redef]
        pass

    class RetryAfter(TelegramError):  # type: ignore[no-redef]
        def __init__(self, retry_after: float = 1.0) -> None:
            super().__init__(f"Retry after {retry_after}s")
            self.retry_after = retry_after

    Application = None  # type: ignore[assignment]
    CallbackQueryHandler = None  # type: ignore[assignment]
    CommandHandler = None  # type: ignore[assignment]
    ContextTypes = Any  # type: ignore[assignment]
    MessageHandler = None  # type: ignore[assignment]
    filters = None  # type: ignore[assignment]

logger = logging.getLogger("bot.telegram_admin")

WATCHLIST_PAGE_SIZE = 6
BROADCAST_CONCURRENCY = 15

# Canonical Bottom Reply Keyboard Button Labels (Single Source of Truth)
# Top-Level Home Hub
BTN_TOKENS_HUB = "💧 Liquidity & Tokens"
BTN_WALLETS_HUB = "🎯 Target Wallets"
BTN_SETTINGS_HUB = "⚙️ Alerts & Settings"
BTN_SYSTEM_HEALTH = "🩺 System Health"
BTN_NFXCF_COUNTER = "📊 nFXCF Counter"
BTN_MANAGE_ADMINS = "👑 Manage Admins"
BTN_MAIN_MENU = "🏠 Main Menu"
BTN_BACK = "⬅️ Back"
BTN_CANCEL = "❌ Cancel"

# Public User Bottom Buttons
BTN_PUBLIC_PAUSE = "🔕 Pause Alerts"
BTN_PUBLIC_RESUME = "🔔 Resume Alerts"
BTN_PUBLIC_STATUS = "🔄 My Alert Status"

# Liquidity & Tokens Sub-Menu Buttons
BTN_ADD_TOKEN = "➕ Add Token"
BTN_WATCHLIST = "📋 Watchlist"
BTN_LIVE_LIQUIDITY = "📊 Live Liquidity"
BTN_QUICK_CHECK = "🔎 Quick Check"
BTN_BACK_TOKENS = "⬅️ Back to Tokens"

# Target Wallets Sub-Menu Buttons
BTN_ADD_WALLET = "👛 Add Wallet"
BTN_WALLET_LIST = "📋 Wallet List"
BTN_PRIORITY_SETTINGS = "🚨 Priority Settings"
BTN_BACK_WALLETS = "⬅️ Back to Wallets"

# Settings Sub-Menu Buttons
BTN_PUBLIC_ON = "📣 Public: ON"
BTN_PUBLIC_OFF = "🔕 Public: OFF"
BTN_PRIORITY_ON = "🚨 Priority: ON"
BTN_PRIORITY_OFF = "🔕 Priority: OFF"
BTN_CHANNELS_PUBLIC = "📢 Channels & Public"
BTN_THRESHOLDS_PRIORITY = "🎯 Thresholds & Priority"
BTN_SEND_TEST_ALERT = "🧪 Send Test Alert"
BTN_BACK_SETTINGS = "⬅️ Back to Settings"
BTN_TURN_OFF_PUBLIC = "🔕 Turn OFF Public"
BTN_TURN_ON_PUBLIC = "📣 Turn ON Public"
BTN_ALERT_CHAT_ID = "📢 Alert Chat ID"
BTN_USE_MY_DM = "📩 Use My DM"
BTN_DEFAULT_MIN_USD = "💵 Default Min USD"
BTN_PRIORITY_MIN_USD = "⚡ Priority Min USD"
BTN_TURN_OFF_PRIORITY = "🔕 Turn OFF Priority"
BTN_TURN_ON_PRIORITY = "🚨 Turn ON Priority"

# Health, nFXCF & Admin Sub-Menu Buttons
BTN_REFRESH_HEALTH = "🔄 Refresh Health"
BTN_NFXCF_COUNT = "📊 nFXCF কাউন্ট"
BTN_NFXCF_TODAY = "📅 nFXCF আজ"
BTN_NFXCF_REWARD = "💰 nFXCF রিওয়ার্ড"
BTN_NFXCF_REFRESH = "🔄 nFXCF রিফ্রেশ"
BTN_NFXCF_HELP = "❓ nFXCF সাহায্য"
BTN_ADD_ADMIN = "➕ Add Admin"
BTN_REFRESH_ADMINS = "🔄 Refresh Admins"

# Detail Screen Action Buttons (Context-Aware Token / Wallet)
BTN_ITEM_TOGGLE_PAUSE = "⏸️ Pause Selected"
BTN_ITEM_TOGGLE_RESUME = "▶️ Resume Selected"
BTN_ITEM_EDIT_USD = "💵 Edit Min USD"
BTN_ITEM_LIVE = "📊 Live Check Selected"
BTN_ITEM_RESCAN = "🔄 Re-scan Pairs"
BTN_ITEM_PRIORITY_TOGGLE = "🚨 Toggle Wallet Priority"
BTN_ITEM_REMOVE = "🗑️ Remove Selected"
BTN_ITEM_CONFIRM_REMOVE = "✅ Confirm Remove"
BROADCAST_BATCH_SIZE = 20
BROADCAST_PACING_SECONDS = 0.04
SYNC_BROADCAST_THRESHOLD = 25
TELEGRAM_SEND_TIMEOUT_SECONDS = 15.0
MAX_QUEUE_RETRY_ROUNDS = 3
QUEUE_RETRY_BASE_DELAY_SECONDS = 3.0

# Alert Delivery Priority Tiers (lower integer = higher delivery priority)
PRIORITY_CRITICAL = 1  # Priority Outgoing Alerts & Owner Watchdog Alerts
PRIORITY_HIGH = 2      # High-value Liquidity / Target Inflow (>= $1,000 USD)
PRIORITY_NORMAL = 3    # Standard Alerts / Background status notices


# =============================================================================
# Formatting Helpers (Pure, Decimal-Safe, HTML-Safe, Easily Testable)
# =============================================================================


def esc(text: Any) -> str:
    return html.escape(str(text or ""), quote=False)


def short_addr(address: Optional[str]) -> str:
    if not address or len(address) < 12:
        return address or "N/A"
    return f"{address[:6]}…{address[-4:]}"


def fmt_usd(amount: Decimal | float | int) -> str:
    val = to_decimal(amount)
    if val >= Decimal("1"):
        return f"${val:,.2f}"
    if val > Decimal("0"):
        return f"${val:,.6f}"
    return "$0.00"


def fmt_token_qty(amount: Decimal | float | int) -> str:
    val = to_decimal(amount)
    if val >= Decimal("1000000000"):
        return f"{val / Decimal('1000000000'):.2f}B"
    if val >= Decimal("1000000"):
        return f"{val / Decimal('1000000'):.2f}M"
    if val >= Decimal("1000"):
        return f"{val:,.2f}"
    if val >= Decimal("1"):
        return f"{val:,.4f}"
    if val > Decimal("0"):
        return f"{val:.6f}"
    return "0"


def format_liquidity_alert_html(alert: LiquidityAlert) -> str:
    """Render a clean, modern, easy-to-scan HTML liquidity alert message."""
    if alert.event_type == "PAIR_CREATED":
        badge = "🆕 <b>NEW DEX PAIR CREATED</b>"
    elif alert.event_type == "RESERVE_INCREASE":
        badge = "📈 <b>LIQUIDITY RESERVE SURGE</b>"
    else:
        badge = "💧 <b>NEW LIQUIDITY ADDED</b>"

    tx_is_real = alert.tx_hash.startswith("0x") and len(alert.tx_hash) == 66
    tx_link = (
        f'<a href="{esc(alert.explorer_url)}/tx/{esc(alert.tx_hash)}">View Tx</a>'
        if tx_is_real
        else f"Block #{alert.block_number:,}"
    )
    pair_explorer_link = (
        f'<a href="{esc(alert.explorer_url)}/address/{esc(alert.pair_address)}">'
        f"{esc(short_addr(alert.pair_address))}</a>"
    )
    token_explorer_link = (
        f'<a href="{esc(alert.explorer_url)}/token/{esc(alert.token_address)}">Token Explorer</a>'
    )
    dex_chart_link = (
        f'<a href="https://dexscreener.com/{esc(alert.dexscreener_chain)}/{esc(alert.pair_address)}">'
        f"DexScreener</a>"
    )

    added_detail = f"<code>{fmt_token_qty(alert.added_quote_amount)} {esc(alert.quote_symbol)}</code>"
    if alert.added_token_amount > 0:
        added_detail += (
            f" + <code>{fmt_token_qty(alert.added_token_amount)} {esc(alert.token_symbol)}</code>"
        )

    lines = [
        f"{badge}  ·  <b>{esc(alert.chain_name)}</b>",
        "━━━━━━━━━━━━━━━━━━",
        f"🪙 <b>{esc(alert.token_name)}</b> (<b>${esc(alert.token_symbol)}</b>)",
        "",
        f"➕ <b>Added Liquidity:</b> <b>{fmt_usd(alert.added_usd)}</b>",
        f"   └ {added_detail}",
        f"🏦 <b>Total Pool Liquidity:</b> <b>{fmt_usd(alert.total_pool_usd)}</b>",
        "",
        f"🏛️ <b>DEX:</b> {esc(alert.dex_name)}",
        f"📄 <b>Token CA:</b> <code>{esc(alert.token_address)}</code>",
        f"🔗 <b>Pair:</b> {pair_explorer_link} · <code>{esc(alert.pair_address)}</code>",
        "━━━━━━━━━━━━━━━━━━",
        f"🔍 {tx_link}  •  📈 {dex_chart_link}  •  🔎 {token_explorer_link}",
    ]
    return "\n".join(lines)


def format_live_liquidity_summary_html(
    snapshots: list[LiquiditySnapshot],
    tokens_by_key: dict[tuple[str, str], WatchedToken],
    chains: dict[str, Any],
) -> str:
    """Format a structured live liquidity report for all watchlist tokens."""
    if not snapshots:
        return (
            "📊 <b>Live Liquidity — Watchlist</b>\n\n"
            "Your watchlist is currently empty.\n"
            "Use <b>➕ Add Token</b> to start monitoring tokens."
        )

    total_combined_usd = Decimal("0")
    lines = ["📊 <b>Live Liquidity — All Watchlist Tokens</b>", ""]
    omitted = 0
    char_budget = 3750

    for idx, snap in enumerate(snapshots, start=1):
        tok = tokens_by_key.get((snap.chain.lower(), snap.token_address.lower()))
        status_icon = "🟢" if (tok is None or tok.is_active) else "⏸️"
        chain_cfg = chains.get(snap.chain.lower())
        chain_label = chain_cfg.name if chain_cfg else snap.chain.upper()

        if snap.error:
            entry = (
                f"{idx}. {status_icon} <b>{esc(snap.symbol)}</b> ({esc(chain_label)})\n"
                f"   └ ⚠️ <i>{esc(snap.error)}</i>"
            )
        else:
            total_combined_usd += snap.total_liquidity_usd
            price_str = f" | Price: {fmt_usd(snap.token_price_usd)}" if snap.token_price_usd > 0 else ""
            entry = (
                f"{idx}. {status_icon} <b>{esc(snap.symbol)}</b> ({esc(chain_label)} · {esc(snap.dex_name)})\n"
                f"   ├ 💧 Pool: <b>{fmt_usd(snap.total_liquidity_usd)}</b>{price_str}\n"
                f"   └ 📦 Reserves: <code>{fmt_token_qty(snap.quote_reserve)} {esc(snap.quote_symbol)}</code>"
                f" + <code>{fmt_token_qty(snap.token_reserve)} {esc(snap.symbol)}</code>"
            )

        if sum(len(l) + 1 for l in lines) + len(entry) > char_budget:
            omitted += 1
            continue
        lines.append(entry)

    if omitted > 0:
        lines.append(f"<i>… and {omitted} more token(s) (view via Manage Watchlist)</i>")

    lines.append("")
    lines.append(f"💰 <b>Combined Tracked Liquidity:</b> <b>{fmt_usd(total_combined_usd)}</b>")
    return "\n".join(lines)


def format_single_liquidity_html(
    snap: LiquiditySnapshot, explorer_url: str, dexscreener_chain: str
) -> str:
    """Format detailed real-time liquidity card for a single contract address."""
    if snap.error:
        return (
            f"🔎 <b>Live Liquidity Check</b>\n\n"
            f"🪙 <b>Token:</b> {esc(snap.name)} (<b>${esc(snap.symbol)}</b>)\n"
            f"⛓️ <b>Chain:</b> {esc(snap.chain.upper())}\n"
            f"📄 <b>CA:</b> <code>{esc(snap.token_address)}</code>\n"
            f"⚠️ <b>Status:</b> {esc(snap.error)}"
        )

    pair_link = f'<a href="{esc(explorer_url)}/address/{esc(snap.pair_address)}">Explorer</a>'
    ds_link = (
        f'<a href="https://dexscreener.com/{esc(dexscreener_chain)}/{esc(snap.pair_address)}">'
        f"DexScreener</a>"
    )
    return (
        f"🔎 <b>Live Liquidity Report</b>\n\n"
        f"🪙 <b>Token:</b> {esc(snap.name)} (<b>${esc(snap.symbol)}</b>)\n"
        f"⛓️ <b>Chain:</b> {esc(snap.chain.upper())}\n"
        f"🏦 <b>DEX:</b> {esc(snap.dex_name)}\n"
        f"📄 <b>Token CA:</b> <code>{esc(snap.token_address)}</code>\n"
        f"💧 <b>Pair:</b> <code>{esc(snap.pair_address)}</code>\n\n"
        f"💰 <b>Total Pool Liquidity:</b> <b>{fmt_usd(snap.total_liquidity_usd)}</b>\n"
        f"📦 <b>{esc(snap.quote_symbol)} Reserve:</b> <code>{fmt_token_qty(snap.quote_reserve)}</code>"
        f" ({fmt_usd(snap.quote_reserve * snap.quote_price_usd)})\n"
        f"📦 <b>{esc(snap.symbol)} Reserve:</b> <code>{fmt_token_qty(snap.token_reserve)}</code>\n"
        f"🏷️ <b>Implied Token Price:</b> {fmt_usd(snap.token_price_usd)}\n"
        f"🧱 <b>Block:</b> <code>{snap.block_number:,}</code>\n\n"
        f"🔗 {pair_link}  |  {ds_link}"
    )


def _format_wallet_balance_line(alert: WalletAlert) -> str:
    """Render the target wallet's current balance of the targeted token consistently for IN & OUT."""
    sym = esc(alert.token_symbol)
    if alert.current_balance is None:
        return f"💼 <b>Current {sym} Balance:</b> <i>Unavailable</i>"
    qty_str = fmt_token_qty(alert.current_balance)
    if alert.current_balance_usd is not None:
        return (
            f"💼 <b>Current {sym} Balance:</b> "
            f"<code>{qty_str} {sym}</code> (<b>{fmt_usd(alert.current_balance_usd)}</b>)"
        )
    return f"💼 <b>Current {sym} Balance:</b> <code>{qty_str} {sym}</code>"


def format_wallet_inflow_alert_html(alert: WalletAlert) -> str:
    """Render a clean HTML alert for a Target Wallet/Contract Token Increase (Incoming)."""
    wallet_title = (
        f"{esc(alert.wallet_label)} (<code>{esc(short_addr(alert.wallet_address))}</code>)"
        if alert.wallet_label
        else f"<code>{esc(short_addr(alert.wallet_address))}</code>"
    )
    tx_is_real = alert.tx_hash.startswith("0x") and len(alert.tx_hash) == 66
    tx_link = (
        f'<a href="{esc(alert.explorer_url)}/tx/{esc(alert.tx_hash)}">View Tx</a>'
        if tx_is_real
        else f"Block #{alert.block_number:,}"
    )
    wallet_link = f'<a href="{esc(alert.explorer_url)}/address/{esc(alert.wallet_address)}">Wallet Explorer</a>'

    lines = [
        f"📥 <b>TARGET TOKEN INCREASE</b>  ·  <b>{esc(alert.chain_name)}</b>",
        "━━━━━━━━━━━━━━━━━━",
        f"🎯 <b>Target Wallet:</b> {wallet_title}",
        f"📄 <b>Address:</b> <code>{esc(alert.wallet_address)}</code>",
        "",
        f"🪙 <b>Received:</b> <b>+{fmt_token_qty(alert.amount)} {esc(alert.token_symbol)}</b> (<b>{fmt_usd(alert.amount_usd)}</b>)",
        _format_wallet_balance_line(alert),
        f"⚡ <b>Alert Threshold:</b> ≥ {fmt_usd(alert.threshold_usd)}",
    ]
    if alert.counterparty:
        from_link = (
            f'<a href="{esc(alert.explorer_url)}/address/{esc(alert.counterparty)}">'
            f"{esc(short_addr(alert.counterparty))}</a>"
        )
        lines.append(f"⬅️ <b>From:</b> {from_link}")
    if alert.token_address:
        lines.append(f"🏷️ <b>Token CA:</b> <code>{esc(alert.token_address)}</code>")

    lines.extend(
        [
            "━━━━━━━━━━━━━━━━━━",
            f"🔍 {tx_link}  •  🔎 {wallet_link}",
        ]
    )
    return "\n".join(lines)


def format_priority_outgoing_alert_html(alert: WalletAlert) -> str:
    """Render an individual, high-visibility Priority Outgoing Alert for Admins and Users."""
    wallet_title = (
        f"{esc(alert.wallet_label)} (<code>{esc(short_addr(alert.wallet_address))}</code>)"
        if alert.wallet_label
        else f"<code>{esc(short_addr(alert.wallet_address))}</code>"
    )
    tx_is_real = alert.tx_hash.startswith("0x") and len(alert.tx_hash) == 66
    tx_link = (
        f'<a href="{esc(alert.explorer_url)}/tx/{esc(alert.tx_hash)}">View Tx</a>'
        if tx_is_real
        else f"Block #{alert.block_number:,}"
    )
    wallet_link = f'<a href="{esc(alert.explorer_url)}/address/{esc(alert.wallet_address)}">Wallet Explorer</a>'
    ts_short = alert.block_timestamp[:19].replace("T", " ") + " UTC" if alert.block_timestamp else ""

    lines = [
        f"🚨 <b>PRIORITY OUTGOING ALERT</b>  ·  <b>{esc(alert.chain_name)}</b>",
        "━━━━━━━━━━━━━━━━━━",
        f"🎯 <b>Monitored Wallet:</b> {wallet_title}",
        f"📄 <b>Address:</b> <code>{esc(alert.wallet_address)}</code>",
        "",
        f"📤 <b>Outgoing Amount:</b> <b>-{fmt_token_qty(alert.amount)} {esc(alert.token_symbol)}</b> (<b>{fmt_usd(alert.amount_usd)}</b>)",
        _format_wallet_balance_line(alert),
        f"⚡ <b>Priority Threshold:</b> ≥ {fmt_usd(alert.threshold_usd)}",
    ]
    if alert.counterparty:
        to_link = (
            f'<a href="{esc(alert.explorer_url)}/address/{esc(alert.counterparty)}">'
            f"{esc(short_addr(alert.counterparty))}</a>"
        )
        lines.append(f"➡️ <b>Recipient:</b> {to_link} · <code>{esc(alert.counterparty)}</code>")
    if alert.token_address:
        lines.append(f"🏷️ <b>Token CA:</b> <code>{esc(alert.token_address)}</code>")
    if ts_short:
        lines.append(f"🕒 <b>Time:</b> <code>{esc(ts_short)}</code>")

    lines.extend(
        [
            "━━━━━━━━━━━━━━━━━━",
            f"🔍 {tx_link}  •  🔎 {wallet_link}",
        ]
    )
    return "\n".join(lines)


def _is_permanent_delivery_error(exc: Exception) -> bool:
    """Detect Telegram errors indicating a user blocked the bot or deleted their account."""
    if isinstance(exc, Forbidden):
        return True
    msg = str(exc).lower()
    return any(
        needle in msg
        for needle in (
            "bot was blocked by the user",
            "user is deactivated",
            "chat not found",
            "bot can't initiate conversation",
        )
    )


# =============================================================================
# Per-Admin Input Flow State Machine
# =============================================================================


@dataclass
class _AdminFlowState:
    mode: str  # "add_addr" | "add_threshold" | "quick_addr" | "edit_threshold" | "set_alert_chat" | "set_default_min" | "add_admin" | "wadd_addr" | "wadd_tokens" | "wadd_thresh" | "wedit_thresh" | "wedit_prio" | "set_prio_min"
    chain: Optional[str] = None
    token_address: Optional[str] = None
    metadata: Optional[TokenMetadata] = None
    discovered_pairs: list[DiscoveredPair] = field(default_factory=list)
    token_id: Optional[int] = None
    wallet_id: Optional[int] = None
    wallet_address: Optional[str] = None
    wallet_label: Optional[str] = None
    available_assets: list[TrackedAsset] = field(default_factory=list)
    selected_asset_keys: list[str] = field(default_factory=list)


# =============================================================================
# Telegram Controller (Owner / Admin / Public Subscribers)
# =============================================================================


class TelegramAdminBot:
    """Role-aware Telegram bot with Owner/Admin controls, public DM opt-in, and alert broadcasting."""

    def __init__(
        self,
        *,
        settings: Settings,
        db: Any,
        monitor: Web3LiquidityMonitor,
        watchdog: WatchdogSupervisor,
        health_monitor: Optional[Any] = None,
        nfxcf_monitor: Optional[Any] = None,
    ) -> None:
        self._settings = settings
        self._db = db
        self._monitor = monitor
        self._watchdog = watchdog
        self._health_monitor = health_monitor
        self._nfxcf_monitor = nfxcf_monitor
        self._app: Optional[Any] = None
        self._flows: dict[int, _AdminFlowState] = {}
        self._last_quick_checks: dict[int, tuple[str, str]] = {}
        self._last_nfxcf_view: dict[int, str] = {}
        self._active_token_id: dict[int, int] = {}
        self._active_wallet_id: dict[int, int] = {}
        self._active_settings_screen: dict[int, str] = {}
        self._pending_remove: dict[int, tuple[str, int]] = {}
        self._delegated_admin_ids: set[int] = set()
        self._cached_primary_chat_id: int = int(settings.alert_chat_id)
        self._cached_public_notifications_enabled: bool = bool(
            settings.public_notifications_enabled
        )
        self._cached_active_user_ids: list[int] = []
        self._broadcast_tasks: set[asyncio.Task[Any]] = set()
        self._broadcast_sem = asyncio.Semaphore(BROADCAST_CONCURRENCY)
        # Priority delivery queue ensuring Priority Outgoing & high-value alerts go first
        self._alert_queue: asyncio.PriorityQueue[tuple[int, int, dict[str, Any]]] = (
            asyncio.PriorityQueue()
        )
        self._alert_seq = itertools.count()
        self._queue_worker_task: Optional[asyncio.Task[Any]] = None
        self._send_timeout_seconds: float = TELEGRAM_SEND_TIMEOUT_SECONDS
        self._retry_base_delay_seconds: float = QUEUE_RETRY_BASE_DELAY_SECONDS

        # Delivery health telemetry counters
        self._alerts_delivered: int = 0
        self._alerts_failed: int = 0
        self._rate_limit_hits: int = 0
        self._consecutive_delivery_failures: int = 0
        self._last_delivery_at: Optional[str] = None
        self._last_delivery_error: Optional[str] = None

    def set_health_monitor(self, health_monitor: Any) -> None:
        self._health_monitor = health_monitor

    def set_nfxcf_monitor(self, nfxcf_monitor: Any) -> None:
        self._nfxcf_monitor = nfxcf_monitor

    def get_delivery_telemetry(self) -> dict[str, Any]:
        """Expose live alert queue depth and delivery/rate-limit telemetry for health checks."""
        return {
            "queue_depth": self._alert_queue.qsize(),
            "total_delivered": self._alerts_delivered,
            "total_failed": self._alerts_failed,
            "rate_limit_hits": self._rate_limit_hits,
            "consecutive_failures": self._consecutive_delivery_failures,
            "last_delivery_at": self._last_delivery_at,
            "last_error": self._last_delivery_error,
        }

    # -------------------------------------------------------------------------
    # Role Hierarchy: Owner (ADMIN_ID) > Delegated Admin (bot_admins) > User
    # -------------------------------------------------------------------------
    def is_owner(self, user_id: Optional[int]) -> bool:
        """Return True strictly for the Owner configured via ADMIN_ID."""
        return user_id is not None and int(user_id) == int(self._settings.admin_id)

    async def refresh_admin_cache(self) -> set[int]:
        """Reload delegated admin IDs, bot_config flags, and active subscriber cache into memory."""
        try:
            admins = await self._db.list_bot_admins()
            self._delegated_admin_ids = {int(a.user_id) for a in admins}
        except Exception as exc:
            logger.debug("Failed to refresh bot_admins cache", extra={"ctx": {"error": str(exc)}})
        try:
            cfg = await self._db.get_bot_config()
            if cfg is not None:
                self._cached_primary_chat_id = int(cfg.alert_chat_id)
                self._cached_public_notifications_enabled = bool(
                    cfg.public_notifications_enabled
                )
        except Exception as exc:
            logger.debug("Failed to warm bot_config cache", extra={"ctx": {"error": str(exc)}})
        try:
            users = await self._db.list_active_bot_users()
            self._cached_active_user_ids = [int(u.chat_id) for u in users]
        except Exception as exc:
            logger.debug("Failed to warm bot_users cache", extra={"ctx": {"error": str(exc)}})
        return self._delegated_admin_ids

    async def is_admin(self, user_id: Optional[int]) -> bool:
        """Return True if `user_id` is the Owner or a persisted delegated Admin."""
        if user_id is None:
            return False
        uid = int(user_id)
        if self.is_owner(uid):
            return True
        try:
            delegated = await self._db.is_delegated_admin(uid)
            if delegated:
                self._delegated_admin_ids.add(uid)
            else:
                self._delegated_admin_ids.discard(uid)
            return delegated
        except Exception:
            return uid in self._delegated_admin_ids

    async def get_user_role(self, user_id: Optional[int]) -> str:
        """Return `'owner'`, `'admin'`, or `'user'`."""
        if self.is_owner(user_id):
            return "owner"
        if await self.is_admin(user_id):
            return "admin"
        return "user"

    # -------------------------------------------------------------------------
    # Public Alert Dispatcher & Rate-Limited DM Broadcaster
    # -------------------------------------------------------------------------
    @staticmethod
    def _strip_html_fallback(html_body: str, max_len: int = 4000) -> str:
        """Convert HTML alert body into safe plain text when Telegram rejects HTML entities."""
        plain = re.sub(r"<[^>]+>", "", html_body)
        plain = html.unescape(plain).strip()
        if len(plain) > max_len:
            plain = plain[: max_len - 1].rstrip() + "…"
        return plain or "Crypto Liquidity Alert"

    @staticmethod
    def _is_format_or_length_error(exc: Exception) -> bool:
        msg = str(exc).lower()
        return any(
            needle in msg
            for needle in (
                "can't parse entities",
                "cant parse entities",
                "message is too long",
                "unsupported start tag",
                "unexpected end tag",
            )
        )

    async def _send_single_message_status(
        self,
        chat_id: int,
        html_body: str,
        *,
        is_user_dm: bool,
    ) -> str:
        """Deliver one HTML alert returning `'sent'`, `'permanent_error'`, or `'transient_error'`.

        Releases the broadcast semaphore BEFORE any `RetryAfter` or backoff sleep so rate-limited
        recipients never cause head-of-line blocking, bounds every `send_message` call with
        a strict timeout, and falls back to stripped plain text on Telegram HTML parse/length errors.
        """
        if self._app is None:
            return "transient_error"

        parse_mode: Optional[Any] = ParseMode.HTML if ParseMode is not None else "HTML"
        payload_text = html_body
        if len(payload_text) > 4096:
            payload_text = self._strip_html_fallback(html_body, max_len=4000)
            parse_mode = None
        used_plain_fallback = parse_mode is None

        max_attempts = 5
        transient_errors = 0

        for attempt in range(1, max_attempts + 1):
            if self._app is None:
                return "transient_error"

            sleep_after: float = 0.0
            try:
                async with self._broadcast_sem:
                    await asyncio.wait_for(
                        self._app.bot.send_message(
                            chat_id=chat_id,
                            text=payload_text,
                            parse_mode=parse_mode,
                            disable_web_page_preview=True,
                        ),
                        timeout=self._send_timeout_seconds,
                    )
                if is_user_dm and BROADCAST_PACING_SECONDS > 0:
                    await asyncio.sleep(BROADCAST_PACING_SECONDS)
                self._alerts_delivered += 1
                self._consecutive_delivery_failures = 0
                self._last_delivery_at = utc_now_iso()
                self._last_delivery_error = None
                return "sent"
            except RetryAfter as exc:
                self._rate_limit_hits += 1
                if attempt >= max_attempts:
                    self._alerts_failed += 1
                    self._consecutive_delivery_failures += 1
                    self._last_delivery_error = str(exc)[:150]
                    logger.warning(
                        "Alert delivery hit RetryAfter on final attempt; will queue retry",
                        extra={"ctx": {"chat_id": chat_id, "error": str(exc)[:150]}},
                    )
                    return "transient_error"
                wait_s = float(getattr(exc, "retry_after", 2.0))
                sleep_after = min(max(0.05, wait_s), 15.0) + random.uniform(0.05, 0.25)
            except Exception as exc:
                if not used_plain_fallback and self._is_format_or_length_error(exc):
                    used_plain_fallback = True
                    payload_text = self._strip_html_fallback(html_body, max_len=4000)
                    parse_mode = None
                    logger.warning(
                        "Telegram rejected HTML formatting/length; retrying with plain-text fallback",
                        extra={"ctx": {"chat_id": chat_id, "error": str(exc)[:140]}},
                    )
                    continue

                if _is_permanent_delivery_error(exc):
                    if is_user_dm:
                        try:
                            await self._db.set_bot_user_active(chat_id, False)
                        except Exception:
                            pass
                        logger.info(
                            "Deactivated unreachable subscriber DM",
                            extra={"ctx": {"chat_id": chat_id, "reason": str(exc)[:120]}},
                        )
                    else:
                        self._alerts_failed += 1
                        self._last_delivery_error = str(exc)[:150]
                        logger.error(
                            "Alert destination chat rejected message",
                            extra={"ctx": {"chat_id": chat_id, "error": str(exc)[:150]}},
                        )
                    return "permanent_error"

                transient_errors += 1
                err_text = (
                    f"Telegram send_message timed out after {self._send_timeout_seconds:.1f}s"
                    if isinstance(exc, asyncio.TimeoutError)
                    else str(exc)[:150]
                )
                if transient_errors >= 3 or attempt >= max_attempts:
                    self._alerts_failed += 1
                    self._consecutive_delivery_failures += 1
                    self._last_delivery_error = err_text
                    logger.warning(
                        "Alert delivery failed transiently after retries",
                        extra={"ctx": {"chat_id": chat_id, "error": err_text}},
                    )
                    return "transient_error"
                sleep_after = min(1.0 * (2 ** (transient_errors - 1)), 6.0) + random.uniform(0.05, 0.25)

            if sleep_after > 0:
                await asyncio.sleep(sleep_after)
        return "transient_error"

    async def _send_single_message(
        self,
        chat_id: int,
        html_body: str,
        *,
        is_user_dm: bool,
    ) -> bool:
        """Deliver one HTML alert with RetryAfter handling and Forbidden auto-deactivation."""
        status = await self._send_single_message_status(
            chat_id, html_body, is_user_dm=is_user_dm
        )
        return status == "sent"

    def _schedule_delayed_retry(
        self,
        *,
        priority: int,
        recipients: list[tuple[int, bool]],
        html_body: str,
        log_event: str,
        log_ctx: dict[str, Any],
        retry_round: int,
    ) -> None:
        """Re-enqueue transient-failed recipients after backoff without blocking the queue worker."""
        delay = min(self._retry_base_delay_seconds * (2 ** max(0, retry_round - 1)), 25.0)

        async def _requeue() -> None:
            try:
                if delay > 0:
                    await asyncio.sleep(delay)
                self.enqueue_priority_broadcast(
                    priority=priority,
                    recipients=recipients,
                    html_body=html_body,
                    log_event=log_event,
                    log_ctx=log_ctx,
                    retry_round=retry_round,
                )
            except asyncio.CancelledError:
                # Re-enqueue immediately on worker cancellation so Watchdog restart delivers them
                self.enqueue_priority_broadcast(
                    priority=priority,
                    recipients=recipients,
                    html_body=html_body,
                    log_event=log_event,
                    log_ctx=log_ctx,
                    retry_round=retry_round,
                )

        task = asyncio.create_task(_requeue(), name=f"alert_retry_r{retry_round}")
        self._broadcast_tasks.add(task)
        task.add_done_callback(self._broadcast_tasks.discard)

    async def _deliver_chunked_broadcast_detailed(
        self,
        recipients: list[tuple[int, bool]],
        html_body: str,
        *,
        log_event: str,
        log_ctx: dict[str, Any],
        priority: int = PRIORITY_NORMAL,
        retry_round: int = 0,
    ) -> tuple[int, bool]:
        """Deliver an alert in batches; returns `(delivered_count, retry_scheduled)`."""
        # Respect live public_notifications_enabled OFF state even for queued/retrying jobs
        effective_recipients = [
            (cid, is_dm)
            for cid, is_dm in recipients
            if (not is_dm) or self._cached_public_notifications_enabled
        ]
        if not effective_recipients:
            return 0, False

        delivered = 0
        transient_failed: list[tuple[int, bool]] = []

        for idx in range(0, len(effective_recipients), BROADCAST_BATCH_SIZE):
            batch = effective_recipients[idx : idx + BROADCAST_BATCH_SIZE]
            results = await asyncio.gather(
                *[
                    self._send_single_message_status(cid, html_body, is_user_dm=is_dm)
                    for cid, is_dm in batch
                ],
                return_exceptions=True,
            )
            for (cid, is_dm), res in zip(batch, results):
                if res == "sent":
                    delivered += 1
                elif res == "transient_error" or isinstance(res, Exception):
                    transient_failed.append((cid, is_dm))

        retry_scheduled = False
        if (
            transient_failed
            and retry_round < MAX_QUEUE_RETRY_ROUNDS
            and self._queue_worker_task is not None
            and not self._queue_worker_task.done()
        ):
            logger.info(
                "Scheduling non-blocking retry for transient failed alert recipients",
                extra={
                    "ctx": {
                        **log_ctx,
                        "retry_round": retry_round + 1,
                        "retry_count": len(transient_failed),
                    }
                },
            )
            self._schedule_delayed_retry(
                priority=priority,
                recipients=transient_failed,
                html_body=html_body,
                log_event=log_event,
                log_ctx=log_ctx,
                retry_round=retry_round + 1,
            )
            retry_scheduled = True

        logger.info(
            log_event,
            extra={
                "ctx": {
                    **log_ctx,
                    "delivered": delivered,
                    "targeted": len(effective_recipients),
                    "transient_failed": len(transient_failed),
                }
            },
        )
        return delivered, retry_scheduled

    async def _deliver_chunked_broadcast(
        self,
        recipients: list[tuple[int, bool]],
        html_body: str,
        *,
        log_event: str,
        log_ctx: dict[str, Any],
        priority: int = PRIORITY_NORMAL,
        retry_round: int = 0,
    ) -> int:
        """Deliver an alert in controlled batches with isolation and non-blocking retry of transient failures."""
        delivered, _ = await self._deliver_chunked_broadcast_detailed(
            recipients,
            html_body,
            log_event=log_event,
            log_ctx=log_ctx,
            priority=priority,
            retry_round=retry_round,
        )
        return delivered

    async def _run_alert_queue_worker(self) -> None:
        """Process queued background alert broadcasts strictly in priority order without stalling."""
        try:
            while True:
                # Wait cleanly while Telegram app is initializing or restarting under Watchdog
                while self._app is None:
                    await asyncio.sleep(0.2)

                priority, _seq, item = await self._alert_queue.get()
                try:
                    if self._app is None:
                        # Re-queue without dropping if app detached between get() and delivery
                        self.enqueue_priority_broadcast(
                            priority=priority,
                            recipients=item["recipients"],
                            html_body=item["html_body"],
                            log_event=item["log_event"],
                            log_ctx=item["log_ctx"],
                            retry_round=int(item.get("retry_round", 0)),
                        )
                        continue
                    await self._deliver_chunked_broadcast(
                        item["recipients"],
                        item["html_body"],
                        log_event=item["log_event"],
                        log_ctx=item["log_ctx"],
                        priority=priority,
                        retry_round=int(item.get("retry_round", 0)),
                    )
                except asyncio.CancelledError:
                    # Preserve in-flight item across Watchdog restart instead of dropping it
                    self.enqueue_priority_broadcast(
                        priority=priority,
                        recipients=item["recipients"],
                        html_body=item["html_body"],
                        log_event=item["log_event"],
                        log_ctx=item["log_ctx"],
                        retry_round=int(item.get("retry_round", 0)),
                    )
                    raise
                except Exception as exc:
                    logger.warning(
                        "Priority alert queue delivery error (isolated)",
                        extra={"ctx": {"error": str(exc)[:160]}},
                    )
                finally:
                    self._alert_queue.task_done()
        except asyncio.CancelledError:
            pass

    def enqueue_priority_broadcast(
        self,
        *,
        priority: int,
        recipients: list[tuple[int, bool]],
        html_body: str,
        log_event: str,
        log_ctx: dict[str, Any],
        retry_round: int = 0,
    ) -> None:
        """Enqueue a broadcast job into the priority delivery queue."""
        self._alert_queue.put_nowait(
            (
                int(priority),
                next(self._alert_seq),
                {
                    "recipients": recipients,
                    "html_body": html_body,
                    "log_event": log_event,
                    "log_ctx": log_ctx,
                    "retry_round": int(retry_round),
                },
            )
        )

    async def send_owner_alert(self, html_body: str) -> bool:
        """Internal system/Watchdog/health alert sender — muted in Telegram by default (logged only)."""
        if not getattr(self._settings, "enable_internal_system_alerts", False):
            logger.info(
                "Internal system Telegram alert suppressed (muted by configuration)",
                extra={"ctx": {"preview": html_body[:160]}},
            )
            return False
        if self._app is None:
            return False
        return await self._send_single_message(
            int(self._settings.admin_id), html_body, is_user_dm=False
        )

    async def send_nfxcf_scheduled_update(self, html_body: str) -> bool:
        """Deliver isolated nFXCF daily/milestone/final update strictly to authorized admin/owner chat."""
        target_chat = int(
            getattr(self._settings, "nfxcf_chat_id", None) or self._settings.admin_id
        )
        return await self._dispatch_broadcast(
            [(target_chat, False)],
            html_body,
            priority=PRIORITY_NORMAL,
            task_name="nfxcf_scheduled_update",
            log_event="nFXCF scheduled update delivered",
            log_ctx={"chat_id": target_chat},
        )

    async def _dispatch_broadcast(
        self,
        recipients: list[tuple[int, bool]],
        html_body: str,
        *,
        priority: int = PRIORITY_NORMAL,
        task_name: str,
        log_event: str,
        log_ctx: dict[str, Any],
    ) -> bool:
        """Deliver immediately for small lists, buffer if Telegram is restarting, or queue large lists."""
        if not recipients:
            return False

        # Never drop alerts while Telegram is booting or restarting under Watchdog: buffer in priority queue
        if self._app is None:
            logger.info(
                "Telegram app temporarily unavailable; buffering alert in priority queue",
                extra={"ctx": {**log_ctx, "targeted": len(recipients), "priority": priority}},
            )
            self.enqueue_priority_broadcast(
                priority=priority,
                recipients=recipients,
                html_body=html_body,
                log_event=log_event,
                log_ctx=log_ctx,
            )
            return True

        if len(recipients) <= SYNC_BROADCAST_THRESHOLD:
            delivered, retry_scheduled = await self._deliver_chunked_broadcast_detailed(
                recipients,
                html_body,
                log_event=log_event,
                log_ctx=log_ctx,
                priority=priority,
            )
            return delivered > 0 or retry_scheduled

        primary_recipient = recipients[0]
        remaining = list(recipients[1:])
        primary_status = await self._send_single_message_status(
            primary_recipient[0], html_body, is_user_dm=primary_recipient[1]
        )
        if primary_status == "transient_error":
            # Never lose the primary alert channel on a transient failure: prepend for priority retry
            remaining.insert(0, primary_recipient)

        if self._queue_worker_task is not None and not self._queue_worker_task.done():
            self.enqueue_priority_broadcast(
                priority=priority,
                recipients=remaining,
                html_body=html_body,
                log_event=log_event,
                log_ctx=log_ctx,
            )
        else:
            task = asyncio.create_task(
                self._deliver_chunked_broadcast(
                    remaining,
                    html_body,
                    log_event=log_event,
                    log_ctx=log_ctx,
                    priority=priority,
                ),
                name=task_name,
            )
            self._broadcast_tasks.add(task)
            task.add_done_callback(self._broadcast_tasks.discard)
        return primary_status == "sent" or bool(remaining)

    async def _build_broadcast_recipients(
        self, *, include_all_admins: bool
    ) -> list[tuple[int, bool]]:
        """Build ordered, deduplicated `(chat_id, is_user_dm)` recipient list with DB-blip cache fallback."""
        primary_chat_id = self._cached_primary_chat_id
        public_enabled = self._cached_public_notifications_enabled
        try:
            cfg = await self._db.get_bot_config()
            if cfg is not None:
                primary_chat_id = int(cfg.alert_chat_id)
                self._cached_primary_chat_id = primary_chat_id
                public_enabled = bool(cfg.public_notifications_enabled)
                self._cached_public_notifications_enabled = public_enabled
        except Exception as exc:
            logger.warning(
                "Failed to load bot_config for broadcast; using cached alert_chat_id",
                extra={
                    "ctx": {
                        "error": str(exc)[:120],
                        "fallback_chat_id": primary_chat_id,
                        "public_notifications_enabled": public_enabled,
                    }
                },
            )

        active_user_ids: list[int] = []
        if public_enabled:
            try:
                active_users = await self._db.list_active_bot_users()
                active_user_ids = [int(u.chat_id) for u in active_users]
                self._cached_active_user_ids = list(active_user_ids)
            except Exception as exc:
                active_user_ids = list(self._cached_active_user_ids)
                logger.warning(
                    "Failed to load opted-in bot_users; using cached subscriber list",
                    extra={"ctx": {"error": str(exc)[:120], "cached_users": len(active_user_ids)}},
                )

        user_dm_ids = set(active_user_ids)
        target_ids: list[int] = [primary_chat_id]
        privileged_ids: set[int] = {primary_chat_id}

        if include_all_admins:
            owner_cid = int(self._settings.admin_id)
            target_ids.append(owner_cid)
            privileged_ids.add(owner_cid)
            try:
                admins = await self._db.list_bot_admins()
                admin_ids = [int(a.user_id) for a in admins]
                self._delegated_admin_ids = set(admin_ids)
                target_ids.extend(admin_ids)
                privileged_ids.update(admin_ids)
            except Exception as exc:
                cached_admins = sorted(self._delegated_admin_ids)
                target_ids.extend(cached_admins)
                privileged_ids.update(cached_admins)
                logger.warning(
                    "Failed to load bot_admins for priority alert; using cached admins",
                    extra={"ctx": {"error": str(exc)[:120]}},
                )

        if public_enabled:
            target_ids.extend(active_user_ids)
        ordered_unique = list(dict.fromkeys(target_ids))
        return [(cid, cid in user_dm_ids and cid not in privileged_ids) for cid in ordered_unique]

    async def send_liquidity_alert(self, alert: LiquidityAlert) -> bool:
        """Broadcast a formatted liquidity alert to `alert_chat_id` and all opted-in `bot_users`."""
        recipients = await self._build_broadcast_recipients(include_all_admins=False)
        html_body = format_liquidity_alert_html(alert)
        prio = PRIORITY_HIGH if alert.added_usd >= Decimal("1000") else PRIORITY_NORMAL
        return await self._dispatch_broadcast(
            recipients,
            html_body,
            priority=prio,
            task_name=f"broadcast:{alert.chain}:{alert.token_symbol}",
            log_event="Liquidity alert broadcast completed",
            log_ctx={
                "event": alert.event_type,
                "chain": alert.chain,
                "symbol": alert.token_symbol,
                "added_usd": str(alert.added_usd.quantize(Decimal("0.01"))),
            },
        )

    async def send_wallet_alert(self, alert: WalletAlert) -> bool:
        """Broadcast a Target Wallet Inflow Alert or individual Priority Outgoing Alert."""
        recipients = await self._build_broadcast_recipients(
            include_all_admins=alert.is_priority_outgoing
        )
        html_body = (
            format_priority_outgoing_alert_html(alert)
            if alert.is_priority_outgoing
            else format_wallet_inflow_alert_html(alert)
        )
        prio = (
            PRIORITY_CRITICAL
            if alert.is_priority_outgoing
            else (PRIORITY_HIGH if alert.amount_usd >= Decimal("1000") else PRIORITY_NORMAL)
        )
        return await self._dispatch_broadcast(
            recipients,
            html_body,
            priority=prio,
            task_name=f"wallet_broadcast:{alert.chain}:{alert.direction}:{alert.token_symbol}",
            log_event="Wallet alert broadcast completed",
            log_ctx={
                "direction": alert.direction,
                "priority_outgoing": alert.is_priority_outgoing,
                "chain": alert.chain,
                "symbol": alert.token_symbol,
                "amount_usd": str(alert.amount_usd.quantize(Decimal("0.01"))),
            },
        )

    # -------------------------------------------------------------------------
    # Supervised Worker Lifecycle
    # -------------------------------------------------------------------------
    def _build_application(self) -> Any:
        if Application is None:
            raise RuntimeError("python-telegram-bot is required to run TelegramAdminBot")

        app = Application.builder().token(self._settings.telegram_bot_token).build()

        app.add_handler(CommandHandler("start", self._cmd_start))
        app.add_handler(CommandHandler("stop", self._cmd_stop))
        app.add_handler(CommandHandler("admin", self._cmd_admin))
        app.add_handler(CommandHandler("live", self._cmd_live))
        app.add_handler(CommandHandler("health", self._cmd_health))
        app.add_handler(CommandHandler("public", self._cmd_public_notifications))
        # Isolated nFXCF Participant Counter commands (Admin-only, read-only DB queries, Bengali replies)
        app.add_handler(CommandHandler("count", self._cmd_nfxcf_count))
        app.add_handler(CommandHandler("nfxcf", self._cmd_nfxcf_count))
        app.add_handler(CommandHandler("today", self._cmd_nfxcf_today))
        app.add_handler(CommandHandler("reward", self._cmd_nfxcf_reward))
        app.add_handler(CommandHandler("help", self._cmd_nfxcf_help))
        app.add_handler(CallbackQueryHandler(self._on_callback))
        app.add_handler(MessageHandler(filters.TEXT & ~filters.COMMAND, self._on_text))
        app.add_error_handler(self._on_error)
        return app

    async def run(self, heartbeat: HeartbeatCallback) -> None:
        """Run Telegram polling lifecycle inside the WatchdogSupervisor."""
        await self.refresh_admin_cache()
        app = self._build_application()
        self._app = app

        await app.initialize()
        await app.start()
        assert app.updater is not None
        await app.updater.start_polling(
            allowed_updates=["message", "callback_query"],
            drop_pending_updates=True,
        )
        self._queue_worker_task = asyncio.create_task(
            self._run_alert_queue_worker(), name="priority_alert_queue_worker"
        )
        logger.info("Telegram bot polling started")
        heartbeat("running", None)

        try:
            while True:
                if not app.updater.running:
                    raise RuntimeError("Telegram updater stopped unexpectedly")
                if self._queue_worker_task is None or self._queue_worker_task.done():
                    logger.warning("Priority alert queue worker stopped; respawning automatically")
                    self._queue_worker_task = asyncio.create_task(
                        self._run_alert_queue_worker(), name="priority_alert_queue_worker"
                    )
                heartbeat("running", None)
                await asyncio.sleep(15.0)
        finally:
            if self._queue_worker_task is not None and not self._queue_worker_task.done():
                self._queue_worker_task.cancel()
                try:
                    await self._queue_worker_task
                except asyncio.CancelledError:
                    pass
                self._queue_worker_task = None
            if self._broadcast_tasks:
                for task in list(self._broadcast_tasks):
                    task.cancel()
                await asyncio.gather(*self._broadcast_tasks, return_exceptions=True)
                self._broadcast_tasks.clear()
            try:
                if app.updater and app.updater.running:
                    await app.updater.stop()
                await app.stop()
                await app.shutdown()
            except Exception as exc:
                logger.debug("Telegram shutdown cleanup error", extra={"ctx": {"error": str(exc)}})
            self._app = None

    async def _on_error(self, _update: object, context: ContextTypes.DEFAULT_TYPE) -> None:
        logger.error(
            "Unhandled Telegram handler error",
            extra={"ctx": {"error": str(context.error)}},
        )

    # -------------------------------------------------------------------------
    # Menu Builders (Bottom Reply Keyboards + Inline Sub-Menu Grids)
    # -------------------------------------------------------------------------
    @staticmethod
    def _chunk_buttons(buttons: list[Any], cols: int = 2) -> list[list[Any]]:
        """Arrange buttons into balanced rows of at most `cols` columns."""
        step = max(1, int(cols))
        return [buttons[i : i + step] for i in range(0, len(buttons), step)]

    def _make_reply_kb(self, rows: list[list[str]]) -> Any:
        """Build a docked persistent bottom ReplyKeyboardMarkup from string rows."""
        if ReplyKeyboardMarkup is None:
            return None
        mk_btn = KeyboardButton if KeyboardButton is not None else (lambda label: label)
        kb_rows = [[mk_btn(label) for label in row if label] for row in rows if row]
        return ReplyKeyboardMarkup(
            kb_rows,
            resize_keyboard=True,
            is_persistent=True,
        )

    def _admin_reply_keyboard(self, *, is_owner: bool) -> Any:
        """Persistent docked bottom Reply Keyboard for Owner & Delegated Admins (Main Menu)."""
        rows: list[list[str]] = [
            [BTN_TOKENS_HUB, BTN_WALLETS_HUB],
            [BTN_SETTINGS_HUB, BTN_SYSTEM_HEALTH],
        ]
        admin_tools_row: list[str] = []
        if self._nfxcf_monitor is not None:
            admin_tools_row.append(BTN_NFXCF_COUNTER)
        if is_owner:
            admin_tools_row.append(BTN_MANAGE_ADMINS)
        if admin_tools_row:
            rows.append(admin_tools_row)
        return self._make_reply_kb(rows)

    def _public_reply_keyboard(self, *, is_active: bool) -> Any:
        """Persistent docked bottom Reply Keyboard for regular public DM subscribers."""
        toggle_label = BTN_PUBLIC_PAUSE if is_active else BTN_PUBLIC_RESUME
        return self._make_reply_kb([[toggle_label, BTN_PUBLIC_STATUS]])

    def _tokens_hub_reply_keyboard(self) -> Any:
        return self._make_reply_kb(
            [
                [BTN_ADD_TOKEN, BTN_WATCHLIST],
                [BTN_LIVE_LIQUIDITY, BTN_QUICK_CHECK],
                [BTN_MAIN_MENU],
            ]
        )

    def _wallets_hub_reply_keyboard(self) -> Any:
        return self._make_reply_kb(
            [
                [BTN_ADD_WALLET, BTN_WALLET_LIST],
                [BTN_PRIORITY_SETTINGS, BTN_MAIN_MENU],
            ]
        )

    def _settings_reply_keyboard(self, cfg: BotConfig) -> Any:
        pub_btn = BTN_PUBLIC_ON if cfg.public_notifications_enabled else BTN_PUBLIC_OFF
        prio_btn = BTN_PRIORITY_ON if cfg.priority_outgoing_enabled else BTN_PRIORITY_OFF
        return self._make_reply_kb(
            [
                [pub_btn, prio_btn],
                [BTN_CHANNELS_PUBLIC, BTN_THRESHOLDS_PRIORITY],
                [BTN_SEND_TEST_ALERT, BTN_MAIN_MENU],
            ]
        )

    def _public_settings_reply_keyboard(self, cfg: BotConfig) -> Any:
        pub_btn = BTN_TURN_OFF_PUBLIC if cfg.public_notifications_enabled else BTN_TURN_ON_PUBLIC
        return self._make_reply_kb(
            [
                [pub_btn, BTN_ALERT_CHAT_ID],
                [BTN_SEND_TEST_ALERT, BTN_BACK_SETTINGS],
                [BTN_MAIN_MENU],
            ]
        )

    def _alert_thresholds_reply_keyboard(self, cfg: BotConfig) -> Any:
        prio_btn = BTN_TURN_OFF_PRIORITY if cfg.priority_outgoing_enabled else BTN_TURN_ON_PRIORITY
        return self._make_reply_kb(
            [
                [BTN_DEFAULT_MIN_USD, BTN_PRIORITY_MIN_USD],
                [prio_btn, BTN_BACK_SETTINGS],
                [BTN_MAIN_MENU],
            ]
        )

    def _health_reply_keyboard(self) -> Any:
        return self._make_reply_kb([[BTN_REFRESH_HEALTH, BTN_MAIN_MENU]])

    def _nfxcf_reply_keyboard(self) -> Any:
        return self._make_reply_kb(
            [
                [BTN_NFXCF_COUNT, BTN_NFXCF_TODAY, BTN_NFXCF_REWARD],
                [BTN_NFXCF_REFRESH, BTN_NFXCF_HELP],
                [BTN_MAIN_MENU],
            ]
        )

    def _admins_reply_keyboard(self, admins: list[Any]) -> Any:
        rows: list[list[str]] = [[BTN_ADD_ADMIN, BTN_REFRESH_ADMINS]]
        revoke_labels = [f"🗑️ Revoke {adm.user_id}" for adm in admins[:10]]
        if revoke_labels:
            rows.extend(self._chunk_buttons(revoke_labels, cols=2))
        rows.append([BTN_MAIN_MENU])
        return self._make_reply_kb(rows)

    def _chain_reply_keyboard(self, *, back_label: str) -> Any:
        chain_labels = [f"⛓️ {chain.name}" for chain in self._settings.chains.values()]
        rows = self._chunk_buttons(chain_labels, cols=2)
        rows.append([back_label, BTN_MAIN_MENU])
        return self._make_reply_kb(rows)

    def _watchlist_reply_keyboard(self, tokens: list[WatchedToken]) -> Any:
        rows: list[list[str]] = []
        tok_labels = [
            f"🪙 #{tok.id} {tok.symbol} ({tok.chain.upper()})"
            for tok in tokens[:12]
            if tok.id is not None
        ]
        if tok_labels:
            rows.extend(self._chunk_buttons(tok_labels, cols=2))
        rows.append([BTN_ADD_TOKEN, BTN_BACK_TOKENS])
        rows.append([BTN_MAIN_MENU])
        return self._make_reply_kb(rows)

    def _token_detail_reply_keyboard(self, tok: WatchedToken) -> Any:
        toggle_btn = BTN_ITEM_TOGGLE_PAUSE if tok.is_active else BTN_ITEM_TOGGLE_RESUME
        return self._make_reply_kb(
            [
                [toggle_btn, BTN_ITEM_EDIT_USD],
                [BTN_ITEM_LIVE, BTN_ITEM_RESCAN],
                [BTN_ITEM_REMOVE, BTN_WATCHLIST],
                [BTN_MAIN_MENU],
            ]
        )

    def _wallet_list_reply_keyboard(self, wallets: list[WatchedWallet]) -> Any:
        rows: list[list[str]] = []
        wal_labels = [
            f"👛 #{w.id} {(w.label or short_addr(w.wallet_address))[:14]} ({w.chain.upper()})"
            for w in wallets[:12]
            if w.id is not None
        ]
        if wal_labels:
            rows.extend(self._chunk_buttons(wal_labels, cols=2))
        rows.append([BTN_ADD_WALLET, BTN_BACK_WALLETS])
        rows.append([BTN_MAIN_MENU])
        return self._make_reply_kb(rows)

    def _wallet_detail_reply_keyboard(self, w: WatchedWallet) -> Any:
        toggle_btn = BTN_ITEM_TOGGLE_PAUSE if w.is_active else BTN_ITEM_TOGGLE_RESUME
        return self._make_reply_kb(
            [
                [toggle_btn, BTN_ITEM_EDIT_USD],
                [BTN_ITEM_PRIORITY_TOGGLE, BTN_ITEM_REMOVE],
                [BTN_WALLET_LIST, BTN_MAIN_MENU],
            ]
        )

    def _prompt_reply_keyboard(
        self,
        *,
        presets: Optional[list[str]] = None,
        extra_top: Optional[list[str]] = None,
    ) -> Any:
        rows: list[list[str]] = []
        if extra_top:
            rows.append(extra_top)
        if presets:
            rows.extend(self._chunk_buttons(presets, cols=2))
        rows.append([BTN_CANCEL, BTN_MAIN_MENU])
        return self._make_reply_kb(rows)

    def _main_menu_keyboard(self, *, is_owner: bool) -> Any:
        rows: list[list[Any]] = [
            [
                InlineKeyboardButton("💧 Liquidity & Tokens", callback_data="menu:sec_tokens"),
                InlineKeyboardButton("🎯 Target Wallets", callback_data="menu:sec_wallets"),
            ],
            [
                InlineKeyboardButton("⚙️ Alerts & Settings", callback_data="menu:settings"),
                InlineKeyboardButton("🩺 System Health", callback_data="menu:health"),
            ],
        ]
        admin_tools_row: list[Any] = []
        if self._nfxcf_monitor is not None:
            admin_tools_row.append(
                InlineKeyboardButton("📊 nFXCF Counter", callback_data="nfxcf:count")
            )
        if is_owner:
            admin_tools_row.append(
                InlineKeyboardButton("👑 Manage Admins", callback_data="adm:list")
            )
        if admin_tools_row:
            rows.append(admin_tools_row)
        return InlineKeyboardMarkup(rows)

    def _public_user_keyboard(self, *, is_active: bool) -> Any:
        toggle_label = "🔕 Pause Alerts" if is_active else "🔔 Resume Alerts"
        rows = [
            [
                InlineKeyboardButton(toggle_label, callback_data="usr:toggle"),
                InlineKeyboardButton("🔄 Refresh Status", callback_data="usr:status"),
            ]
        ]
        return InlineKeyboardMarkup(rows)

    def _nfxcf_nav_keyboard(self, active: str = "count") -> Any:
        if InlineKeyboardButton is None or InlineKeyboardMarkup is None:
            return None
        return InlineKeyboardMarkup(
            [
                [
                    InlineKeyboardButton(
                        f"{'• ' if active == 'count' else ''}📊 কাউন্ট",
                        callback_data="nfxcf:count",
                    ),
                    InlineKeyboardButton(
                        f"{'• ' if active == 'today' else ''}📅 আজ",
                        callback_data="nfxcf:today",
                    ),
                    InlineKeyboardButton(
                        f"{'• ' if active == 'reward' else ''}💰 রিওয়ার্ড",
                        callback_data="nfxcf:reward",
                    ),
                ],
                [
                    InlineKeyboardButton("🔄 রিফ্রেশ", callback_data=f"nfxcf:{active}"),
                    InlineKeyboardButton("❓ সাহায্য", callback_data="nfxcf:help"),
                ],
                [InlineKeyboardButton("⬅️ Main Menu", callback_data="menu:home")],
            ]
        )

    def _chain_selector_keyboard(
        self,
        prefix: str,
        *,
        back_callback: str = "menu:home",
        back_label: str = "⬅️ Main Menu",
    ) -> Any:
        chain_buttons = [
            InlineKeyboardButton(f"⛓️ {chain.name}", callback_data=f"{prefix}:{key}")
            for key, chain in self._settings.chains.items()
        ]
        rows = self._chunk_buttons(chain_buttons, cols=2)
        nav_row = [InlineKeyboardButton(back_label, callback_data=back_callback)]
        if back_callback != "menu:home":
            nav_row.append(InlineKeyboardButton("🏠 Main Menu", callback_data="menu:home"))
        rows.append(nav_row)
        return InlineKeyboardMarkup(rows)

    async def _render_main_menu_text(self, *, is_owner: bool) -> str:
        tokens = await self._db.list_watched_tokens()
        active_tokens = sum(1 for t in tokens if t.is_active)
        wallets = await self._db.list_watched_wallets()
        active_wallets = sum(1 for w in wallets if w.is_active)
        active_users, total_users = await self._db.count_bot_users()
        admins = await self._db.list_bot_admins()
        cfg = await self._db.get_bot_config()
        alert_chat = cfg.alert_chat_id if cfg else self._settings.alert_chat_id
        default_min = cfg.default_min_usd if cfg else self._settings.default_min_usd
        prio_on = cfg.priority_outgoing_enabled if cfg else self._settings.priority_outgoing_enabled
        prio_min = cfg.priority_outgoing_min_usd if cfg else self._settings.priority_outgoing_min_usd
        pub_on = (
            cfg.public_notifications_enabled
            if cfg
            else self._settings.public_notifications_enabled
        )
        chains_str = ", ".join(c.name for c in self._settings.chains.values())
        role_badge = "👑 Owner" if is_owner else "🛡️ Admin"

        return (
            f"📡 <b>Crypto Liquidity & Wallet Radar — Control Panel</b>\n"
            f"🔐 <b>Role:</b> {role_badge}\n\n"
            f"📋 <b>DEX Watchlist:</b> {active_tokens} active / {len(tokens)} total\n"
            f"🎯 <b>Target Wallets:</b> {active_wallets} active / {len(wallets)} total\n"
            f"👥 <b>DM Subscribers:</b> {active_users} active / {total_users} total\n"
            f"📣 <b>Public Notifications:</b> {'🟢 ON' if pub_on else '🔴 OFF'}\n"
            f"🛡️ <b>Delegated Admins:</b> {len(admins)}\n"
            f"🚨 <b>Priority Outgoing:</b> {'🟢 ON' if prio_on else '🔴 OFF'} (≥ {fmt_usd(prio_min)})\n"
            f"📢 <b>Alert Chat ID:</b> <code>{alert_chat}</code>\n"
            f"🎯 <b>Default Min Threshold:</b> {fmt_usd(default_min)}\n"
            f"⛓️ <b>Chains:</b> {esc(chains_str)}\n\n"
            "Choose an action below:"
        )

    async def _render_public_user_text(self, first_name: Optional[str], is_active: bool) -> str:
        try:
            tokens = await self._db.list_watched_tokens(active_only=True)
        except Exception:
            tokens = []
        pub_on = self._cached_public_notifications_enabled
        try:
            cfg = await self._db.get_bot_config()
            if cfg is not None:
                pub_on = bool(cfg.public_notifications_enabled)
                self._cached_public_notifications_enabled = pub_on
        except Exception:
            pass
        greeting = f"Hi <b>{esc(first_name)}</b>!" if first_name else "Welcome!"
        status_line = (
            "🔔 <b>Inbox Alerts:</b> <b>ACTIVE</b> — You will receive real-time DM notifications "
            "whenever qualifying new liquidity is added."
            if is_active
            else "🔕 <b>Inbox Alerts:</b> <b>PAUSED</b> — Tap below or send /start anytime to resume."
        )
        pub_notice = (
            ""
            if pub_on
            else "\n⚠️ <b>Public Broadcasts:</b> Currently paused by administrators."
        )
        return (
            f"💧 <b>Crypto Liquidity Radar</b>\n\n"
            f"{greeting}\n"
            f"{status_line}{pub_notice}\n\n"
            f"📡 <b>Currently Monitored Tokens:</b> <b>{len(tokens)}</b>\n"
            f"Commands: /start (enable alerts) · /stop (pause alerts)"
        )

    async def _safe_edit(self, query: Any, text: str, reply_markup: Any = None) -> None:
        try:
            await query.edit_message_text(
                text=text,
                parse_mode=ParseMode.HTML if ParseMode is not None else "HTML",
                reply_markup=reply_markup,
                disable_web_page_preview=True,
            )
        except BadRequest as exc:
            if "message is not modified" not in str(exc).lower():
                raise

    # -------------------------------------------------------------------------
    # Access Control Helpers
    # -------------------------------------------------------------------------
    async def _deny_if_not_admin(self, update: Any) -> bool:
        user = update.effective_user
        uid = user.id if user else None
        if not await self.is_admin(uid):
            if update.callback_query:
                await update.callback_query.answer("⛔ Admin access required.", show_alert=True)
            elif update.effective_message:
                await update.effective_message.reply_text(
                    "⛔ Access denied. Admin controls are restricted to authorized administrators.\n"
                    "Use /start to manage your personal DM liquidity alerts."
                )
            logger.warning(
                "Blocked unauthorized admin access attempt",
                extra={"ctx": {"user_id": uid}},
            )
            return True
        return False

    async def _deny_if_not_owner(self, update: Any) -> bool:
        user = update.effective_user
        uid = user.id if user else None
        if not self.is_owner(uid):
            if update.callback_query:
                await update.callback_query.answer(
                    "👑 Owner privilege required for admin management.", show_alert=True
                )
            elif update.effective_message:
                await update.effective_message.reply_text(
                    "👑 Access denied. Only the Bot Owner can manage Admins."
                )
            logger.warning(
                "Blocked non-owner admin-management attempt",
                extra={"ctx": {"user_id": uid}},
            )
            return True
        return False

    async def _register_dm_subscriber(self, update: Any, *, is_active: bool = True) -> None:
        """Persist a user's DM chat_id in `bot_users` when they interact in private chat."""
        chat = update.effective_chat
        user = update.effective_user
        if chat is None or user is None:
            return
        if getattr(chat, "type", "private") != "private":
            return
        try:
            await self._db.upsert_bot_user(
                chat_id=chat.id,
                username=getattr(user, "username", None),
                first_name=getattr(user, "first_name", None),
                is_active=is_active,
            )
        except Exception as exc:
            logger.warning(
                "Failed to persist bot_users opt-in",
                extra={"ctx": {"chat_id": chat.id, "error": str(exc)}},
            )

    # -------------------------------------------------------------------------
    # Command Handlers
    # -------------------------------------------------------------------------
    async def _cmd_start(self, update: Any, _context: ContextTypes.DEFAULT_TYPE) -> None:
        if update.effective_message is None:
            return
        user = update.effective_user
        uid = user.id if user else None
        parse_mode = ParseMode.HTML if ParseMode is not None else "HTML"

        # Always register/reactivate private DM users for inbox alerts
        await self._register_dm_subscriber(update, is_active=True)

        if await self.is_admin(uid):
            assert uid is not None
            self._flows.pop(uid, None)
            owner = self.is_owner(uid)
            text = await self._render_main_menu_text(is_owner=owner)
            await update.effective_message.reply_text(
                text=text,
                parse_mode=parse_mode,
                reply_markup=self._admin_reply_keyboard(is_owner=owner),
            )
            return

        # Regular user welcome & opt-in confirmation with docked bottom Reply Keyboard
        first_name = getattr(user, "first_name", None) if user else None
        text = await self._render_public_user_text(first_name, is_active=True)
        await update.effective_message.reply_text(
            text=text,
            parse_mode=parse_mode,
            reply_markup=self._public_reply_keyboard(is_active=True),
        )

    async def _cmd_stop(self, update: Any, _context: ContextTypes.DEFAULT_TYPE) -> None:
        if update.effective_message is None:
            return
        user = update.effective_user
        uid = user.id if user else None
        chat = update.effective_chat
        parse_mode = ParseMode.HTML if ParseMode is not None else "HTML"
        if chat is not None and getattr(chat, "type", "private") == "private":
            await self._register_dm_subscriber(update, is_active=False)
        first_name = getattr(user, "first_name", None) if user else None
        text = await self._render_public_user_text(first_name, is_active=False)
        kb = (
            self._admin_reply_keyboard(is_owner=self.is_owner(uid))
            if await self.is_admin(uid)
            else self._public_reply_keyboard(is_active=False)
        )
        await update.effective_message.reply_text(
            text=text,
            parse_mode=parse_mode,
            reply_markup=kb,
        )

    async def _cmd_admin(self, update: Any, _context: ContextTypes.DEFAULT_TYPE) -> None:
        if await self._deny_if_not_admin(update):
            return
        if update.effective_message is None:
            return
        uid = int(update.effective_user.id)
        self._flows.pop(uid, None)
        owner = self.is_owner(uid)
        text = await self._render_main_menu_text(is_owner=owner)
        await update.effective_message.reply_text(
            text=text,
            parse_mode=ParseMode.HTML if ParseMode is not None else "HTML",
            reply_markup=self._admin_reply_keyboard(is_owner=owner),
        )

    async def _cmd_live(self, update: Any, _context: ContextTypes.DEFAULT_TYPE) -> None:
        if await self._deny_if_not_admin(update):
            return
        if update.effective_message is None:
            return
        uid = int(update.effective_user.id)
        self._flows.pop(uid, None)
        parse_mode = ParseMode.HTML if ParseMode is not None else "HTML"
        await update.effective_message.reply_text("⏳ Fetching live on-chain liquidity…")
        text, _ = await self._build_live_all_view()
        await update.effective_message.reply_text(
            text=text,
            parse_mode=parse_mode,
            reply_markup=self._tokens_hub_reply_keyboard(),
            disable_web_page_preview=True,
        )

    async def _cmd_health(self, update: Any, _context: ContextTypes.DEFAULT_TYPE) -> None:
        if await self._deny_if_not_admin(update):
            return
        if update.effective_message is None:
            return
        text, _ = await self._build_health_view()
        await update.effective_message.reply_text(
            text=text,
            parse_mode=ParseMode.HTML if ParseMode is not None else "HTML",
            reply_markup=self._health_reply_keyboard(),
            disable_web_page_preview=True,
        )

    async def _cmd_public_notifications(
        self, update: Any, context: ContextTypes.DEFAULT_TYPE
    ) -> None:
        """Admin-only command to view or toggle global Public User Notifications ON/OFF."""
        if await self._deny_if_not_admin(update):
            return
        if update.effective_message is None:
            return
        parse_mode = ParseMode.HTML if ParseMode is not None else "HTML"
        args = [str(a).strip().lower() for a in (getattr(context, "args", None) or []) if str(a).strip()]
        try:
            cfg = await self._db.get_bot_config()
            current = (
                bool(cfg.public_notifications_enabled)
                if cfg is not None
                else self._cached_public_notifications_enabled
            )
        except Exception as exc:
            logger.warning(
                "Failed to load bot_config in /public command",
                extra={"ctx": {"error": str(exc)[:120]}},
            )
            current = self._cached_public_notifications_enabled

        action = args[0] if args else "status"
        desired_state: Optional[bool] = None
        if action in ("on", "enable", "enabled", "1", "true"):
            desired_state = True
        elif action in ("off", "disable", "disabled", "0", "false"):
            desired_state = False
        elif action == "toggle":
            desired_state = not current

        if desired_state is not None:
            try:
                await self._db.update_bot_config(public_notifications_enabled=desired_state)
                self._cached_public_notifications_enabled = desired_state
            except Exception as exc:
                logger.warning(
                    "Failed to persist public_notifications_enabled in /public command",
                    extra={"ctx": {"error": str(exc)[:120]}},
                )
                await update.effective_message.reply_text(
                    text=f"❌ Failed to update Public Notifications setting: {esc(exc)}",
                    parse_mode=parse_mode,
                    disable_web_page_preview=True,
                )
                return
            new_state = desired_state
            status_line = (
                "✅ <b>Public Notifications turned 🟢 ON.</b>"
                if new_state
                else "🔕 <b>Public Notifications turned 🔴 OFF.</b>"
            )
        else:
            new_state = current
            badge = "🟢 ON" if new_state else "🔴 OFF"
            status_line = f"📣 <b>Public Notifications:</b> {badge}"

        try:
            active_users, total_users = await self._db.count_bot_users()
        except Exception:
            active_users, total_users = 0, 0
        text = (
            f"{status_line}\n\n"
            f"👥 <b>Opted-In Public Users:</b> {active_users} active / {total_users} total\n"
            "• When <b>ON</b>, opted-in public users receive configured alerts.\n"
            "• When <b>OFF</b>, public users do not receive alerts (admin & primary alert chat remain active).\n\n"
            "Usage: <code>/public on</code> · <code>/public off</code> · <code>/public toggle</code>"
        )
        cfg_eff = await self._load_effective_bot_config()
        cfg_eff.public_notifications_enabled = new_state
        kb = self._public_settings_reply_keyboard(cfg_eff)
        await update.effective_message.reply_text(
            text=text,
            parse_mode=parse_mode,
            reply_markup=kb,
            disable_web_page_preview=True,
        )

    # -------------------------------------------------------------------------
    # Isolated nFXCF Participant Counter Command Handlers (Admin-Only, Bengali, Read-Only DB)
    # -------------------------------------------------------------------------
    async def _render_nfxcf_view(self, view: str) -> tuple[str, Any]:
        if view == "help":
            return format_nfxcf_help_bn(), self._nfxcf_nav_keyboard("help")
        if self._nfxcf_monitor is None:
            return (
                "⚠️ <b>nFXCF কাউন্টার এই মুহূর্তে নিষ্ক্রিয় আছে।</b>\n"
                "চালু করতে <code>NFXCF_ENABLED=true</code> সেট করুন।",
                None,
            )
        try:
            if view == "today":
                daily = await self._nfxcf_monitor.get_daily_metrics()
                return format_nfxcf_today_bn(daily), self._nfxcf_nav_keyboard("today")
            if view == "reward":
                metrics = await self._nfxcf_monitor.get_metrics()
                return format_nfxcf_reward_bn(metrics), self._nfxcf_nav_keyboard("reward")
            metrics = await self._nfxcf_monitor.get_metrics()
            return format_nfxcf_count_bn(metrics), self._nfxcf_nav_keyboard("count")
        except Exception as exc:
            logger.warning(
                "Failed to load nFXCF metrics from store",
                extra={"ctx": {"view": view, "error": str(exc)[:140]}},
            )
            return (
                "⚠️ <b>nFXCF ডেটা এই মুহূর্তে লোড করা যায়নি।</b>\n"
                "ডেটাবেস সাময়িকভাবে ব্যস্ত আছে; অনুগ্রহ করে কিছুক্ষণ পর আবার চেষ্টা করুন।",
                self._nfxcf_nav_keyboard(view if view in ("count", "today", "reward", "help") else "count"),
            )

    async def _cmd_nfxcf_count(self, update: Any, _context: ContextTypes.DEFAULT_TYPE) -> None:
        if await self._deny_if_not_admin(update):
            return
        if update.effective_message is None:
            return
        if update.effective_user is not None:
            self._last_nfxcf_view[int(update.effective_user.id)] = "count"
        text, _ = await self._render_nfxcf_view("count")
        await update.effective_message.reply_text(
            text=text,
            parse_mode=ParseMode.HTML if ParseMode is not None else "HTML",
            reply_markup=self._nfxcf_reply_keyboard(),
            disable_web_page_preview=True,
        )

    async def _cmd_nfxcf_today(self, update: Any, _context: ContextTypes.DEFAULT_TYPE) -> None:
        if await self._deny_if_not_admin(update):
            return
        if update.effective_message is None:
            return
        if update.effective_user is not None:
            self._last_nfxcf_view[int(update.effective_user.id)] = "today"
        text, _ = await self._render_nfxcf_view("today")
        await update.effective_message.reply_text(
            text=text,
            parse_mode=ParseMode.HTML if ParseMode is not None else "HTML",
            reply_markup=self._nfxcf_reply_keyboard(),
            disable_web_page_preview=True,
        )

    async def _cmd_nfxcf_reward(self, update: Any, _context: ContextTypes.DEFAULT_TYPE) -> None:
        if await self._deny_if_not_admin(update):
            return
        if update.effective_message is None:
            return
        if update.effective_user is not None:
            self._last_nfxcf_view[int(update.effective_user.id)] = "reward"
        text, _ = await self._render_nfxcf_view("reward")
        await update.effective_message.reply_text(
            text=text,
            parse_mode=ParseMode.HTML if ParseMode is not None else "HTML",
            reply_markup=self._nfxcf_reply_keyboard(),
            disable_web_page_preview=True,
        )

    async def _cmd_nfxcf_help(self, update: Any, _context: ContextTypes.DEFAULT_TYPE) -> None:
        if await self._deny_if_not_admin(update):
            return
        if update.effective_message is None:
            return
        if update.effective_user is not None:
            self._last_nfxcf_view[int(update.effective_user.id)] = "help"
        text, _ = await self._render_nfxcf_view("help")
        await update.effective_message.reply_text(
            text=text,
            parse_mode=ParseMode.HTML if ParseMode is not None else "HTML",
            reply_markup=self._nfxcf_reply_keyboard(),
            disable_web_page_preview=True,
        )

    # -------------------------------------------------------------------------
    # View Builders
    # -------------------------------------------------------------------------
    async def _build_admin_management_view(self) -> tuple[str, Any]:
        """Owner-only view listing Owner and all delegated Admins with revoke controls."""
        admins = await self._db.list_bot_admins()
        lines = [
            "👑 <b>Admin Role Management (Owner Only)</b>",
            "",
            f"👑 <b>Owner:</b> <code>{self._settings.admin_id}</code> (Full Access)",
            "",
        ]
        rows: list[list[Any]] = []
        if not admins:
            lines.append("<i>No delegated Admins added yet.</i>")
        else:
            lines.append("<b>Delegated Admins:</b>")
            revoke_buttons: list[Any] = []
            for adm in admins:
                lbl = f" — {esc(adm.label)}" if adm.label else ""
                lines.append(f"• 🛡️ <code>{adm.user_id}</code>{lbl}")
                btn_label = f"🗑️ {adm.label or adm.user_id}"
                revoke_buttons.append(
                    InlineKeyboardButton(btn_label[:32], callback_data=f"adm:delask:{adm.user_id}")
                )
            rows.extend(self._chunk_buttons(revoke_buttons, cols=2))

        rows.append(
            [
                InlineKeyboardButton("➕ Add Admin", callback_data="adm:add"),
                InlineKeyboardButton("⬅️ Main Menu", callback_data="menu:home"),
            ]
        )
        return "\n".join(lines), InlineKeyboardMarkup(rows)

    async def _build_tokens_hub_view(self) -> tuple[str, Any]:
        """Focused Liquidity & Token Monitoring sub-menu."""
        tokens = await self._db.list_watched_tokens()
        active_tokens = sum(1 for t in tokens if t.is_active)
        with_pool = sum(1 for t in tokens if t.pair_address)
        cfg = await self._db.get_bot_config()
        default_min = cfg.default_min_usd if cfg else self._settings.default_min_usd
        chains_str = ", ".join(c.name for c in self._settings.chains.values())
        text = (
            "💧 <b>Liquidity &amp; Token Radar</b>\n\n"
            f"📋 <b>Watchlist:</b> {active_tokens} active / {len(tokens)} total ({with_pool} with pools)\n"
            f"🎯 <b>Default Min Threshold:</b> <b>{fmt_usd(default_min)}</b>\n"
            f"⛓️ <b>Active Chains:</b> {esc(chains_str)}\n\n"
            "Select a token or liquidity action:"
        )
        kb = InlineKeyboardMarkup(
            [
                [
                    InlineKeyboardButton("➕ Add Token", callback_data="menu:add"),
                    InlineKeyboardButton("📋 Watchlist", callback_data="menu:watchlist:0"),
                ],
                [
                    InlineKeyboardButton("📊 Live Liquidity", callback_data="menu:live_all"),
                    InlineKeyboardButton("🔎 Quick Check", callback_data="menu:quick_check"),
                ],
                [InlineKeyboardButton("⬅️ Main Menu", callback_data="menu:home")],
            ]
        )
        return text, kb

    async def _build_wallets_hub_view(self) -> tuple[str, Any]:
        """Focused Target Wallet Monitoring sub-menu."""
        wallets = await self._db.list_watched_wallets()
        active_wallets = sum(1 for w in wallets if w.is_active)
        cfg = await self._db.get_bot_config()
        prio_on = cfg.priority_outgoing_enabled if cfg else self._settings.priority_outgoing_enabled
        prio_min = cfg.priority_outgoing_min_usd if cfg else self._settings.priority_outgoing_min_usd
        text = (
            "🎯 <b>Target Wallets &amp; Contracts</b>\n\n"
            f"👛 <b>Tracked Wallets:</b> {active_wallets} active / {len(wallets)} total\n"
            f"🚨 <b>Priority Outgoing:</b> {'🟢 ON' if prio_on else '🔴 OFF'} (≥ {fmt_usd(prio_min)})\n\n"
            "Manage target wallets or configure thresholds:"
        )
        kb = InlineKeyboardMarkup(
            [
                [
                    InlineKeyboardButton("👛 Add Wallet", callback_data="menu:add_wallet"),
                    InlineKeyboardButton("📋 Wallet List", callback_data="menu:wallets:0"),
                ],
                [
                    InlineKeyboardButton("🚨 Priority Settings", callback_data="menu:sec_alerts"),
                    InlineKeyboardButton("⬅️ Main Menu", callback_data="menu:home"),
                ],
            ]
        )
        return text, kb

    async def _build_watchlist_view(self, page: int) -> tuple[str, Any]:
        tokens = await self._db.list_watched_tokens()
        if not tokens:
            kb = InlineKeyboardMarkup(
                [
                    [
                        InlineKeyboardButton("➕ Add First Token", callback_data="menu:add"),
                        InlineKeyboardButton("⬅️ Tokens Hub", callback_data="menu:sec_tokens"),
                    ],
                    [InlineKeyboardButton("🏠 Main Menu", callback_data="menu:home")],
                ]
            )
            return (
                "📋 <b>Manage Watchlist</b>\n\nNo tokens tracked yet. Tap <b>➕ Add First Token</b>.",
                kb,
            )

        total_pages = max(1, (len(tokens) + WATCHLIST_PAGE_SIZE - 1) // WATCHLIST_PAGE_SIZE)
        page = max(0, min(page, total_pages - 1))
        chunk = tokens[page * WATCHLIST_PAGE_SIZE : (page + 1) * WATCHLIST_PAGE_SIZE]

        lines = [f"📋 <b>Manage Watchlist</b> (Page {page + 1}/{total_pages})", ""]
        token_buttons: list[Any] = []
        for tok in chunk:
            icon = "🟢" if tok.is_active else "⏸️"
            pair_tag = "✅ Pool" if tok.pair_address else "👀 Watching PairCreated"
            lines.append(
                f"{icon} <b>{esc(tok.symbol)}</b> [{esc(tok.chain.upper())}] — "
                f"Min: {fmt_usd(tok.min_usd_threshold)} · {pair_tag}"
            )
            token_buttons.append(
                InlineKeyboardButton(
                    f"{icon} {tok.symbol} ({tok.chain.upper()})",
                    callback_data=f"tok:view:{tok.id}:{page}",
                )
            )
        rows = self._chunk_buttons(token_buttons, cols=2)

        nav: list[Any] = []
        if page > 0:
            nav.append(InlineKeyboardButton("◀️ Prev", callback_data=f"menu:watchlist:{page - 1}"))
        if page + 1 < total_pages:
            nav.append(InlineKeyboardButton("Next ▶️", callback_data=f"menu:watchlist:{page + 1}"))
        if nav:
            rows.append(nav)

        rows.append(
            [
                InlineKeyboardButton("➕ Add Token", callback_data="menu:add"),
                InlineKeyboardButton("⬅️ Tokens Hub", callback_data="menu:sec_tokens"),
            ]
        )
        rows.append([InlineKeyboardButton("🏠 Main Menu", callback_data="menu:home")])
        return "\n".join(lines), InlineKeyboardMarkup(rows)

    async def _build_token_detail_view(self, token_id: int, page: int = 0) -> tuple[str, Any]:
        tok = await self._db.get_watched_token_by_id(token_id)
        if not tok:
            return await self._build_watchlist_view(page)

        chain = self._settings.chains.get(tok.chain)
        chain_name = chain.name if chain else tok.chain.upper()
        status_label = "🟢 Active" if tok.is_active else "⏸️ Paused"
        toggle_label = "⏸️ Pause Monitoring" if tok.is_active else "▶️ Resume Monitoring"
        pair_line = (
            f"<code>{esc(tok.pair_address)}</code> ({esc(tok.dex_name or 'DEX')})"
            if tok.pair_address
            else "<i>Not created yet (watching factories)</i>"
        )

        text = (
            f"🪙 <b>{esc(tok.name)} (${esc(tok.symbol)})</b>\n\n"
            f"📡 <b>Status:</b> {status_label}\n"
            f"⛓️ <b>Chain:</b> {esc(chain_name)}\n"
            f"📄 <b>Contract:</b> <code>{esc(tok.token_address)}</code>\n"
            f"🔢 <b>Decimals:</b> {tok.decimals}\n"
            f"💧 <b>Pair:</b> {pair_line}\n"
            f"🎯 <b>Min Liquidity Alert:</b> <b>{fmt_usd(tok.min_usd_threshold)}</b>\n"
            f"🧱 <b>Last Synced Block:</b> <code>{tok.last_checked_block:,}</code>"
        )

        kb = InlineKeyboardMarkup(
            [
                [
                    InlineKeyboardButton(toggle_label, callback_data=f"tok:toggle:{tok.id}:{page}"),
                    InlineKeyboardButton("💵 Edit Min USD", callback_data=f"tok:thresh:{tok.id}:{page}"),
                ],
                [
                    InlineKeyboardButton("📊 Live Liquidity", callback_data=f"tok:live:{tok.id}:{page}"),
                    InlineKeyboardButton("🔄 Re-scan Pairs", callback_data=f"tok:rescan:{tok.id}:{page}"),
                ],
                [
                    InlineKeyboardButton("🗑️ Remove Token", callback_data=f"tok:delask:{tok.id}:{page}"),
                    InlineKeyboardButton("⬅️ Watchlist", callback_data=f"menu:watchlist:{page}"),
                ],
                [InlineKeyboardButton("🏠 Main Menu", callback_data="menu:home")],
            ]
        )
        return text, kb

    async def _build_live_all_view(self) -> tuple[str, Any]:
        tokens = await self._db.list_watched_tokens()
        tokens_by_key = {(t.chain.lower(), t.token_address.lower()): t for t in tokens}
        snapshots = await self._monitor.fetch_all_watchlist_liquidity()
        text = format_live_liquidity_summary_html(snapshots, tokens_by_key, self._settings.chains)
        kb = InlineKeyboardMarkup(
            [
                [
                    InlineKeyboardButton("🔄 Refresh All", callback_data="menu:live_all"),
                    InlineKeyboardButton("🔎 Quick Check", callback_data="menu:quick_check"),
                ],
                [
                    InlineKeyboardButton("⬅️ Tokens Hub", callback_data="menu:sec_tokens"),
                    InlineKeyboardButton("🏠 Main Menu", callback_data="menu:home"),
                ],
            ]
        )
        return text, kb

    async def _load_effective_bot_config(self) -> BotConfig:
        cfg = await self._db.get_bot_config()
        if cfg is not None:
            return cfg
        return BotConfig(
            admin_id=self._settings.admin_id,
            alert_chat_id=self._settings.alert_chat_id,
            default_min_usd=self._settings.default_min_usd,
            priority_outgoing_enabled=self._settings.priority_outgoing_enabled,
            priority_outgoing_min_usd=self._settings.priority_outgoing_min_usd,
            public_notifications_enabled=self._settings.public_notifications_enabled,
        )

    async def _build_settings_view(self) -> tuple[str, Any]:
        """Top-level Alerts & Settings hub with quick ON/OFF toggles and focused sub-menus."""
        cfg = await self._load_effective_bot_config()
        active_users, total_users = await self._db.count_bot_users()
        prio_badge = "🟢 ON" if cfg.priority_outgoing_enabled else "🔴 OFF"
        pub_badge = "🟢 ON" if cfg.public_notifications_enabled else "🔴 OFF"
        pub_btn = "📣 Public: ON" if cfg.public_notifications_enabled else "🔕 Public: OFF"
        prio_btn = "🚨 Priority: ON" if cfg.priority_outgoing_enabled else "🔕 Priority: OFF"
        text = (
            "⚙️ <b>Bot &amp; Alert Settings</b>\n\n"
            f"👑 <b>Owner ID:</b> <code>{cfg.admin_id}</code>\n"
            f"📢 <b>Primary Alert Chat ID:</b> <code>{cfg.alert_chat_id}</code>\n"
            f"👥 <b>Opted-In User DMs:</b> {active_users} active / {total_users} total\n"
            f"📣 <b>Public Notifications:</b> {pub_badge}\n"
            f"🎯 <b>Global Default Min USD:</b> <b>{fmt_usd(cfg.default_min_usd)}</b>\n"
            f"🚨 <b>Priority Outgoing Alerts:</b> {prio_badge}\n"
            f"⚡ <b>Priority Outgoing Min USD:</b> <b>{fmt_usd(cfg.priority_outgoing_min_usd)}</b>\n"
            f"⏱️ <b>Poll Interval:</b> {self._settings.poll_interval_seconds}s"
        )
        kb = InlineKeyboardMarkup(
            [
                [
                    InlineKeyboardButton(pub_btn, callback_data="set:pub_toggle"),
                    InlineKeyboardButton(prio_btn, callback_data="set:prio_toggle"),
                ],
                [
                    InlineKeyboardButton("📢 Channels & Public", callback_data="menu:sec_public"),
                    InlineKeyboardButton("🎯 Thresholds & Priority", callback_data="menu:sec_alerts"),
                ],
                [
                    InlineKeyboardButton("🧪 Send Test Alert", callback_data="set:test_alert"),
                    InlineKeyboardButton("⬅️ Main Menu", callback_data="menu:home"),
                ],
            ]
        )
        return text, kb

    async def _build_public_settings_view(self) -> tuple[str, Any]:
        """Focused sub-menu for Primary Alert Channel and Public DM Notification controls."""
        cfg = await self._load_effective_bot_config()
        active_users, total_users = await self._db.count_bot_users()
        pub_badge = "🟢 ON" if cfg.public_notifications_enabled else "🔴 OFF"
        pub_btn = (
            "🔕 Turn OFF Public"
            if cfg.public_notifications_enabled
            else "📣 Turn ON Public"
        )
        text = (
            "📢 <b>Channels &amp; Public Notifications</b>\n\n"
            f"📢 <b>Primary Alert Chat ID:</b> <code>{cfg.alert_chat_id}</code>\n"
            f"📣 <b>Public Notifications:</b> {pub_badge}\n"
            f"👥 <b>Opted-In Public Users:</b> {active_users} active / {total_users} total\n\n"
            "• <b>ON:</b> Opted-in public users receive configured alerts.\n"
            "• <b>OFF:</b> Public users are muted; primary alert chat &amp; admins stay active."
        )
        kb = InlineKeyboardMarkup(
            [
                [
                    InlineKeyboardButton(pub_btn, callback_data="set:pub_toggle"),
                    InlineKeyboardButton("📢 Alert Chat ID", callback_data="set:alert_chat"),
                ],
                [
                    InlineKeyboardButton("🧪 Send Test Alert", callback_data="set:test_alert"),
                    InlineKeyboardButton("⬅️ Settings", callback_data="menu:settings"),
                ],
                [InlineKeyboardButton("🏠 Main Menu", callback_data="menu:home")],
            ]
        )
        return text, kb

    async def _build_alert_thresholds_view(self) -> tuple[str, Any]:
        """Focused sub-menu for Global USD Thresholds and Priority Outgoing alerts."""
        cfg = await self._load_effective_bot_config()
        prio_badge = "🟢 ON" if cfg.priority_outgoing_enabled else "🔴 OFF"
        prio_btn = (
            "🔕 Turn OFF Priority"
            if cfg.priority_outgoing_enabled
            else "🚨 Turn ON Priority"
        )
        text = (
            "🎯 <b>Thresholds &amp; Priority Outgoing</b>\n\n"
            f"💵 <b>Global Default Min USD:</b> <b>{fmt_usd(cfg.default_min_usd)}</b>\n"
            f"🚨 <b>Priority Outgoing Alerts:</b> {prio_badge}\n"
            f"⚡ <b>Priority Outgoing Min USD:</b> <b>{fmt_usd(cfg.priority_outgoing_min_usd)}</b>\n"
            f"⏱️ <b>Poll Interval:</b> {self._settings.poll_interval_seconds}s"
        )
        kb = InlineKeyboardMarkup(
            [
                [
                    InlineKeyboardButton("💵 Default Min USD", callback_data="set:default_min"),
                    InlineKeyboardButton("⚡ Priority Min USD", callback_data="set:prio_min"),
                ],
                [
                    InlineKeyboardButton(prio_btn, callback_data="set:prio_toggle"),
                    InlineKeyboardButton("⬅️ Settings", callback_data="menu:settings"),
                ],
                [InlineKeyboardButton("🏠 Main Menu", callback_data="menu:home")],
            ]
        )
        return text, kb

    # -------------------------------------------------------------------------
    # Target Wallet View Builders
    # -------------------------------------------------------------------------
    def _format_wallet_targets_label(self, chain_key: str, targets: list[str]) -> str:
        if not targets:
            return "None"
        if any(t.strip().upper() == "ALL" for t in targets):
            return "All Tracked Tokens (Native + Stablecoins + Custom)"
        chain = self._settings.chains.get(chain_key.lower())
        labels: list[str] = []
        seen: set[str] = set()
        for raw in targets:
            t = raw.strip()
            if not t:
                continue
            up = t.upper()
            if up == "NATIVE" or (chain and up == chain.native_symbol.upper()):
                lbl = chain.native_symbol if chain else "NATIVE"
            elif chain and t.lower() in chain.builtin_tokens:
                lbl = chain.builtin_tokens[t.lower()].symbol
            elif is_valid_evm_address(t):
                lbl = short_addr(t)
            else:
                lbl = up
            if lbl not in seen:
                seen.add(lbl)
                labels.append(lbl)
        return ", ".join(labels) or "None"

    async def _build_wallet_list_view(self, page: int) -> tuple[str, Any]:
        wallets = await self._db.list_watched_wallets()
        if not wallets:
            kb = InlineKeyboardMarkup(
                [
                    [
                        InlineKeyboardButton("👛 Add First Wallet", callback_data="menu:add_wallet"),
                        InlineKeyboardButton("⬅️ Wallets Hub", callback_data="menu:sec_wallets"),
                    ],
                    [InlineKeyboardButton("🏠 Main Menu", callback_data="menu:home")],
                ]
            )
            return (
                "🎯 <b>Target Wallets / Contracts</b>\n\n"
                "No target wallets tracked yet. Tap <b>👛 Add First Wallet</b> to monitor token inflows &amp; priority outflows.",
                kb,
            )

        total_pages = max(1, (len(wallets) + WATCHLIST_PAGE_SIZE - 1) // WATCHLIST_PAGE_SIZE)
        page = max(0, min(page, total_pages - 1))
        chunk = wallets[page * WATCHLIST_PAGE_SIZE : (page + 1) * WATCHLIST_PAGE_SIZE]

        lines = [f"🎯 <b>Target Wallets / Contracts</b> (Page {page + 1}/{total_pages})", ""]
        wallet_buttons: list[Any] = []
        for w in chunk:
            icon = "🟢" if w.is_active else "⏸️"
            title = w.label or short_addr(w.wallet_address)
            prio_icon = "🚨" if w.priority_outgoing_enabled else "🔕"
            lines.append(
                f"{icon} <b>{esc(title)}</b> [{esc(w.chain.upper())}] — "
                f"In ≥ {fmt_usd(w.min_usd_threshold)} · {prio_icon}"
            )
            wallet_buttons.append(
                InlineKeyboardButton(
                    f"{icon} {title[:16]} ({w.chain.upper()})",
                    callback_data=f"wal:view:{w.id}:{page}",
                )
            )
        rows = self._chunk_buttons(wallet_buttons, cols=2)

        nav: list[Any] = []
        if page > 0:
            nav.append(InlineKeyboardButton("◀️ Prev", callback_data=f"menu:wallets:{page - 1}"))
        if page + 1 < total_pages:
            nav.append(InlineKeyboardButton("Next ▶️", callback_data=f"menu:wallets:{page + 1}"))
        if nav:
            rows.append(nav)

        rows.append(
            [
                InlineKeyboardButton("👛 Add Wallet", callback_data="menu:add_wallet"),
                InlineKeyboardButton("⬅️ Wallets Hub", callback_data="menu:sec_wallets"),
            ]
        )
        rows.append([InlineKeyboardButton("🏠 Main Menu", callback_data="menu:home")])
        return "\n".join(lines), InlineKeyboardMarkup(rows)

    async def _build_wallet_detail_view(self, wallet_id: int, page: int = 0) -> tuple[str, Any]:
        w = await self._db.get_watched_wallet_by_id(wallet_id)
        if not w:
            return await self._build_wallet_list_view(page)

        cfg = await self._db.get_bot_config()
        chain = self._settings.chains.get(w.chain)
        chain_name = chain.name if chain else w.chain.upper()
        status_label = "🟢 Active" if w.is_active else "⏸️ Paused"
        toggle_label = "⏸️ Pause" if w.is_active else "▶️ Resume"
        targets_str = self._format_wallet_targets_label(w.chain, w.target_tokens)

        global_prio_on = cfg.priority_outgoing_enabled if cfg else self._settings.priority_outgoing_enabled
        global_prio_usd = cfg.priority_outgoing_min_usd if cfg else self._settings.priority_outgoing_min_usd
        eff_prio_usd = w.priority_outgoing_threshold if w.priority_outgoing_threshold is not None else global_prio_usd
        prio_status = (
            f"🟢 ON (≥ {fmt_usd(eff_prio_usd)})"
            if (global_prio_on and w.priority_outgoing_enabled)
            else "🔴 OFF"
        )

        title = f"{esc(w.label)} — " if w.label else ""
        text = (
            f"🎯 <b>{title}Target Wallet Details</b>\n\n"
            f"📡 <b>Status:</b> {status_label}\n"
            f"⛓️ <b>Chain:</b> {esc(chain_name)}\n"
            f"📄 <b>Address:</b> <code>{esc(w.wallet_address)}</code>\n"
            f"🪙 <b>Target Tokens:</b> {esc(targets_str)}\n"
            f"📥 <b>Inflow Min Threshold:</b> <b>{fmt_usd(w.min_usd_threshold)}</b>\n"
            f"🚨 <b>Priority Outgoing:</b> {prio_status}\n"
            f"🧱 <b>Last Synced Block:</b> <code>{w.last_checked_block:,}</code>"
        )
        kb = InlineKeyboardMarkup(
            [
                [
                    InlineKeyboardButton(toggle_label, callback_data=f"wal:toggle:{w.id}:{page}"),
                    InlineKeyboardButton("💵 Inflow USD", callback_data=f"wal:thresh:{w.id}:{page}"),
                ],
                [
                    InlineKeyboardButton("🚨 Priority Outgoing", callback_data=f"wal:prio:{w.id}:{page}"),
                    InlineKeyboardButton("🗑️ Remove", callback_data=f"wal:delask:{w.id}:{page}"),
                ],
                [
                    InlineKeyboardButton("⬅️ Wallets", callback_data=f"menu:wallets:{page}"),
                    InlineKeyboardButton("🏠 Main Menu", callback_data="menu:home"),
                ],
            ]
        )
        return text, kb

    def _build_wallet_token_picker(self, flow: _AdminFlowState) -> tuple[str, Any]:
        chain = self._settings.chains[flow.chain or "bsc"]
        selected = set(flow.selected_asset_keys)
        all_selected = "ALL" in selected or not selected

        rows: list[list[Any]] = [
            [
                InlineKeyboardButton(
                    f"{'✅' if all_selected else '⬜'} 🌐 All Tracked Tokens on {chain.name}",
                    callback_data="wtok:all",
                )
            ]
        ]

        row: list[Any] = []
        for idx, asset in enumerate(flow.available_assets[:14]):
            checked = "✅" if (not all_selected and asset.key in selected) else "⬜"
            tag = "🪙" if asset.is_native else ("💵" if asset.is_stablecoin else "🏷️")
            row.append(
                InlineKeyboardButton(
                    f"{checked} {tag} {asset.symbol}",
                    callback_data=f"wtok:tog:{idx}",
                )
            )
            if len(row) == 2:
                rows.append(row)
                row = []
        if row:
            rows.append(row)

        rows.append(
            [
                InlineKeyboardButton("➡️ Continue to Threshold", callback_data="wtok:done"),
                InlineKeyboardButton("❌ Cancel", callback_data="menu:home"),
            ]
        )
        sel_summary = (
            "All Tracked Tokens (Native + Stablecoins + Custom)"
            if all_selected
            else ", ".join(a.symbol for a in flow.available_assets if a.key in selected)
        )
        text = (
            f"👛 <b>Add Target Wallet — Step 3/4 ({esc(chain.name)})</b>\n\n"
            f"📄 <b>Target:</b> <code>{esc(flow.wallet_address)}</code>\n"
            f"🪙 <b>Selected Tokens:</b> <b>{esc(sel_summary)}</b>\n\n"
            "Tap tokens to toggle specific targets, or keep <b>All Tracked Tokens</b> selected:"
        )
        return text, InlineKeyboardMarkup(rows)

    async def _build_health_view(self) -> tuple[str, Any]:
        kb = InlineKeyboardMarkup(
            [
                [
                    InlineKeyboardButton("🔄 Refresh Diagnostics", callback_data="menu:health"),
                    InlineKeyboardButton("⬅️ Main Menu", callback_data="menu:home"),
                ]
            ]
        )
        if self._health_monitor is not None:
            snap = await self._health_monitor.run_check_once(evaluate_alerts=False)
            return format_system_health_html(snap), kb

        tel = self._watchdog.get_telemetry()
        db_ok = await self._db.ping()
        active_users, total_users = await self._db.count_bot_users()
        cursors = await self._db.list_chain_cursors()
        pool_info = (
            self._db.get_pool_status()
            if hasattr(self._db, "get_pool_status")
            else {"connected": db_ok, "size": 0, "max_size": 0}
        )
        rpc_health = self._monitor.get_rpc_health()
        ws_health = self._monitor.get_ws_health() if hasattr(self._monitor, "get_ws_health") else {}

        status_badge = (
            "🟢 HEALTHY" if (tel["overall_status"] == "healthy" and db_ok) else "🟡 DEGRADED"
        )
        uptime_min = round(tel["uptime_seconds"] / 60.0, 1)
        pool_str = f"{pool_info.get('size', 0)}/{pool_info.get('max_size', 0)} conns"

        lines = [
            "🩺 <b>Admin Health & Diagnostics Snapshot</b>",
            "",
            f"📡 <b>Overall:</b> {status_badge}  ·  ⏱️ <b>Uptime:</b> {uptime_min} min",
            f"🗄️ <b>Postgres DB:</b> {'🟢 Connected' if db_ok else '🔴 Unreachable'} ({pool_str})",
            f"👥 <b>DM Subscribers:</b> {active_users} active / {total_users} total",
            f"📬 <b>Alert Queue Pending:</b> {self._alert_queue.qsize()}",
            "",
            "<b>⛓️ Chains, Endpoints & Block Cursors:</b>",
        ]
        for ck, chain in self._settings.chains.items():
            rpc_eps = rpc_health.get(ck, [])
            rpc_ok = sum(1 for e in rpc_eps if e.get("healthy"))
            rpc_cool = len(rpc_eps) - rpc_ok
            latencies = [e["ema_latency_ms"] for e in rpc_eps if e.get("healthy") and e.get("ema_latency_ms", 0) > 0]
            fast_ms = f"{min(latencies):.0f}ms" if latencies else "—"

            ws_eps = ws_health.get(ck, [])
            ws_ok = sum(1 for e in ws_eps if e.get("healthy"))
            ws_cool = len(ws_eps) - ws_ok

            tok_blk = cursors.get((ck, "tokens"), 0)
            wal_blk = cursors.get((ck, "wallets"), 0)
            latest_cursor = max(tok_blk, wal_blk)
            blk_str = f"#{latest_cursor:,}" if latest_cursor > 0 else "idle"

            lines.append(
                f"• <b>{esc(chain.name)}</b>: RPC {rpc_ok}/{len(rpc_eps)} ok"
                f"{f' ({rpc_cool} cool)' if rpc_cool else ''} [{fast_ms}] · "
                f"WS {ws_ok}/{len(ws_eps)} ok{f' ({ws_cool} cool)' if ws_cool else ''} · "
                f"Blk <code>{blk_str}</code>"
            )

        lines.append("")
        lines.append("<b>🤖 Supervised Workers:</b>")
        for name, info in sorted(tel["workers"].items()):
            icon = "🟢" if info["healthy"] else "🔴"
            err = f" · <i>{esc(info['last_error'][:45])}</i>" if info["last_error"] else ""
            lines.append(
                f"{icon} <code>{esc(name)}</code>: {esc(info['status'])} "
                f"(hb {info['heartbeat_age_seconds']}s, restarts={info['restart_count']}){err}"
            )

        kb = InlineKeyboardMarkup(
            [
                [
                    InlineKeyboardButton("🔄 Refresh Diagnostics", callback_data="menu:health"),
                    InlineKeyboardButton("⬅️ Main Menu", callback_data="menu:home"),
                ]
            ]
        )
        return "\n".join(lines), kb

    # -------------------------------------------------------------------------
    # Callback Query Router
    # -------------------------------------------------------------------------
    async def _on_callback(self, update: Any, _context: ContextTypes.DEFAULT_TYPE) -> None:
        query = update.callback_query
        if query is None:
            return
        data = str(query.data or "")
        parts = data.split(":")

        # 1. Public user subscription controls (allowed for any user)
        if parts[0] == "usr":
            await query.answer()
            chat = update.effective_chat
            user = update.effective_user
            if chat is None or user is None:
                return
            existing = await self._db.get_bot_user(chat.id)
            if data == "usr:toggle":
                new_active = not (existing.is_active if existing else False)
                await self._db.upsert_bot_user(
                    chat_id=chat.id,
                    username=getattr(user, "username", None),
                    first_name=getattr(user, "first_name", None),
                    is_active=new_active,
                )
            else:
                new_active = existing.is_active if existing else True
            text = await self._render_public_user_text(
                getattr(user, "first_name", None), is_active=new_active
            )
            await self._safe_edit(query, text, self._public_user_keyboard(is_active=new_active))
            return

        # 1b. Isolated nFXCF Participant Counter navigation callbacks (Admin-only, read-only DB views)
        if parts[0] == "nfxcf" and len(parts) == 2:
            if await self._deny_if_not_admin(update):
                return
            await query.answer()
            view = parts[1] if parts[1] in ("count", "today", "reward", "help") else "count"
            text, kb = await self._render_nfxcf_view(view)
            await self._safe_edit(query, text, kb)
            return

        # 2. Owner-only admin management callbacks (strictly Owner only!)
        if parts[0] == "adm":
            if await self._deny_if_not_owner(update):
                return
            await query.answer()
            uid = int(update.effective_user.id)

            if data == "adm:list":
                self._flows.pop(uid, None)
                text, kb = await self._build_admin_management_view()
                await self._safe_edit(query, text, kb)
                return

            if data == "adm:add":
                self._flows[uid] = _AdminFlowState(mode="add_admin")
                kb = InlineKeyboardMarkup(
                    [[InlineKeyboardButton("❌ Cancel", callback_data="adm:list")]]
                )
                await self._safe_edit(
                    query,
                    "➕ <b>Add New Admin (Owner Only)</b>\n\n"
                    "Send the Telegram User ID (and optional label) in chat:\n"
                    "• <code>123456789</code>\n"
                    "• <code>123456789 Alice</code>",
                    kb,
                )
                return

            if len(parts) == 3 and parts[1] == "delask":
                target_uid = int(parts[2])
                kb = InlineKeyboardMarkup(
                    [
                        [
                            InlineKeyboardButton(
                                "✅ Yes, Revoke Admin", callback_data=f"adm:delconfirm:{target_uid}"
                            ),
                            InlineKeyboardButton("❌ Cancel", callback_data="adm:list"),
                        ]
                    ]
                )
                await self._safe_edit(
                    query,
                    f"🗑️ Revoke Admin privileges for user <code>{target_uid}</code>?",
                    kb,
                )
                return

            if len(parts) == 3 and parts[1] == "delconfirm":
                target_uid = int(parts[2])
                if not self.is_owner(target_uid):
                    await self._db.remove_bot_admin(target_uid)
                    self._flows.pop(target_uid, None)
                    await self.refresh_admin_cache()
                text, kb = await self._build_admin_management_view()
                await self._safe_edit(query, text, kb)
                return

        # 3. All remaining callbacks require Owner or Delegated Admin
        if await self._deny_if_not_admin(update):
            return

        await query.answer()
        uid = int(update.effective_user.id)
        owner = self.is_owner(uid)

        if data == "menu:home":
            self._flows.pop(uid, None)
            text = await self._render_main_menu_text(is_owner=owner)
            await self._safe_edit(query, text, self._main_menu_keyboard(is_owner=owner))
            return

        if data == "menu:sec_tokens":
            self._flows.pop(uid, None)
            text, kb = await self._build_tokens_hub_view()
            await self._safe_edit(query, text, kb)
            return

        if data == "menu:sec_wallets":
            self._flows.pop(uid, None)
            text, kb = await self._build_wallets_hub_view()
            await self._safe_edit(query, text, kb)
            return

        if data == "menu:sec_public":
            self._flows.pop(uid, None)
            text, kb = await self._build_public_settings_view()
            await self._safe_edit(query, text, kb)
            return

        if data == "menu:sec_alerts":
            self._flows.pop(uid, None)
            text, kb = await self._build_alert_thresholds_view()
            await self._safe_edit(query, text, kb)
            return

        if data == "menu:add":
            self._flows.pop(uid, None)
            await self._safe_edit(
                query,
                "➕ <b>Add Token to Watchlist</b>\n\nStep 1/3: Select the blockchain network:",
                self._chain_selector_keyboard(
                    "addchain", back_callback="menu:sec_tokens", back_label="⬅️ Tokens Hub"
                ),
            )
            return

        if parts[0] == "addchain" and len(parts) == 2:
            chain_key = parts[1]
            chain = self._settings.chains.get(chain_key)
            if not chain:
                return
            self._flows[uid] = _AdminFlowState(mode="add_addr", chain=chain_key)
            kb = InlineKeyboardMarkup(
                [[InlineKeyboardButton("❌ Cancel", callback_data="menu:home")]]
            )
            await self._safe_edit(
                query,
                f"➕ <b>Add Token ({esc(chain.name)})</b>\n\n"
                "Step 2/3: Send the <b>token contract address</b> (<code>0x...</code>) in chat now:",
                kb,
            )
            return

        if parts[0] == "addthresh" and len(parts) == 2:
            flow = self._flows.get(uid)
            if not flow or flow.mode != "add_threshold":
                await self._safe_edit(
                    query,
                    "Session expired. Please start again.",
                    self._main_menu_keyboard(is_owner=owner),
                )
                return
            val = float(parts[1])
            await self._finalize_add_token(uid, query.message, val, edit_msg=query)
            return

        if data == "menu:quick_check":
            self._flows.pop(uid, None)
            await self._safe_edit(
                query,
                "🔎 <b>Quick Single-Token Live Liquidity Check</b>\n\nSelect the chain:",
                self._chain_selector_keyboard(
                    "quickchain", back_callback="menu:sec_tokens", back_label="⬅️ Tokens Hub"
                ),
            )
            return

        if parts[0] == "quickchain" and len(parts) == 2:
            chain_key = parts[1]
            chain = self._settings.chains.get(chain_key)
            if not chain:
                return
            self._flows[uid] = _AdminFlowState(mode="quick_addr", chain=chain_key)
            kb = InlineKeyboardMarkup(
                [[InlineKeyboardButton("❌ Cancel", callback_data="menu:home")]]
            )
            await self._safe_edit(
                query,
                f"🔎 <b>Quick Live Check ({esc(chain.name)})</b>\n\n"
                "Paste any token contract address (<code>0x...</code>) to inspect its live liquidity:",
                kb,
            )
            return

        if data == "quickadd:last":
            last_check = self._last_quick_checks.get(uid)
            if not last_check:
                await self._safe_edit(
                    query,
                    "Session expired. Please run Quick Live Check or Add Token again.",
                    self._main_menu_keyboard(is_owner=owner),
                )
                return
            chain_key, addr = last_check
            await self._start_add_threshold_step(
                uid, query.message, chain_key, addr, edit_query=query
            )
            return

        if parts[0] == "menu" and len(parts) >= 2 and parts[1] == "watchlist":
            self._flows.pop(uid, None)
            page = int(parts[2]) if len(parts) >= 3 else 0
            text, kb = await self._build_watchlist_view(page)
            await self._safe_edit(query, text, kb)
            return

        if data == "menu:live_all":
            self._flows.pop(uid, None)
            await self._safe_edit(
                query, "⏳ Fetching real-time on-chain liquidity for all watchlist tokens…"
            )
            text, kb = await self._build_live_all_view()
            await self._safe_edit(query, text, kb)
            return

        if data == "menu:settings":
            self._flows.pop(uid, None)
            text, kb = await self._build_settings_view()
            await self._safe_edit(query, text, kb)
            return

        if data == "menu:health":
            self._flows.pop(uid, None)
            text, kb = await self._build_health_view()
            await self._safe_edit(query, text, kb)
            return

        # Target Wallet creation & management callbacks
        if data == "menu:add_wallet":
            self._flows.pop(uid, None)
            await self._safe_edit(
                query,
                "👛 <b>Add Target Wallet / Contract</b>\n\nStep 1/4: Select the blockchain network:",
                self._chain_selector_keyboard(
                    "waddchain", back_callback="menu:sec_wallets", back_label="⬅️ Wallets Hub"
                ),
            )
            return

        if parts[0] == "waddchain" and len(parts) == 2:
            chain_key = parts[1]
            chain = self._settings.chains.get(chain_key)
            if not chain:
                return
            self._flows[uid] = _AdminFlowState(mode="wadd_addr", chain=chain_key)
            kb = InlineKeyboardMarkup(
                [[InlineKeyboardButton("❌ Cancel", callback_data="menu:home")]]
            )
            await self._safe_edit(
                query,
                f"👛 <b>Add Target Wallet ({esc(chain.name)})</b>\n\n"
                "Step 2/4: Send the <b>wallet or contract address</b> (and optional label) in chat:\n"
                "• <code>0x1234...abcd</code>\n"
                "• <code>0x1234...abcd Treasury Wallet</code>",
                kb,
            )
            return

        if parts[0] == "wtok":
            flow = self._flows.get(uid)
            if not flow or flow.mode != "wadd_tokens":
                await self._safe_edit(
                    query, "Session expired. Please start again.", self._main_menu_keyboard(is_owner=owner)
                )
                return
            if data == "wtok:all":
                flow.selected_asset_keys = ["ALL"]
                text, kb = self._build_wallet_token_picker(flow)
                await self._safe_edit(query, text, kb)
                return
            if len(parts) == 3 and parts[1] == "tog":
                idx = int(parts[2])
                if 0 <= idx < len(flow.available_assets):
                    key = flow.available_assets[idx].key
                    cur = [k for k in flow.selected_asset_keys if k != "ALL"]
                    if key in cur:
                        cur.remove(key)
                    else:
                        cur.append(key)
                    flow.selected_asset_keys = cur or ["ALL"]
                text, kb = self._build_wallet_token_picker(flow)
                await self._safe_edit(query, text, kb)
                return
            if data == "wtok:done":
                flow.mode = "wadd_thresh"
                kb = InlineKeyboardMarkup(
                    [
                        [
                            InlineKeyboardButton("$100", callback_data="waddthresh:100"),
                            InlineKeyboardButton("$500", callback_data="waddthresh:500"),
                        ],
                        [
                            InlineKeyboardButton("$1,000", callback_data="waddthresh:1000"),
                            InlineKeyboardButton("$2,000", callback_data="waddthresh:2000"),
                        ],
                        [InlineKeyboardButton("❌ Cancel", callback_data="menu:home")],
                    ]
                )
                await self._safe_edit(
                    query,
                    "👛 <b>Add Target Wallet — Step 4/4</b>\n\n"
                    "Select the <b>minimum USD inflow threshold</b> below, or type a custom USD amount in chat:",
                    kb,
                )
                return

        if parts[0] == "waddthresh" and len(parts) == 2:
            flow = self._flows.get(uid)
            if not flow or flow.mode != "wadd_thresh":
                await self._safe_edit(
                    query, "Session expired. Please start again.", self._main_menu_keyboard(is_owner=owner)
                )
                return
            await self._finalize_add_wallet(uid, query.message, float(parts[1]), edit_msg=query)
            return

        if parts[0] == "menu" and len(parts) >= 2 and parts[1] == "wallets":
            self._flows.pop(uid, None)
            page = int(parts[2]) if len(parts) >= 3 else 0
            text, kb = await self._build_wallet_list_view(page)
            await self._safe_edit(query, text, kb)
            return

        if parts[0] == "wal" and len(parts) >= 3:
            w_action = parts[1]
            wallet_id = int(parts[2])
            page = int(parts[3]) if len(parts) >= 4 else 0

            if w_action == "view":
                self._flows.pop(uid, None)
                text, kb = await self._build_wallet_detail_view(wallet_id, page)
                await self._safe_edit(query, text, kb)
                return

            if w_action == "toggle":
                w = await self._db.get_watched_wallet_by_id(wallet_id)
                if w:
                    await self._db.update_watched_wallet(wallet_id, is_active=not w.is_active)
                    self._monitor.notify_watchlist_changed(w.chain)
                text, kb = await self._build_wallet_detail_view(wallet_id, page)
                await self._safe_edit(query, text, kb)
                return

            if w_action == "thresh":
                w = await self._db.get_watched_wallet_by_id(wallet_id)
                if not w:
                    return
                self._flows[uid] = _AdminFlowState(mode="wedit_thresh", wallet_id=wallet_id)
                kb = InlineKeyboardMarkup(
                    [
                        [
                            InlineKeyboardButton("$100", callback_data=f"wal:setthresh:{wallet_id}:100:{page}"),
                            InlineKeyboardButton("$500", callback_data=f"wal:setthresh:{wallet_id}:500:{page}"),
                        ],
                        [
                            InlineKeyboardButton("$1,000", callback_data=f"wal:setthresh:{wallet_id}:1000:{page}"),
                            InlineKeyboardButton("$2,000", callback_data=f"wal:setthresh:{wallet_id}:2000:{page}"),
                        ],
                        [InlineKeyboardButton("⬅️ Back", callback_data=f"wal:view:{wallet_id}:{page}")],
                    ]
                )
                await self._safe_edit(
                    query,
                    f"💵 <b>Edit Inflow USD Threshold</b>\n\n"
                    f"Current: <b>{fmt_usd(w.min_usd_threshold)}</b>\n"
                    "Choose a preset or type a custom USD amount in chat:",
                    kb,
                )
                return

            if w_action == "setthresh" and len(parts) >= 5:
                self._flows.pop(uid, None)
                await self._db.update_watched_wallet(wallet_id, min_usd_threshold=float(parts[3]))
                text, kb = await self._build_wallet_detail_view(wallet_id, int(parts[4]))
                await self._safe_edit(query, text, kb)
                return

            if w_action == "prio":
                w = await self._db.get_watched_wallet_by_id(wallet_id)
                if not w:
                    return
                self._flows[uid] = _AdminFlowState(mode="wedit_prio", wallet_id=wallet_id)
                tog_label = "🔕 Disable for Wallet" if w.priority_outgoing_enabled else "🚨 Enable for Wallet"
                kb = InlineKeyboardMarkup(
                    [
                        [InlineKeyboardButton(tog_label, callback_data=f"wal:priotog:{wallet_id}:{page}")],
                        [
                            InlineKeyboardButton("$100", callback_data=f"wal:setprio:{wallet_id}:100:{page}"),
                            InlineKeyboardButton("$500", callback_data=f"wal:setprio:{wallet_id}:500:{page}"),
                        ],
                        [
                            InlineKeyboardButton("$1,000", callback_data=f"wal:setprio:{wallet_id}:1000:{page}"),
                            InlineKeyboardButton("$2,000", callback_data=f"wal:setprio:{wallet_id}:2000:{page}"),
                        ],
                        [InlineKeyboardButton("🔄 Use Global Default", callback_data=f"wal:setprio:{wallet_id}:global:{page}")],
                        [InlineKeyboardButton("⬅️ Back", callback_data=f"wal:view:{wallet_id}:{page}")],
                    ]
                )
                cur_str = (
                    fmt_usd(w.priority_outgoing_threshold)
                    if w.priority_outgoing_threshold is not None
                    else "Global Default"
                )
                await self._safe_edit(
                    query,
                    f"🚨 <b>Priority Outgoing Settings (Wallet)</b>\n\n"
                    f"Status: {'🟢 ON' if w.priority_outgoing_enabled else '🔴 OFF'}\n"
                    f"Threshold: <b>{esc(cur_str)}</b>\n\n"
                    "Choose a preset or type a custom USD amount in chat:",
                    kb,
                )
                return

            if w_action == "priotog":
                w = await self._db.get_watched_wallet_by_id(wallet_id)
                if w:
                    await self._db.update_watched_wallet(
                        wallet_id, priority_outgoing_enabled=not w.priority_outgoing_enabled
                    )
                self._flows.pop(uid, None)
                text, kb = await self._build_wallet_detail_view(wallet_id, page)
                await self._safe_edit(query, text, kb)
                return

            if w_action == "setprio" and len(parts) >= 5:
                self._flows.pop(uid, None)
                val_raw = parts[3]
                new_prio = None if val_raw == "global" else float(val_raw)
                await self._db.update_watched_wallet(wallet_id, priority_outgoing_threshold=new_prio)
                text, kb = await self._build_wallet_detail_view(wallet_id, int(parts[4]))
                await self._safe_edit(query, text, kb)
                return

            if w_action == "tx":
                # Gracefully handle stale legacy 24h/48h/72h buttons from pre-upgrade messages
                legacy_page = int(parts[4]) if len(parts) >= 5 and parts[4].isdigit() else 0
                text, kb = await self._build_wallet_detail_view(wallet_id, legacy_page)
                await self._safe_edit(query, text, kb)
                return

            if w_action == "delask":
                w = await self._db.get_watched_wallet_by_id(wallet_id)
                if not w:
                    return
                kb = InlineKeyboardMarkup(
                    [
                        [
                            InlineKeyboardButton(
                                "✅ Yes, Remove", callback_data=f"wal:delconfirm:{wallet_id}:{page}"
                            ),
                            InlineKeyboardButton("❌ Cancel", callback_data=f"wal:view:{wallet_id}:{page}"),
                        ]
                    ]
                )
                await self._safe_edit(
                    query,
                    f"🗑️ Remove target wallet <code>{esc(short_addr(w.wallet_address))}</code> ({esc(w.chain.upper())})?",
                    kb,
                )
                return

            if w_action == "delconfirm":
                w = await self._db.get_watched_wallet_by_id(wallet_id)
                if w:
                    await self._db.delete_watched_wallet(wallet_id)
                    self._monitor.notify_watchlist_changed(w.chain)
                text, kb = await self._build_wallet_list_view(page)
                await self._safe_edit(query, text, kb)
                return

        # Token management actions
        if parts[0] == "tok" and len(parts) >= 3:
            action = parts[1]
            token_id = int(parts[2])
            page = int(parts[3]) if len(parts) >= 4 else 0

            if action == "view":
                text, kb = await self._build_token_detail_view(token_id, page)
                await self._safe_edit(query, text, kb)
                return

            if action == "toggle":
                tok = await self._db.get_watched_token_by_id(token_id)
                if tok:
                    await self._db.update_watched_token(token_id, is_active=not tok.is_active)
                    self._monitor.notify_watchlist_changed(tok.chain)
                text, kb = await self._build_token_detail_view(token_id, page)
                await self._safe_edit(query, text, kb)
                return

            if action == "thresh":
                tok = await self._db.get_watched_token_by_id(token_id)
                if not tok:
                    return
                self._flows[uid] = _AdminFlowState(mode="edit_threshold", token_id=token_id)
                kb = InlineKeyboardMarkup(
                    [
                        [
                            InlineKeyboardButton("$100", callback_data=f"tok:setthresh:{token_id}:100:{page}"),
                            InlineKeyboardButton("$500", callback_data=f"tok:setthresh:{token_id}:500:{page}"),
                            InlineKeyboardButton("$1,000", callback_data=f"tok:setthresh:{token_id}:1000:{page}"),
                        ],
                        [
                            InlineKeyboardButton("$5,000", callback_data=f"tok:setthresh:{token_id}:5000:{page}"),
                            InlineKeyboardButton("$10,000", callback_data=f"tok:setthresh:{token_id}:10000:{page}"),
                        ],
                        [InlineKeyboardButton("⬅️ Back", callback_data=f"tok:view:{token_id}:{page}")],
                    ]
                )
                await self._safe_edit(
                    query,
                    f"💵 <b>Update Min Liquidity Threshold for {esc(tok.symbol)}</b>\n\n"
                    f"Current: <b>{fmt_usd(tok.min_usd_threshold)}</b>\n"
                    "Choose a preset or type a custom USD amount in chat:",
                    kb,
                )
                return

            if action == "setthresh" and len(parts) >= 5:
                new_val = float(parts[3])
                page = int(parts[4])
                self._flows.pop(uid, None)
                await self._db.update_watched_token(token_id, min_usd_threshold=new_val)
                text, kb = await self._build_token_detail_view(token_id, page)
                await self._safe_edit(query, text, kb)
                return

            if action == "live":
                tok = await self._db.get_watched_token_by_id(token_id)
                if not tok:
                    return
                chain = self._settings.chains.get(tok.chain.lower())
                if chain is None:
                    kb = InlineKeyboardMarkup(
                        [[InlineKeyboardButton("⬅️ Back", callback_data=f"tok:view:{token_id}:{page}")]]
                    )
                    await self._safe_edit(
                        query,
                        f"⚠️ Chain <b>{esc(tok.chain.upper())}</b> is currently disabled in <code>ENABLED_CHAINS</code>.",
                        kb,
                    )
                    return
                await self._safe_edit(query, f"⏳ Fetching live reserves for <b>{esc(tok.symbol)}</b>…")
                snap = await self._monitor.fetch_live_liquidity_for_token(
                    tok.chain,
                    tok.token_address,
                    pair_address=tok.pair_address,
                    dex_name=tok.dex_name,
                    known_symbol=tok.symbol,
                    known_name=tok.name,
                    known_decimals=tok.decimals,
                )
                text = format_single_liquidity_html(snap, chain.explorer_url, chain.dexscreener_chain)
                kb = InlineKeyboardMarkup(
                    [
                        [
                            InlineKeyboardButton("🔄 Refresh", callback_data=f"tok:live:{token_id}:{page}"),
                            InlineKeyboardButton("⬅️ Back", callback_data=f"tok:view:{token_id}:{page}"),
                        ]
                    ]
                )
                await self._safe_edit(query, text, kb)
                return

            if action == "rescan":
                tok = await self._db.get_watched_token_by_id(token_id)
                if not tok:
                    return
                if tok.chain.lower() not in self._settings.chains:
                    kb = InlineKeyboardMarkup(
                        [[InlineKeyboardButton("⬅️ Back", callback_data=f"tok:view:{token_id}:{page}")]]
                    )
                    await self._safe_edit(
                        query,
                        f"⚠️ Chain <b>{esc(tok.chain.upper())}</b> is currently disabled in <code>ENABLED_CHAINS</code>.",
                        kb,
                    )
                    return
                await self._safe_edit(query, f"🔄 Scanning DEX factories on {esc(tok.chain.upper())}…")
                pairs = await self._monitor.discover_pairs_for_token(
                    tok.chain, tok.token_address, force_refresh=True
                )
                if pairs:
                    best = pairs[0]
                    await self._db.update_watched_token(
                        token_id, pair_address=best.pair_address, dex_name=best.dex_name
                    )
                    self._monitor.notify_watchlist_changed(tok.chain)
                text, kb = await self._build_token_detail_view(token_id, page)
                await self._safe_edit(query, text, kb)
                return

            if action == "delask":
                tok = await self._db.get_watched_token_by_id(token_id)
                if not tok:
                    return
                kb = InlineKeyboardMarkup(
                    [
                        [
                            InlineKeyboardButton(
                                "✅ Yes, Remove", callback_data=f"tok:delconfirm:{token_id}:{page}"
                            ),
                            InlineKeyboardButton("❌ Cancel", callback_data=f"tok:view:{token_id}:{page}"),
                        ]
                    ]
                )
                await self._safe_edit(
                    query,
                    f"🗑️ Remove <b>{esc(tok.symbol)}</b> ({esc(tok.chain.upper())}) from watchlist?",
                    kb,
                )
                return

            if action == "delconfirm":
                tok = await self._db.get_watched_token_by_id(token_id)
                if tok:
                    await self._db.delete_watched_token(token_id)
                    self._monitor.notify_watchlist_changed(tok.chain)
                text, kb = await self._build_watchlist_view(page)
                await self._safe_edit(query, text, kb)
                return

        # Settings callbacks
        if parts[0] == "set" and len(parts) == 2:
            setting_action = parts[1]
            if setting_action == "alert_chat":
                self._flows[uid] = _AdminFlowState(mode="set_alert_chat")
                kb = InlineKeyboardMarkup(
                    [
                        [
                            InlineKeyboardButton(
                                "📩 Use My DM", callback_data="set:alert_chat_self"
                            )
                        ],
                        [InlineKeyboardButton("❌ Cancel", callback_data="menu:settings")],
                    ]
                )
                await self._safe_edit(
                    query,
                    "📢 <b>Update Primary Alert Chat ID</b>\n\n"
                    "Send the numeric Telegram Chat ID (e.g. <code>-1001234567890</code> for a channel/group) "
                    "or tap <b>Use My DM</b>:",
                    kb,
                )
                return

            if setting_action == "alert_chat_self":
                self._flows.pop(uid, None)
                await self._db.update_bot_config(alert_chat_id=uid)
                self._cached_primary_chat_id = uid
                text, kb = await self._build_settings_view()
                await self._safe_edit(query, text, kb)
                return

            if setting_action == "default_min":
                self._flows[uid] = _AdminFlowState(mode="set_default_min")
                kb = InlineKeyboardMarkup(
                    [[InlineKeyboardButton("❌ Cancel", callback_data="menu:settings")]]
                )
                await self._safe_edit(
                    query,
                    "💵 <b>Update Global Default Min USD</b>\n\n"
                    "Enter the new default minimum USD liquidity threshold (e.g. <code>1000</code>):",
                    kb,
                )
                return

            if setting_action == "pub_toggle":
                self._flows.pop(uid, None)
                try:
                    cfg = await self._db.get_bot_config()
                    cur = (
                        bool(cfg.public_notifications_enabled)
                        if cfg is not None
                        else self._cached_public_notifications_enabled
                    )
                    new_state = not cur
                    await self._db.update_bot_config(public_notifications_enabled=new_state)
                    self._cached_public_notifications_enabled = new_state
                    status_note = ""
                except Exception as exc:
                    logger.warning(
                        "Failed to toggle public_notifications_enabled",
                        extra={"ctx": {"error": str(exc)[:120]}},
                    )
                    status_note = f"\n\n❌ Failed to save setting: {esc(exc)}"
                text, kb = await self._build_settings_view()
                await self._safe_edit(query, f"{text}{status_note}", kb)
                return

            if setting_action == "prio_toggle":
                self._flows.pop(uid, None)
                cfg = await self._db.get_bot_config()
                cur = cfg.priority_outgoing_enabled if cfg else self._settings.priority_outgoing_enabled
                await self._db.update_bot_config(priority_outgoing_enabled=not cur)
                text, kb = await self._build_settings_view()
                await self._safe_edit(query, text, kb)
                return

            if setting_action == "prio_min":
                self._flows[uid] = _AdminFlowState(mode="set_prio_min")
                kb = InlineKeyboardMarkup(
                    [
                        [
                            InlineKeyboardButton("$100", callback_data="set:priomin_val:100"),
                            InlineKeyboardButton("$500", callback_data="set:priomin_val:500"),
                        ],
                        [
                            InlineKeyboardButton("$1,000", callback_data="set:priomin_val:1000"),
                            InlineKeyboardButton("$2,000", callback_data="set:priomin_val:2000"),
                        ],
                        [InlineKeyboardButton("❌ Cancel", callback_data="menu:settings")],
                    ]
                )
                await self._safe_edit(
                    query,
                    "⚡ <b>Update Priority Outgoing Min USD</b>\n\n"
                    "Select a preset or type a custom USD amount in chat:",
                    kb,
                )
                return

            if setting_action == "test_alert":
                cfg = await self._db.get_bot_config()
                target_chat = cfg.alert_chat_id if cfg else self._settings.alert_chat_id
                if self._app is None:
                    status_note = "⚠️ Bot transport is currently reconnecting; please retry."
                else:
                    try:
                        await self._app.bot.send_message(
                            chat_id=target_chat,
                            text=(
                                "🧪 <b>Liquidity Radar Test Alert</b>\n\n"
                                "✅ Your alert channel is properly connected and receiving messages."
                            ),
                            parse_mode=ParseMode.HTML if ParseMode is not None else "HTML",
                        )
                        status_note = f"✅ Test alert delivered to <code>{target_chat}</code>."
                    except Exception as exc:
                        status_note = f"❌ Failed to send to <code>{target_chat}</code>: {esc(exc)}"
                text, kb = await self._build_settings_view()
                await self._safe_edit(query, f"{text}\n\n{status_note}", kb)
                return

        if parts[0] == "set" and len(parts) == 3 and parts[1] == "priomin_val":
            self._flows.pop(uid, None)
            await self._db.update_bot_config(priority_outgoing_min_usd=float(parts[2]))
            text, kb = await self._build_settings_view()
            await self._safe_edit(query, text, kb)
            return

    # -------------------------------------------------------------------------
    # Dynamic Bottom Reply Keyboard Router & Free-Text Input Handler
    # -------------------------------------------------------------------------
    async def _send_reply_screen(
        self,
        message: Any,
        text: str,
        reply_kb: Any,
    ) -> None:
        parse_mode = ParseMode.HTML if ParseMode is not None else "HTML"
        await message.reply_text(
            text=text,
            parse_mode=parse_mode,
            reply_markup=reply_kb,
            disable_web_page_preview=True,
        )

    async def _handle_reply_keyboard_button(self, update: Any, text: str) -> bool:
        """Route all bottom ReplyKeyboardMarkup menus, sub-menus, and actions dynamically."""
        msg = update.effective_message
        if msg is None:
            return False
        user = update.effective_user
        uid = int(user.id) if user is not None else None

        # 1. Public user subscription buttons (available to any user)
        if text in (BTN_PUBLIC_PAUSE, "🔕 Pause Liquidity Alerts"):
            chat = update.effective_chat
            if chat is not None and getattr(chat, "type", "private") == "private":
                await self._register_dm_subscriber(update, is_active=False)
            first_name = getattr(user, "first_name", None) if user else None
            msg_text = await self._render_public_user_text(first_name, is_active=False)
            await self._send_reply_screen(msg, msg_text, self._public_reply_keyboard(is_active=False))
            return True

        if text in (BTN_PUBLIC_RESUME, "🔔 Resume Liquidity Alerts"):
            chat = update.effective_chat
            if chat is not None and getattr(chat, "type", "private") == "private":
                await self._register_dm_subscriber(update, is_active=True)
            first_name = getattr(user, "first_name", None) if user else None
            msg_text = await self._render_public_user_text(first_name, is_active=True)
            await self._send_reply_screen(msg, msg_text, self._public_reply_keyboard(is_active=True))
            return True

        if text in (BTN_PUBLIC_STATUS, "🔄 Refresh Status"):
            chat = update.effective_chat
            is_active = True
            if chat is not None:
                try:
                    existing = await self._db.get_bot_user(chat.id)
                    if existing is not None:
                        is_active = bool(existing.is_active)
                except Exception:
                    pass
            first_name = getattr(user, "first_name", None) if user else None
            msg_text = await self._render_public_user_text(first_name, is_active=is_active)
            await self._send_reply_screen(msg, msg_text, self._public_reply_keyboard(is_active=is_active))
            return True

        # 2. Owner-only bottom buttons (Manage Admins sub-menu)
        if text in (BTN_MANAGE_ADMINS, BTN_REFRESH_ADMINS, BTN_ADD_ADMIN) or text.startswith("🗑️ Revoke "):
            if await self._deny_if_not_owner(update):
                return True
            assert uid is not None
            self._flows.pop(uid, None)
            self._pending_remove.pop(uid, None)

            if text == BTN_ADD_ADMIN:
                self._flows[uid] = _AdminFlowState(mode="add_admin")
                await self._send_reply_screen(
                    msg,
                    "➕ <b>Add New Admin (Owner Only)</b>\n\n"
                    "Send the Telegram User ID (and optional label) in chat:\n"
                    "• <code>123456789</code>\n"
                    "• <code>123456789 Alice</code>",
                    self._prompt_reply_keyboard(),
                )
                return True

            if text.startswith("🗑️ Revoke "):
                raw_target = text[len("🗑️ Revoke ") :].strip()
                if raw_target.isdigit():
                    target_uid = int(raw_target)
                    if not self.is_owner(target_uid):
                        await self._db.remove_bot_admin(target_uid)
                        self._flows.pop(target_uid, None)
                        await self.refresh_admin_cache()
                admins = await self._db.list_bot_admins()
                view_text, _ = await self._build_admin_management_view()
                await self._send_reply_screen(msg, view_text, self._admins_reply_keyboard(admins))
                return True

            admins = await self._db.list_bot_admins()
            view_text, _ = await self._build_admin_management_view()
            await self._send_reply_screen(msg, view_text, self._admins_reply_keyboard(admins))
            return True

        # 3. Check if text matches any Admin-only bottom menu, sub-menu, or dynamic selection
        admin_exact_buttons = {
            BTN_MAIN_MENU,
            "⬅️ Main Menu",
            BTN_CANCEL,
            BTN_BACK,
            BTN_TOKENS_HUB,
            BTN_BACK_TOKENS,
            BTN_WALLETS_HUB,
            BTN_BACK_WALLETS,
            BTN_SETTINGS_HUB,
            BTN_BACK_SETTINGS,
            BTN_SYSTEM_HEALTH,
            BTN_REFRESH_HEALTH,
            BTN_NFXCF_COUNTER,
            BTN_NFXCF_COUNT,
            BTN_NFXCF_TODAY,
            BTN_NFXCF_REWARD,
            BTN_NFXCF_REFRESH,
            BTN_NFXCF_HELP,
            BTN_ADD_TOKEN,
            BTN_WATCHLIST,
            BTN_LIVE_LIQUIDITY,
            BTN_QUICK_CHECK,
            BTN_ADD_WALLET,
            BTN_WALLET_LIST,
            BTN_PRIORITY_SETTINGS,
            BTN_PUBLIC_ON,
            BTN_PUBLIC_OFF,
            BTN_TURN_OFF_PUBLIC,
            BTN_TURN_ON_PUBLIC,
            BTN_PRIORITY_ON,
            BTN_PRIORITY_OFF,
            BTN_TURN_OFF_PRIORITY,
            BTN_TURN_ON_PRIORITY,
            BTN_CHANNELS_PUBLIC,
            BTN_THRESHOLDS_PRIORITY,
            BTN_SEND_TEST_ALERT,
            BTN_ALERT_CHAT_ID,
            BTN_USE_MY_DM,
            BTN_DEFAULT_MIN_USD,
            BTN_PRIORITY_MIN_USD,
            BTN_ITEM_TOGGLE_PAUSE,
            BTN_ITEM_TOGGLE_RESUME,
            BTN_ITEM_EDIT_USD,
            BTN_ITEM_LIVE,
            BTN_ITEM_RESCAN,
            BTN_ITEM_PRIORITY_TOGGLE,
            BTN_ITEM_REMOVE,
            BTN_ITEM_CONFIRM_REMOVE,
        }
        is_chain_tap = text.startswith("⛓️ ")
        is_token_tap = text.startswith("🪙 #")
        is_wallet_tap = text.startswith("👛 #")

        if text not in admin_exact_buttons and not (is_chain_tap or is_token_tap or is_wallet_tap):
            return False

        if await self._deny_if_not_admin(update):
            return True
        assert uid is not None
        owner = self.is_owner(uid)

        # Handle active chain-picker selection from bottom Reply Keyboard
        if is_chain_tap:
            flow = self._flows.get(uid)
            if flow is None or flow.mode not in ("rk_add_chain", "rk_quick_chain", "rk_wadd_chain"):
                return False
            chosen_name = text[len("⛓️ ") :].strip().lower()
            matched_chain_key = next(
                (ck for ck, c in self._settings.chains.items() if c.name.lower() == chosen_name),
                None,
            )
            if matched_chain_key is None:
                return False
            chain = self._settings.chains[matched_chain_key]
            if flow.mode == "rk_add_chain":
                self._flows[uid] = _AdminFlowState(mode="add_addr", chain=matched_chain_key)
                await self._send_reply_screen(
                    msg,
                    f"➕ <b>Add Token ({esc(chain.name)})</b>\n\n"
                    "Step 2/3: Send the <b>token contract address</b> (<code>0x...</code>) in chat now:",
                    self._prompt_reply_keyboard(),
                )
                return True
            if flow.mode == "rk_quick_chain":
                self._flows[uid] = _AdminFlowState(mode="quick_addr", chain=matched_chain_key)
                await self._send_reply_screen(
                    msg,
                    f"🔎 <b>Quick Live Check ({esc(chain.name)})</b>\n\n"
                    "Paste any token contract address (<code>0x...</code>) to inspect its live liquidity:",
                    self._prompt_reply_keyboard(),
                )
                return True
            self._flows[uid] = _AdminFlowState(mode="wadd_addr", chain=matched_chain_key)
            await self._send_reply_screen(
                msg,
                f"👛 <b>Add Target Wallet ({esc(chain.name)})</b>\n\n"
                "Step 2/4: Send the <b>wallet or contract address</b> (and optional label) in chat:\n"
                "• <code>0x1234...abcd</code>\n"
                "• <code>0x1234...abcd Treasury Wallet</code>",
                self._prompt_reply_keyboard(),
            )
            return True

        # Handle "📩 Use My DM" during set_alert_chat flow
        if text == BTN_USE_MY_DM:
            self._flows.pop(uid, None)
            await self._db.update_bot_config(alert_chat_id=uid)
            self._cached_primary_chat_id = uid
            cfg = await self._load_effective_bot_config()
            view_text, _ = await self._build_public_settings_view()
            await self._send_reply_screen(
                msg,
                f"✅ Primary Alert Chat set to your DM (<code>{uid}</code>).\n\n{view_text}",
                self._public_settings_reply_keyboard(cfg),
            )
            return True

        # Home / Cancel / Back navigation
        if text in (BTN_MAIN_MENU, "⬅️ Main Menu", BTN_CANCEL, BTN_BACK):
            self._flows.pop(uid, None)
            self._pending_remove.pop(uid, None)
            view_text = await self._render_main_menu_text(is_owner=owner)
            await self._send_reply_screen(msg, view_text, self._admin_reply_keyboard(is_owner=owner))
            return True

        # Clear any active text flow before switching screens/actions
        self._flows.pop(uid, None)

        # Tokens Hub & Token Actions
        if text in (BTN_TOKENS_HUB, BTN_BACK_TOKENS):
            self._active_token_id.pop(uid, None)
            self._pending_remove.pop(uid, None)
            view_text, _ = await self._build_tokens_hub_view()
            await self._send_reply_screen(msg, view_text, self._tokens_hub_reply_keyboard())
            return True

        if text == BTN_ADD_TOKEN:
            self._flows[uid] = _AdminFlowState(mode="rk_add_chain")
            await self._send_reply_screen(
                msg,
                "➕ <b>Add Token to Watchlist</b>\n\nStep 1/3: Select the blockchain network below:",
                self._chain_reply_keyboard(back_label=BTN_BACK_TOKENS),
            )
            return True

        if text == BTN_QUICK_CHECK:
            self._flows[uid] = _AdminFlowState(mode="rk_quick_chain")
            await self._send_reply_screen(
                msg,
                "🔎 <b>Quick Single-Token Live Liquidity Check</b>\n\nSelect the chain below:",
                self._chain_reply_keyboard(back_label=BTN_BACK_TOKENS),
            )
            return True

        if text == BTN_WATCHLIST:
            self._active_token_id.pop(uid, None)
            self._pending_remove.pop(uid, None)
            tokens = await self._db.list_watched_tokens()
            view_text, _ = await self._build_watchlist_view(0)
            await self._send_reply_screen(msg, view_text, self._watchlist_reply_keyboard(tokens))
            return True

        if text == BTN_LIVE_LIQUIDITY:
            await msg.reply_text("⏳ Fetching real-time on-chain liquidity for all watchlist tokens…")
            view_text, _ = await self._build_live_all_view()
            await self._send_reply_screen(msg, view_text, self._tokens_hub_reply_keyboard())
            return True

        if is_token_tap:
            m = re.match(r"^🪙 #(\d+)\b", text)
            if m:
                tid = int(m.group(1))
                tok = await self._db.get_watched_token_by_id(tid)
                if tok is not None:
                    self._active_token_id[uid] = tid
                    self._active_wallet_id.pop(uid, None)
                    self._pending_remove.pop(uid, None)
                    view_text, _ = await self._build_token_detail_view(tid, 0)
                    await self._send_reply_screen(msg, view_text, self._token_detail_reply_keyboard(tok))
                    return True
            tokens = await self._db.list_watched_tokens()
            view_text, _ = await self._build_watchlist_view(0)
            await self._send_reply_screen(msg, view_text, self._watchlist_reply_keyboard(tokens))
            return True

        # Wallets Hub & Wallet Actions
        if text in (BTN_WALLETS_HUB, BTN_BACK_WALLETS):
            self._active_wallet_id.pop(uid, None)
            self._pending_remove.pop(uid, None)
            view_text, _ = await self._build_wallets_hub_view()
            await self._send_reply_screen(msg, view_text, self._wallets_hub_reply_keyboard())
            return True

        if text == BTN_ADD_WALLET:
            self._flows[uid] = _AdminFlowState(mode="rk_wadd_chain")
            await self._send_reply_screen(
                msg,
                "👛 <b>Add Target Wallet / Contract</b>\n\nStep 1/4: Select the blockchain network below:",
                self._chain_reply_keyboard(back_label=BTN_BACK_WALLETS),
            )
            return True

        if text == BTN_WALLET_LIST:
            self._active_wallet_id.pop(uid, None)
            self._pending_remove.pop(uid, None)
            wallets = await self._db.list_watched_wallets()
            view_text, _ = await self._build_wallet_list_view(0)
            await self._send_reply_screen(msg, view_text, self._wallet_list_reply_keyboard(wallets))
            return True

        if is_wallet_tap:
            m = re.match(r"^👛 #(\d+)\b", text)
            if m:
                wid = int(m.group(1))
                w = await self._db.get_watched_wallet_by_id(wid)
                if w is not None:
                    self._active_wallet_id[uid] = wid
                    self._active_token_id.pop(uid, None)
                    self._pending_remove.pop(uid, None)
                    view_text, _ = await self._build_wallet_detail_view(wid, 0)
                    await self._send_reply_screen(msg, view_text, self._wallet_detail_reply_keyboard(w))
                    return True
            wallets = await self._db.list_watched_wallets()
            view_text, _ = await self._build_wallet_list_view(0)
            await self._send_reply_screen(msg, view_text, self._wallet_list_reply_keyboard(wallets))
            return True

        # Context-aware Token / Wallet Detail Actions
        if text in (
            BTN_ITEM_TOGGLE_PAUSE,
            BTN_ITEM_TOGGLE_RESUME,
            BTN_ITEM_EDIT_USD,
            BTN_ITEM_LIVE,
            BTN_ITEM_RESCAN,
            BTN_ITEM_PRIORITY_TOGGLE,
            BTN_ITEM_REMOVE,
            BTN_ITEM_CONFIRM_REMOVE,
        ):
            tid = self._active_token_id.get(uid)
            wid = self._active_wallet_id.get(uid)
            if tid is not None:
                tok = await self._db.get_watched_token_by_id(tid)
                if tok is None:
                    tokens = await self._db.list_watched_tokens()
                    view_text, _ = await self._build_watchlist_view(0)
                    await self._send_reply_screen(msg, view_text, self._watchlist_reply_keyboard(tokens))
                    return True
                if text in (BTN_ITEM_TOGGLE_PAUSE, BTN_ITEM_TOGGLE_RESUME):
                    await self._db.update_watched_token(tid, is_active=not tok.is_active)
                    self._monitor.notify_watchlist_changed(tok.chain)
                    tok = await self._db.get_watched_token_by_id(tid) or tok
                    view_text, _ = await self._build_token_detail_view(tid, 0)
                    await self._send_reply_screen(msg, view_text, self._token_detail_reply_keyboard(tok))
                    return True
                if text == BTN_ITEM_EDIT_USD:
                    self._flows[uid] = _AdminFlowState(mode="edit_threshold", token_id=tid)
                    await self._send_reply_screen(
                        msg,
                        f"💵 <b>Edit Min Liquidity USD for {esc(tok.symbol)}</b>\n\n"
                        f"Current: <b>{fmt_usd(tok.min_usd_threshold)}</b>\n"
                        "Tap a preset or type a custom USD amount:",
                        self._prompt_reply_keyboard(presets=["$100", "$500", "$1,000", "$5,000"]),
                    )
                    return True
                if text == BTN_ITEM_LIVE:
                    chain = self._settings.chains.get(tok.chain.lower())
                    if chain is None:
                        await self._send_reply_screen(
                            msg,
                            f"⚠️ Chain <b>{esc(tok.chain.upper())}</b> is disabled.",
                            self._token_detail_reply_keyboard(tok),
                        )
                        return True
                    snap = await self._monitor.fetch_live_liquidity_for_token(
                        tok.chain,
                        tok.token_address,
                        pair_address=tok.pair_address,
                        dex_name=tok.dex_name,
                        known_symbol=tok.symbol,
                        known_name=tok.name,
                        known_decimals=tok.decimals,
                    )
                    await self._send_reply_screen(
                        msg,
                        format_single_liquidity_html(snap, chain.explorer_url, chain.dexscreener_chain),
                        self._token_detail_reply_keyboard(tok),
                    )
                    return True
                if text == BTN_ITEM_RESCAN:
                    if tok.chain.lower() in self._settings.chains:
                        pairs = await self._monitor.discover_pairs_for_token(
                            tok.chain, tok.token_address, force_refresh=True
                        )
                        if pairs:
                            best = pairs[0]
                            await self._db.update_watched_token(
                                tid, pair_address=best.pair_address, dex_name=best.dex_name
                            )
                            self._monitor.notify_watchlist_changed(tok.chain)
                    tok = await self._db.get_watched_token_by_id(tid) or tok
                    view_text, _ = await self._build_token_detail_view(tid, 0)
                    await self._send_reply_screen(msg, view_text, self._token_detail_reply_keyboard(tok))
                    return True
                if text == BTN_ITEM_REMOVE:
                    self._pending_remove[uid] = ("token", tid)
                    await self._send_reply_screen(
                        msg,
                        f"🗑️ Confirm removing <b>{esc(tok.symbol)}</b> ({esc(tok.chain.upper())})?",
                        self._make_reply_kb([[BTN_ITEM_CONFIRM_REMOVE, BTN_WATCHLIST], [BTN_MAIN_MENU]]),
                    )
                    return True
                if text == BTN_ITEM_CONFIRM_REMOVE and self._pending_remove.get(uid) == ("token", tid):
                    self._pending_remove.pop(uid, None)
                    self._active_token_id.pop(uid, None)
                    await self._db.delete_watched_token(tid)
                    self._monitor.notify_watchlist_changed(tok.chain)
                    tokens = await self._db.list_watched_tokens()
                    view_text, _ = await self._build_watchlist_view(0)
                    await self._send_reply_screen(
                        msg,
                        f"✅ Removed <b>{esc(tok.symbol)}</b>.\n\n{view_text}",
                        self._watchlist_reply_keyboard(tokens),
                    )
                    return True

            if wid is not None:
                w = await self._db.get_watched_wallet_by_id(wid)
                if w is None:
                    wallets = await self._db.list_watched_wallets()
                    view_text, _ = await self._build_wallet_list_view(0)
                    await self._send_reply_screen(msg, view_text, self._wallet_list_reply_keyboard(wallets))
                    return True
                if text in (BTN_ITEM_TOGGLE_PAUSE, BTN_ITEM_TOGGLE_RESUME):
                    await self._db.update_watched_wallet(wid, is_active=not w.is_active)
                    self._monitor.notify_watchlist_changed(w.chain)
                    w = await self._db.get_watched_wallet_by_id(wid) or w
                    view_text, _ = await self._build_wallet_detail_view(wid, 0)
                    await self._send_reply_screen(msg, view_text, self._wallet_detail_reply_keyboard(w))
                    return True
                if text == BTN_ITEM_EDIT_USD:
                    self._flows[uid] = _AdminFlowState(mode="wedit_thresh", wallet_id=wid)
                    await self._send_reply_screen(
                        msg,
                        f"💵 <b>Edit Inflow Min USD</b>\n\nCurrent: <b>{fmt_usd(w.min_usd_threshold)}</b>\n"
                        "Tap a preset or type a custom USD amount:",
                        self._prompt_reply_keyboard(presets=["$100", "$500", "$1,000", "$2,000"]),
                    )
                    return True
                if text == BTN_ITEM_PRIORITY_TOGGLE:
                    await self._db.update_watched_wallet(
                        wid, priority_outgoing_enabled=not w.priority_outgoing_enabled
                    )
                    w = await self._db.get_watched_wallet_by_id(wid) or w
                    view_text, _ = await self._build_wallet_detail_view(wid, 0)
                    await self._send_reply_screen(msg, view_text, self._wallet_detail_reply_keyboard(w))
                    return True
                if text == BTN_ITEM_REMOVE:
                    self._pending_remove[uid] = ("wallet", wid)
                    await self._send_reply_screen(
                        msg,
                        f"🗑️ Confirm removing wallet <code>{esc(short_addr(w.wallet_address))}</code> ({esc(w.chain.upper())})?",
                        self._make_reply_kb([[BTN_ITEM_CONFIRM_REMOVE, BTN_WALLET_LIST], [BTN_MAIN_MENU]]),
                    )
                    return True
                if text == BTN_ITEM_CONFIRM_REMOVE and self._pending_remove.get(uid) == ("wallet", wid):
                    self._pending_remove.pop(uid, None)
                    self._active_wallet_id.pop(uid, None)
                    await self._db.delete_watched_wallet(wid)
                    self._monitor.notify_watchlist_changed(w.chain)
                    wallets = await self._db.list_watched_wallets()
                    view_text, _ = await self._build_wallet_list_view(0)
                    await self._send_reply_screen(
                        msg,
                        f"✅ Removed target wallet.\n\n{view_text}",
                        self._wallet_list_reply_keyboard(wallets),
                    )
                    return True
            return True

        # Settings & Sub-Settings Screens + Instant Bottom Toggles
        if text in (BTN_SETTINGS_HUB, BTN_BACK_SETTINGS):
            self._active_settings_screen[uid] = "settings"
            cfg = await self._load_effective_bot_config()
            view_text, _ = await self._build_settings_view()
            await self._send_reply_screen(msg, view_text, self._settings_reply_keyboard(cfg))
            return True

        if text == BTN_CHANNELS_PUBLIC:
            self._active_settings_screen[uid] = "public"
            cfg = await self._load_effective_bot_config()
            view_text, _ = await self._build_public_settings_view()
            await self._send_reply_screen(msg, view_text, self._public_settings_reply_keyboard(cfg))
            return True

        if text in (BTN_THRESHOLDS_PRIORITY, BTN_PRIORITY_SETTINGS):
            self._active_settings_screen[uid] = "alerts"
            cfg = await self._load_effective_bot_config()
            view_text, _ = await self._build_alert_thresholds_view()
            await self._send_reply_screen(msg, view_text, self._alert_thresholds_reply_keyboard(cfg))
            return True

        if text in (BTN_PUBLIC_ON, BTN_PUBLIC_OFF, BTN_TURN_OFF_PUBLIC, BTN_TURN_ON_PUBLIC):
            try:
                cfg_now = await self._load_effective_bot_config()
                new_state = not bool(cfg_now.public_notifications_enabled)
                await self._db.update_bot_config(public_notifications_enabled=new_state)
                self._cached_public_notifications_enabled = new_state
                status_note = ""
            except Exception as exc:
                status_note = f"\n\n❌ Failed to save setting: {esc(exc)}"
            cfg = await self._load_effective_bot_config()
            if text in (BTN_TURN_OFF_PUBLIC, BTN_TURN_ON_PUBLIC) or self._active_settings_screen.get(uid) == "public":
                view_text, _ = await self._build_public_settings_view()
                kb = self._public_settings_reply_keyboard(cfg)
            else:
                view_text, _ = await self._build_settings_view()
                kb = self._settings_reply_keyboard(cfg)
            await self._send_reply_screen(msg, f"{view_text}{status_note}", kb)
            return True

        if text in (BTN_PRIORITY_ON, BTN_PRIORITY_OFF, BTN_TURN_OFF_PRIORITY, BTN_TURN_ON_PRIORITY):
            cfg_now = await self._load_effective_bot_config()
            await self._db.update_bot_config(
                priority_outgoing_enabled=not bool(cfg_now.priority_outgoing_enabled)
            )
            cfg = await self._load_effective_bot_config()
            if text in (BTN_TURN_OFF_PRIORITY, BTN_TURN_ON_PRIORITY) or self._active_settings_screen.get(uid) == "alerts":
                view_text, _ = await self._build_alert_thresholds_view()
                kb = self._alert_thresholds_reply_keyboard(cfg)
            else:
                view_text, _ = await self._build_settings_view()
                kb = self._settings_reply_keyboard(cfg)
            await self._send_reply_screen(msg, view_text, kb)
            return True

        if text == BTN_ALERT_CHAT_ID:
            self._flows[uid] = _AdminFlowState(mode="set_alert_chat")
            await self._send_reply_screen(
                msg,
                "📢 <b>Update Primary Alert Chat ID</b>\n\n"
                "Send the numeric Telegram Chat ID (e.g. <code>-1001234567890</code>) or tap <b>📩 Use My DM</b> below:",
                self._prompt_reply_keyboard(extra_top=[BTN_USE_MY_DM]),
            )
            return True

        if text == BTN_DEFAULT_MIN_USD:
            self._flows[uid] = _AdminFlowState(mode="set_default_min")
            await self._send_reply_screen(
                msg,
                "💵 <b>Update Global Default Min USD</b>\n\n"
                "Tap a preset or type a custom USD liquidity threshold:",
                self._prompt_reply_keyboard(presets=["$100", "$500", "$1,000", "$5,000"]),
            )
            return True

        if text == BTN_PRIORITY_MIN_USD:
            self._flows[uid] = _AdminFlowState(mode="set_prio_min")
            await self._send_reply_screen(
                msg,
                "⚡ <b>Update Priority Outgoing Min USD</b>\n\n"
                "Tap a preset or type a custom USD amount:",
                self._prompt_reply_keyboard(presets=["$100", "$500", "$1,000", "$2,000"]),
            )
            return True

        if text == BTN_SEND_TEST_ALERT:
            cfg = await self._load_effective_bot_config()
            target_chat = cfg.alert_chat_id
            if self._app is None:
                status_note = "⚠️ Bot transport is currently reconnecting; please retry."
            else:
                try:
                    await self._app.bot.send_message(
                        chat_id=target_chat,
                        text=(
                            "🧪 <b>Liquidity Radar Test Alert</b>\n\n"
                            "✅ Your alert channel is properly connected and receiving messages."
                        ),
                        parse_mode=ParseMode.HTML if ParseMode is not None else "HTML",
                    )
                    status_note = f"✅ Test alert delivered to <code>{target_chat}</code>."
                except Exception as exc:
                    status_note = f"❌ Failed to send to <code>{target_chat}</code>: {esc(exc)}"
            if self._active_settings_screen.get(uid) == "public":
                view_text, _ = await self._build_public_settings_view()
                kb = self._public_settings_reply_keyboard(cfg)
            else:
                view_text, _ = await self._build_settings_view()
                kb = self._settings_reply_keyboard(cfg)
            await self._send_reply_screen(msg, f"{view_text}\n\n{status_note}", kb)
            return True

        # Health Screen
        if text in (BTN_SYSTEM_HEALTH, BTN_REFRESH_HEALTH):
            view_text, _ = await self._build_health_view()
            await self._send_reply_screen(msg, view_text, self._health_reply_keyboard())
            return True

        # nFXCF Counter Sub-Menu (Strictly Admin-Only!)
        nfxcf_map = {
            BTN_NFXCF_COUNTER: "count",
            BTN_NFXCF_COUNT: "count",
            BTN_NFXCF_TODAY: "today",
            BTN_NFXCF_REWARD: "reward",
            BTN_NFXCF_HELP: "help",
        }
        if text == BTN_NFXCF_REFRESH:
            active_view = self._last_nfxcf_view.get(uid, "count")
            view_text, _ = await self._render_nfxcf_view(active_view)
            await self._send_reply_screen(msg, view_text, self._nfxcf_reply_keyboard())
            return True
        if text in nfxcf_map:
            view_key = nfxcf_map[text]
            self._last_nfxcf_view[uid] = view_key
            view_text, _ = await self._render_nfxcf_view(view_key)
            await self._send_reply_screen(msg, view_text, self._nfxcf_reply_keyboard())
            return True

        return False

    async def _on_text(self, update: Any, _context: ContextTypes.DEFAULT_TYPE) -> None:
        user = update.effective_user
        if user is None or update.effective_message is None:
            return
        text = (update.effective_message.text or "").strip()

        # Route bottom Reply Keyboard button taps before active input flows
        if text and await self._handle_reply_keyboard_button(update, text):
            return

        uid = int(user.id)
        flow = self._flows.get(uid)
        if flow is None:
            return

        # Re-verify permissions before executing any text flow
        if flow.mode == "add_admin":
            if await self._deny_if_not_owner(update):
                self._flows.pop(uid, None)
                return
        elif await self._deny_if_not_admin(update):
            self._flows.pop(uid, None)
            return

        if flow.mode == "add_admin":
            tokens_in = text.split(maxsplit=1)
            try:
                new_admin_id = int(tokens_in[0])
                if new_admin_id <= 0:
                    raise ValueError("non-positive")
            except (ValueError, IndexError):
                await update.effective_message.reply_text(
                    "❌ Please enter a valid positive numeric Telegram User ID "
                    "(e.g. <code>123456789</code> or <code>123456789 Alice</code>).",
                    parse_mode=ParseMode.HTML,
                )
                return

            if self.is_owner(new_admin_id):
                self._flows.pop(uid, None)
                admins = await self._db.list_bot_admins()
                view_text, _ = await self._build_admin_management_view()
                await self._send_reply_screen(
                    update.effective_message,
                    f"ℹ️ User <code>{new_admin_id}</code> is already the Bot Owner.\n\n{view_text}",
                    self._admins_reply_keyboard(admins),
                )
                return

            label = tokens_in[1].strip() if len(tokens_in) > 1 else None
            await self._db.add_bot_admin(user_id=new_admin_id, added_by=uid, label=label)
            await self.refresh_admin_cache()
            self._flows.pop(uid, None)
            admins = await self._db.list_bot_admins()
            view_text, _ = await self._build_admin_management_view()
            await self._send_reply_screen(
                update.effective_message,
                f"✅ Added Admin <code>{new_admin_id}</code>!\n\n{view_text}",
                self._admins_reply_keyboard(admins),
            )
            return

        if flow.mode == "add_addr":
            if not is_valid_evm_address(text):
                await update.effective_message.reply_text(
                    "❌ Invalid EVM address. Please send a valid 42-character hex address starting with <code>0x</code>.",
                    parse_mode=ParseMode.HTML,
                )
                return
            assert flow.chain is not None
            await self._start_add_threshold_step(uid, update.effective_message, flow.chain, text)
            return

        if flow.mode == "add_threshold":
            try:
                val = float(text.replace("$", "").replace(",", "").strip())
                if val < 0:
                    raise ValueError("negative")
            except ValueError:
                await update.effective_message.reply_text(
                    "❌ Please enter a valid non-negative USD number (e.g. <code>2500</code>).",
                    parse_mode=ParseMode.HTML,
                )
                return
            await self._finalize_add_token(uid, update.effective_message, val)
            return

        if flow.mode == "quick_addr":
            if not is_valid_evm_address(text):
                await update.effective_message.reply_text(
                    "❌ Invalid EVM address. Please send a valid <code>0x...</code> address.",
                    parse_mode=ParseMode.HTML,
                )
                return
            chain_key = flow.chain or "bsc"
            self._flows.pop(uid, None)
            status_msg = await update.effective_message.reply_text(
                "⏳ Querying on-chain token metadata and DEX liquidity…"
            )
            snap = await self._monitor.fetch_live_liquidity_for_token(chain_key, text)
            chain = self._settings.chains[chain_key]
            report = format_single_liquidity_html(snap, chain.explorer_url, chain.dexscreener_chain)
            norm = normalize_address(text)
            self._last_quick_checks[uid] = (chain_key, norm)
            await self._send_reply_screen(
                update.effective_message,
                report,
                self._tokens_hub_reply_keyboard(),
            )
            return

        if flow.mode == "edit_threshold" and flow.token_id is not None:
            try:
                val = float(text.replace("$", "").replace(",", "").strip())
                if val < 0:
                    raise ValueError("negative")
            except ValueError:
                await update.effective_message.reply_text(
                    "❌ Please enter a valid USD number (e.g. <code>500</code>).",
                    parse_mode=ParseMode.HTML if ParseMode is not None else "HTML",
                )
                return
            token_id = flow.token_id
            self._flows.pop(uid, None)
            await self._db.update_watched_token(token_id, min_usd_threshold=val)
            tok = await self._db.get_watched_token_by_id(token_id)
            detail_text, _ = await self._build_token_detail_view(token_id, 0)
            rkb = (
                self._token_detail_reply_keyboard(tok)
                if tok is not None
                else self._tokens_hub_reply_keyboard()
            )
            await self._send_reply_screen(
                update.effective_message,
                f"✅ Threshold updated!\n\n{detail_text}",
                rkb,
            )
            return

        if flow.mode == "set_alert_chat":
            try:
                chat_id = int(text)
            except ValueError:
                await update.effective_message.reply_text(
                    "❌ Chat ID must be an integer (e.g. <code>-1001234567890</code>).",
                    parse_mode=ParseMode.HTML,
                )
                return
            self._flows.pop(uid, None)
            await self._db.update_bot_config(alert_chat_id=chat_id)
            self._cached_primary_chat_id = chat_id
            cfg = await self._load_effective_bot_config()
            settings_text, _ = await self._build_settings_view()
            await self._send_reply_screen(
                update.effective_message,
                f"✅ Alert Chat ID updated!\n\n{settings_text}",
                self._settings_reply_keyboard(cfg),
            )
            return

        if flow.mode == "set_default_min":
            try:
                val = float(text.replace("$", "").replace(",", "").strip())
                if val < 0:
                    raise ValueError("negative")
            except ValueError:
                await update.effective_message.reply_text(
                    "❌ Please enter a valid non-negative USD value.",
                    parse_mode=ParseMode.HTML if ParseMode is not None else "HTML",
                )
                return
            self._flows.pop(uid, None)
            await self._db.update_bot_config(default_min_usd=val)
            cfg = await self._load_effective_bot_config()
            settings_text, _ = await self._build_alert_thresholds_view()
            await self._send_reply_screen(
                update.effective_message,
                f"✅ Global Default Min USD updated!\n\n{settings_text}",
                self._alert_thresholds_reply_keyboard(cfg),
            )
            return

        if flow.mode == "set_prio_min":
            try:
                val = float(text.replace("$", "").replace(",", "").strip())
                if val < 0:
                    raise ValueError("negative")
            except ValueError:
                await update.effective_message.reply_text(
                    "❌ Please enter a valid non-negative USD value.",
                    parse_mode=ParseMode.HTML if ParseMode is not None else "HTML",
                )
                return
            self._flows.pop(uid, None)
            await self._db.update_bot_config(priority_outgoing_min_usd=val)
            cfg = await self._load_effective_bot_config()
            settings_text, _ = await self._build_alert_thresholds_view()
            await self._send_reply_screen(
                update.effective_message,
                f"✅ Priority Outgoing Min USD updated!\n\n{settings_text}",
                self._alert_thresholds_reply_keyboard(cfg),
            )
            return

        if flow.mode == "wadd_addr":
            tokens_in = text.split(maxsplit=1)
            raw_addr = tokens_in[0]
            if not is_valid_evm_address(raw_addr):
                await update.effective_message.reply_text(
                    "❌ Invalid EVM address. Send a valid <code>0x...</code> address (with optional label).",
                    parse_mode=ParseMode.HTML,
                )
                return
            assert flow.chain is not None
            norm_addr = normalize_address(raw_addr)
            label = tokens_in[1].strip()[:60] if len(tokens_in) > 1 else None
            assets_map = await self._monitor.resolve_chain_assets(flow.chain)
            flow.mode = "wadd_tokens"
            flow.wallet_address = norm_addr
            flow.wallet_label = label
            flow.available_assets = list(assets_map.values())
            flow.selected_asset_keys = ["ALL"]
            picker_text, kb = self._build_wallet_token_picker(flow)
            await update.effective_message.reply_text(
                text=picker_text,
                parse_mode=ParseMode.HTML,
                reply_markup=kb,
            )
            return

        if flow.mode == "wadd_thresh":
            try:
                val = float(text.replace("$", "").replace(",", "").strip())
                if val < 0:
                    raise ValueError("negative")
            except ValueError:
                await update.effective_message.reply_text(
                    "❌ Please enter a valid non-negative USD number (e.g. <code>500</code>).",
                    parse_mode=ParseMode.HTML,
                )
                return
            await self._finalize_add_wallet(uid, update.effective_message, val)
            return

        if flow.mode == "wedit_thresh" and flow.wallet_id is not None:
            try:
                val = float(text.replace("$", "").replace(",", "").strip())
                if val < 0:
                    raise ValueError("negative")
            except ValueError:
                await update.effective_message.reply_text(
                    "❌ Please enter a valid non-negative USD number.",
                    parse_mode=ParseMode.HTML,
                )
                return
            wid = flow.wallet_id
            self._flows.pop(uid, None)
            await self._db.update_watched_wallet(wid, min_usd_threshold=val)
            w_obj = await self._db.get_watched_wallet_by_id(wid)
            detail_text, _ = await self._build_wallet_detail_view(wid, 0)
            rkb = (
                self._wallet_detail_reply_keyboard(w_obj)
                if w_obj is not None
                else self._wallets_hub_reply_keyboard()
            )
            await self._send_reply_screen(
                update.effective_message,
                f"✅ Target wallet threshold updated!\n\n{detail_text}",
                rkb,
            )
            return

        if flow.mode == "wedit_prio" and flow.wallet_id is not None:
            try:
                val = float(text.replace("$", "").replace(",", "").strip())
                if val < 0:
                    raise ValueError("negative")
            except ValueError:
                await update.effective_message.reply_text(
                    "❌ Please enter a valid non-negative USD number.",
                    parse_mode=ParseMode.HTML if ParseMode is not None else "HTML",
                )
                return
            wid = flow.wallet_id
            self._flows.pop(uid, None)
            await self._db.update_watched_wallet(wid, priority_outgoing_threshold=val)
            w_obj = await self._db.get_watched_wallet_by_id(wid)
            detail_text, _ = await self._build_wallet_detail_view(wid, 0)
            rkb = (
                self._wallet_detail_reply_keyboard(w_obj)
                if w_obj is not None
                else self._wallets_hub_reply_keyboard()
            )
            await self._send_reply_screen(
                update.effective_message,
                f"✅ Wallet Priority Outgoing threshold updated!\n\n{detail_text}",
                rkb,
            )
            return

    async def _start_add_threshold_step(
        self,
        uid: int,
        message: Any,
        chain_key: str,
        raw_address: str,
        *,
        edit_query: Optional[Any] = None,
    ) -> None:
        norm_addr = normalize_address(raw_address)
        chain = self._settings.chains[chain_key]
        status_msg = None

        if edit_query is not None:
            await self._safe_edit(
                edit_query,
                f"🔍 Auto-detecting metadata & DEX liquidity pairs on <b>{esc(chain.name)}</b>…",
            )
        else:
            status_msg = await message.reply_text(
                f"🔍 Auto-detecting metadata & DEX liquidity pairs on <b>{esc(chain.name)}</b>…",
                parse_mode=ParseMode.HTML,
            )

        meta = await self._monitor.fetch_token_metadata(chain_key, norm_addr)
        pairs = await self._monitor.discover_pairs_for_token(chain_key, norm_addr)
        cfg = await self._db.get_bot_config()
        default_min = cfg.default_min_usd if cfg else self._settings.default_min_usd

        self._flows[uid] = _AdminFlowState(
            mode="add_threshold",
            chain=chain_key,
            token_address=norm_addr,
            metadata=meta,
            discovered_pairs=pairs,
        )

        if pairs:
            best = pairs[0]
            pair_summary = (
                f"✅ <b>Detected Pool:</b> {esc(best.dex_name)}\n"
                f"💧 <b>Pair:</b> <code>{esc(best.pair_address)}</code>\n"
                f"💰 <b>Current Liquidity:</b> <b>{fmt_usd(best.total_liquidity_usd)}</b> "
                f"({fmt_token_qty(best.reserve_quote)} {esc(best.quote_symbol)})"
            )
        else:
            pair_summary = (
                "👀 <b>No existing DEX pool found yet.</b>\n"
                "The bot will monitor factory <code>PairCreated</code> events and alert immediately when launched!"
            )

        prompt = (
            f"➕ <b>Add Token — Step 3/3</b>\n\n"
            f"🪙 <b>{esc(meta.name)} (${esc(meta.symbol)})</b> · {meta.decimals} decimals\n"
            f"⛓️ <b>Chain:</b> {esc(chain.name)}\n"
            f"📄 <b>CA:</b> <code>{esc(norm_addr)}</code>\n\n"
            f"{pair_summary}\n\n"
            "Select the <b>minimum added liquidity alert threshold (USD)</b> below, or type a custom number:"
        )

        kb = InlineKeyboardMarkup(
            [
                [
                    InlineKeyboardButton(
                        f"Default ({fmt_usd(default_min)})",
                        callback_data=f"addthresh:{default_min}",
                    ),
                    InlineKeyboardButton("$100", callback_data="addthresh:100"),
                    InlineKeyboardButton("$500", callback_data="addthresh:500"),
                ],
                [
                    InlineKeyboardButton("$1,000", callback_data="addthresh:1000"),
                    InlineKeyboardButton("$5,000", callback_data="addthresh:5000"),
                    InlineKeyboardButton("$10,000", callback_data="addthresh:10000"),
                ],
                [InlineKeyboardButton("❌ Cancel", callback_data="menu:home")],
            ]
        )

        if edit_query is not None:
            await self._safe_edit(edit_query, prompt, kb)
        elif status_msg is not None:
            await status_msg.edit_text(text=prompt, parse_mode=ParseMode.HTML, reply_markup=kb)

    async def _finalize_add_token(
        self,
        uid: int,
        message: Any,
        min_usd_threshold: float,
        *,
        edit_msg: Optional[Any] = None,
    ) -> None:
        flow = self._flows.get(uid)
        assert flow is not None
        assert flow.chain is not None
        assert flow.token_address is not None
        assert flow.metadata is not None

        chain_key = flow.chain
        meta = flow.metadata
        best_pair = flow.discovered_pairs[0] if flow.discovered_pairs else None

        try:
            latest_block = await self._monitor.get_latest_block(chain_key)
        except Exception:
            latest_block = 0

        token = WatchedToken(
            chain=chain_key,
            token_address=flow.token_address,
            symbol=meta.symbol,
            name=meta.name,
            decimals=meta.decimals,
            pair_address=best_pair.pair_address if best_pair else None,
            dex_name=best_pair.dex_name if best_pair else None,
            min_usd_threshold=min_usd_threshold,
            is_active=True,
            last_checked_block=latest_block,
        )
        saved = await self._db.upsert_watched_token(token)
        self._flows.pop(uid, None)
        self._monitor.notify_watchlist_changed(chain_key)

        chain = self._settings.chains[chain_key]
        confirmation = (
            f"✅ <b>Token Added to Liquidity Radar!</b>\n\n"
            f"🪙 <b>{esc(saved.name)} (${esc(saved.symbol)})</b>\n"
            f"⛓️ <b>Chain:</b> {esc(chain.name)}\n"
            f"💧 <b>Pair:</b> <code>{esc(saved.pair_address or 'Watching PairCreated')}</code>\n"
            f"🎯 <b>Min Alert Threshold:</b> <b>{fmt_usd(saved.min_usd_threshold)}</b>\n"
            f"🧱 <b>Monitoring From Block:</b> <code>{saved.last_checked_block:,}</code>"
        )
        kb = InlineKeyboardMarkup(
            [
                [
                    InlineKeyboardButton("📋 Manage Watchlist", callback_data="menu:watchlist:0"),
                    InlineKeyboardButton("📊 Live Liquidity", callback_data="menu:live_all"),
                ],
                [InlineKeyboardButton("🏠 Main Menu", callback_data="menu:home")],
            ]
        )
        if edit_msg is not None:
            await self._safe_edit(edit_msg, confirmation, kb)
        else:
            await message.reply_text(text=confirmation, parse_mode=ParseMode.HTML, reply_markup=kb)

    async def _finalize_add_wallet(
        self,
        uid: int,
        message: Any,
        min_usd_threshold: float,
        *,
        edit_msg: Optional[Any] = None,
    ) -> None:
        flow = self._flows.get(uid)
        assert flow is not None
        assert flow.chain is not None
        assert flow.wallet_address is not None

        chain_key = flow.chain
        try:
            latest_block = await self._monitor.get_latest_block(chain_key)
        except Exception:
            latest_block = 0

        raw_targets = list(flow.selected_asset_keys) if flow.selected_asset_keys else ["ALL"]
        if any(str(t).strip().upper() == "ALL" for t in raw_targets):
            targets = ["ALL"]
        else:
            targets = []
            seen_t: set[str] = set()
            for raw_t in raw_targets:
                s = str(raw_t).strip()
                if not s:
                    continue
                norm_t = "NATIVE" if s.upper() == "NATIVE" else (s.lower() if is_valid_evm_address(s) else s.upper())
                if norm_t not in seen_t:
                    seen_t.add(norm_t)
                    targets.append(norm_t)
            if not targets:
                targets = ["ALL"]
        wallet = WatchedWallet(
            chain=chain_key,
            wallet_address=flow.wallet_address,
            label=flow.wallet_label,
            target_tokens=targets,
            min_usd_threshold=min_usd_threshold,
            priority_outgoing_enabled=True,
            priority_outgoing_threshold=None,
            is_active=True,
            last_checked_block=latest_block,
        )
        saved = await self._db.upsert_watched_wallet(wallet)
        self._flows.pop(uid, None)
        self._monitor.notify_watchlist_changed(chain_key)

        chain = self._settings.chains[chain_key]
        targets_str = self._format_wallet_targets_label(chain_key, saved.target_tokens)
        label_part = f" ({esc(saved.label)})" if saved.label else ""
        confirmation = (
            f"✅ <b>Target Wallet Added!</b>\n\n"
            f"🎯 <b>Wallet{label_part}:</b> <code>{esc(saved.wallet_address)}</code>\n"
            f"⛓️ <b>Chain:</b> {esc(chain.name)}\n"
            f"🪙 <b>Target Tokens:</b> {esc(targets_str)}\n"
            f"📥 <b>Inflow Threshold:</b> <b>{fmt_usd(saved.min_usd_threshold)}</b>\n"
            f"🚨 <b>Priority Outgoing:</b> Enabled (Global Default)\n"
            f"🧱 <b>Monitoring From Block:</b> <code>{saved.last_checked_block:,}</code>"
        )
        kb = InlineKeyboardMarkup(
            [
                [
                    InlineKeyboardButton("🎯 Target Wallets", callback_data="menu:wallets:0"),
                    InlineKeyboardButton("🏠 Main Menu", callback_data="menu:home"),
                ],
            ]
        )
        if edit_msg is not None:
            await self._safe_edit(edit_msg, confirmation, kb)
        else:
            await message.reply_text(text=confirmation, parse_mode=ParseMode.HTML, reply_markup=kb)

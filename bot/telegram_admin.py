"""Admin-only Telegram Control Panel and real-time Liquidity Alert dispatcher."""

from __future__ import annotations

import asyncio
import html
import logging
from dataclasses import dataclass, field
from decimal import Decimal
from typing import Any, Optional

from bot.config import Settings
from bot.models import (
    BotConfig,
    DiscoveredPair,
    LiquidityAlert,
    LiquiditySnapshot,
    TokenMetadata,
    WatchedToken,
)
from bot.watchdog import HeartbeatCallback, WatchdogSupervisor
from bot.web3_monitor import Web3LiquidityMonitor, is_valid_evm_address, normalize_address

try:
    from telegram import InlineKeyboardButton, InlineKeyboardMarkup, Update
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
    Update = None  # type: ignore[assignment]
    ParseMode = None  # type: ignore[assignment]
    BadRequest = Exception  # type: ignore[assignment]
    Forbidden = Exception  # type: ignore[assignment]
    RetryAfter = Exception  # type: ignore[assignment]
    TelegramError = Exception  # type: ignore[assignment]
    Application = None  # type: ignore[assignment]
    CallbackQueryHandler = None  # type: ignore[assignment]
    CommandHandler = None  # type: ignore[assignment]
    ContextTypes = Any  # type: ignore[assignment]
    MessageHandler = None  # type: ignore[assignment]
    filters = None  # type: ignore[assignment]

logger = logging.getLogger("bot.telegram_admin")

WATCHLIST_PAGE_SIZE = 6


# =============================================================================
# Formatting Helpers (Pure, HTML-Safe, Easily Testable)
# =============================================================================


def esc(text: Any) -> str:
    return html.escape(str(text or ""), quote=False)


def short_addr(address: Optional[str]) -> str:
    if not address or len(address) < 12:
        return address or "N/A"
    return f"{address[:6]}…{address[-4:]}"


def fmt_usd(amount: Decimal | float) -> str:
    val = float(amount)
    if val >= 1_000_000:
        return f"${val:,.2f}"
    if val >= 1.0:
        return f"${val:,.2f}"
    if val > 0:
        return f"${val:,.6f}"
    return "$0.00"


def fmt_token_qty(amount: Decimal | float) -> str:
    val = float(amount)
    if val >= 1_000_000_000:
        return f"{val / 1_000_000_000:.2f}B"
    if val >= 1_000_000:
        return f"{val / 1_000_000:.2f}M"
    if val >= 1_000:
        return f"{val:,.2f}"
    if val >= 1:
        return f"{val:,.4f}"
    if val > 0:
        return f"{val:.6f}"
    return "0"


def format_liquidity_alert_html(alert: LiquidityAlert) -> str:
    """Render a rich HTML Telegram alert for PairCreated / Mint / Reserve Surge events."""
    if alert.event_type == "PAIR_CREATED":
        header = "🆕 <b>NEW DEX LIQUIDITY PAIR CREATED</b>"
    elif alert.event_type == "RESERVE_INCREASE":
        header = "📈 <b>LIQUIDITY RESERVE SURGE DETECTED</b>"
    else:
        header = "🚨 <b>NEW LIQUIDITY ADDED</b>"

    tx_is_real = alert.tx_hash.startswith("0x") and len(alert.tx_hash) == 66
    tx_link = (
        f'<a href="{alert.explorer_url}/tx/{alert.tx_hash}">View Tx</a>'
        if tx_is_real
        else f"Block #{alert.block_number}"
    )
    pair_link = f'<a href="{alert.explorer_url}/address/{alert.pair_address}">Pair Contract</a>'
    dex_link = (
        f'<a href="https://dexscreener.com/{alert.dexscreener_chain}/{alert.pair_address}">'
        f"DexScreener</a>"
    )

    lines = [
        header,
        "",
        f"🪙 <b>Token:</b> {esc(alert.token_name)} (<b>${esc(alert.token_symbol)}</b>)",
        f"⛓️ <b>Chain:</b> {esc(alert.chain_name)}",
        f"🏦 <b>DEX:</b> {esc(alert.dex_name)}",
        f"📄 <b>Token CA:</b> <code>{esc(alert.token_address)}</code>",
        f"💧 <b>Pair:</b> <code>{esc(alert.pair_address)}</code>",
        "",
        f"➕ <b>Added Liquidity:</b> <b>{fmt_token_qty(alert.added_quote_amount)} {esc(alert.quote_symbol)}</b> "
        f"(<b>{fmt_usd(alert.added_usd)}</b>)",
        f"🏦 <b>Total Pool Liquidity:</b> <b>{fmt_usd(alert.total_pool_usd)}</b>",
        f"🎯 <b>Alert Threshold:</b> {fmt_usd(alert.min_usd_threshold)}",
        "",
        f"🔗 {tx_link}  |  {pair_link}  |  {dex_link}",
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

    for idx, snap in enumerate(snapshots, start=1):
        tok = tokens_by_key.get((snap.chain.lower(), snap.token_address.lower()))
        status_icon = "🟢" if (tok is None or tok.is_active) else "⏸️"
        chain_cfg = chains.get(snap.chain.lower())
        chain_label = chain_cfg.name if chain_cfg else snap.chain.upper()

        if snap.error:
            lines.append(
                f"{idx}. {status_icon} <b>{esc(snap.symbol)}</b> ({esc(chain_label)})\n"
                f"   └ ⚠️ <i>{esc(snap.error)}</i>"
            )
            continue

        total_combined_usd += snap.total_liquidity_usd
        price_str = f" | Price: {fmt_usd(snap.token_price_usd)}" if snap.token_price_usd > 0 else ""
        lines.append(
            f"{idx}. {status_icon} <b>{esc(snap.symbol)}</b> ({esc(chain_label)} · {esc(snap.dex_name)})\n"
            f"   ├ 💧 Pool: <b>{fmt_usd(snap.total_liquidity_usd)}</b>{price_str}\n"
            f"   └ 📦 Reserves: <code>{fmt_token_qty(snap.quote_reserve)} {esc(snap.quote_symbol)}</code>"
            f" + <code>{fmt_token_qty(snap.token_reserve)} {esc(snap.symbol)}</code>"
        )

    lines.append("")
    lines.append(f"💰 <b>Combined Tracked Liquidity:</b> <b>{fmt_usd(total_combined_usd)}</b>")
    return "\n".join(lines)


def format_single_liquidity_html(snap: LiquiditySnapshot, explorer_url: str, dexscreener_chain: str) -> str:
    """Format detailed real-time liquidity card for a single contract address."""
    if snap.error:
        return (
            f"🔎 <b>Live Liquidity Check</b>\n\n"
            f"🪙 <b>Token:</b> {esc(snap.name)} (<b>${esc(snap.symbol)}</b>)\n"
            f"⛓️ <b>Chain:</b> {esc(snap.chain.upper())}\n"
            f"📄 <b>CA:</b> <code>{esc(snap.token_address)}</code>\n"
            f"⚠️ <b>Status:</b> {esc(snap.error)}"
        )

    pair_link = f'<a href="{explorer_url}/address/{snap.pair_address}">Explorer</a>'
    ds_link = (
        f'<a href="https://dexscreener.com/{dexscreener_chain}/{snap.pair_address}">DexScreener</a>'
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


# =============================================================================
# Admin Input Flow State Machine
# =============================================================================


@dataclass
class _AdminFlowState:
    mode: str  # "add_addr" | "add_threshold" | "quick_addr" | "edit_threshold" | "set_alert_chat" | "set_default_min"
    chain: Optional[str] = None
    token_address: Optional[str] = None
    metadata: Optional[TokenMetadata] = None
    discovered_pairs: list[DiscoveredPair] = field(default_factory=list)
    token_id: Optional[int] = None


# =============================================================================
# Telegram Admin Controller
# =============================================================================


class TelegramAdminBot:
    """Admin-only Telegram bot managing watchlist, live liquidity, settings, and alerts."""

    def __init__(
        self,
        *,
        settings: Settings,
        db: Any,
        monitor: Web3LiquidityMonitor,
        watchdog: WatchdogSupervisor,
    ) -> None:
        self._settings = settings
        self._db = db
        self._monitor = monitor
        self._watchdog = watchdog
        self._app: Optional[Any] = None
        self._flow: Optional[_AdminFlowState] = None
        self._last_quick_check: Optional[tuple[str, str]] = None

    def is_admin(self, user_id: Optional[int]) -> bool:
        """Strictly verify whether `user_id` matches the configured `ADMIN_ID`."""
        return user_id is not None and int(user_id) == int(self._settings.admin_id)

    # -------------------------------------------------------------------------
    # Public Alert Dispatcher (Called by Web3LiquidityMonitor)
    # -------------------------------------------------------------------------
    async def send_liquidity_alert(self, alert: LiquidityAlert) -> bool:
        """Send an instant HTML liquidity alert to the configured alert chat ID."""
        if self._app is None:
            logger.warning("Telegram app not ready; cannot send alert yet")
            return False

        cfg = await self._db.get_bot_config()
        chat_id = cfg.alert_chat_id if cfg else self._settings.alert_chat_id
        html_body = format_liquidity_alert_html(alert)

        for attempt in range(1, 4):
            try:
                await self._app.bot.send_message(
                    chat_id=chat_id,
                    text=html_body,
                    parse_mode=ParseMode.HTML,
                    disable_web_page_preview=True,
                )
                logger.info(
                    "Sent Telegram liquidity alert",
                    extra={
                        "ctx": {
                            "chat_id": chat_id,
                            "event": alert.event_type,
                            "chain": alert.chain,
                            "symbol": alert.token_symbol,
                            "added_usd": round(float(alert.added_usd), 2),
                        }
                    },
                )
                return True
            except RetryAfter as exc:
                wait_s = float(getattr(exc, "retry_after", 2.0))
                await asyncio.sleep(min(wait_s, 15.0))
            except (Forbidden, BadRequest) as exc:
                logger.error(
                    "Telegram rejected alert message",
                    extra={"ctx": {"chat_id": chat_id, "error": str(exc)}},
                )
                return False
            except Exception as exc:
                logger.warning(
                    "Transient error sending Telegram alert",
                    extra={"ctx": {"attempt": attempt, "error": str(exc)}},
                )
                await asyncio.sleep(1.5 * attempt)
        return False

    # -------------------------------------------------------------------------
    # Supervised Worker Lifecycle
    # -------------------------------------------------------------------------
    def _build_application(self) -> Any:
        if Application is None:
            raise RuntimeError("python-telegram-bot is required to run TelegramAdminBot")

        app = Application.builder().token(self._settings.telegram_bot_token).build()

        app.add_handler(CommandHandler(["start", "admin"], self._cmd_admin))
        app.add_handler(CommandHandler("live", self._cmd_live))
        app.add_handler(CommandHandler("health", self._cmd_health))
        app.add_handler(CallbackQueryHandler(self._on_callback))
        app.add_handler(MessageHandler(filters.TEXT & ~filters.COMMAND, self._on_text))
        app.add_error_handler(self._on_error)
        return app

    async def run(self, heartbeat: HeartbeatCallback) -> None:
        """Run Telegram polling lifecycle inside the WatchdogSupervisor."""
        app = self._build_application()
        self._app = app

        await app.initialize()
        await app.start()
        assert app.updater is not None
        await app.updater.start_polling(
            allowed_updates=["message", "callback_query"],
            drop_pending_updates=True,
        )
        logger.info("Telegram admin bot polling started")
        heartbeat("running", None)

        try:
            while True:
                if not app.updater.running:
                    raise RuntimeError("Telegram updater stopped unexpectedly")
                heartbeat("running", None)
                await asyncio.sleep(15.0)
        finally:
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
    # Menu Builders
    # -------------------------------------------------------------------------
    def _main_menu_keyboard(self) -> Any:
        return InlineKeyboardMarkup(
            [
                [
                    InlineKeyboardButton("➕ Add Token", callback_data="menu:add"),
                    InlineKeyboardButton("📋 Manage Watchlist", callback_data="menu:watchlist:0"),
                ],
                [
                    InlineKeyboardButton("📊 Live Liquidity (All)", callback_data="menu:live_all"),
                    InlineKeyboardButton("🔎 Quick Live Check", callback_data="menu:quick_check"),
                ],
                [
                    InlineKeyboardButton("⚙️ Bot & Alert Settings", callback_data="menu:settings"),
                    InlineKeyboardButton("🩺 System Health", callback_data="menu:health"),
                ],
            ]
        )

    def _chain_selector_keyboard(self, prefix: str) -> Any:
        rows: list[list[Any]] = []
        row: list[Any] = []
        for key, chain in self._settings.chains.items():
            row.append(
                InlineKeyboardButton(
                    f"⛓️ {chain.name}",
                    callback_data=f"{prefix}:{key}",
                )
            )
            if len(row) == 2:
                rows.append(row)
                row = []
        if row:
            rows.append(row)
        rows.append([InlineKeyboardButton("⬅️ Main Menu", callback_data="menu:home")])
        return InlineKeyboardMarkup(rows)

    async def _render_main_menu_text(self) -> str:
        tokens = await self._db.list_watched_tokens()
        active = sum(1 for t in tokens if t.is_active)
        cfg = await self._db.get_bot_config()
        alert_chat = cfg.alert_chat_id if cfg else self._settings.alert_chat_id
        default_min = cfg.default_min_usd if cfg else self._settings.default_min_usd
        chains_str = ", ".join(c.name for c in self._settings.chains.values())

        return (
            "📡 <b>Crypto Liquidity Radar — Admin Panel</b>\n\n"
            f"📋 <b>Watchlist:</b> {active} active / {len(tokens)} total\n"
            f"📢 <b>Alert Chat ID:</b> <code>{alert_chat}</code>\n"
            f"🎯 <b>Default Min Threshold:</b> {fmt_usd(default_min)}\n"
            f"⛓️ <b>Chains:</b> {esc(chains_str)}\n\n"
            "Choose an action below:"
        )

    async def _safe_edit(self, query: Any, text: str, reply_markup: Any = None) -> None:
        try:
            await query.edit_message_text(
                text=text,
                parse_mode=ParseMode.HTML,
                reply_markup=reply_markup,
                disable_web_page_preview=True,
            )
        except BadRequest as exc:
            if "message is not modified" not in str(exc).lower():
                raise

    # -------------------------------------------------------------------------
    # Command Handlers (Admin-Only)
    # -------------------------------------------------------------------------
    async def _deny_if_not_admin(self, update: Any) -> bool:
        user = update.effective_user
        if not self.is_admin(user.id if user else None):
            if update.callback_query:
                await update.callback_query.answer("⛔ Admin access only.", show_alert=True)
            elif update.effective_message:
                await update.effective_message.reply_text(
                    "⛔ Access denied. This control panel is restricted to the bot administrator."
                )
            logger.warning(
                "Blocked unauthorized Telegram access attempt",
                extra={"ctx": {"user_id": user.id if user else None}},
            )
            return True
        return False

    async def _cmd_admin(self, update: Any, _context: ContextTypes.DEFAULT_TYPE) -> None:
        if await self._deny_if_not_admin(update):
            return
        self._flow = None
        text = await self._render_main_menu_text()
        await update.effective_message.reply_text(
            text=text,
            parse_mode=ParseMode.HTML,
            reply_markup=self._main_menu_keyboard(),
        )

    async def _cmd_live(self, update: Any, _context: ContextTypes.DEFAULT_TYPE) -> None:
        if await self._deny_if_not_admin(update):
            return
        self._flow = None
        msg = await update.effective_message.reply_text("⏳ Fetching live on-chain liquidity…")
        text, kb = await self._build_live_all_view()
        await msg.edit_text(
            text=text,
            parse_mode=ParseMode.HTML,
            reply_markup=kb,
            disable_web_page_preview=True,
        )

    async def _cmd_health(self, update: Any, _context: ContextTypes.DEFAULT_TYPE) -> None:
        if await self._deny_if_not_admin(update):
            return
        text, kb = await self._build_health_view()
        await update.effective_message.reply_text(
            text=text,
            parse_mode=ParseMode.HTML,
            reply_markup=kb,
        )

    # -------------------------------------------------------------------------
    # View Builders
    # -------------------------------------------------------------------------
    async def _build_watchlist_view(self, page: int) -> tuple[str, Any]:
        tokens = await self._db.list_watched_tokens()
        if not tokens:
            kb = InlineKeyboardMarkup(
                [
                    [InlineKeyboardButton("➕ Add First Token", callback_data="menu:add")],
                    [InlineKeyboardButton("⬅️ Main Menu", callback_data="menu:home")],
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
        rows: list[list[Any]] = []
        for tok in chunk:
            icon = "🟢" if tok.is_active else "⏸️"
            pair_tag = "✅ Pool" if tok.pair_address else "👀 Watching PairCreated"
            lines.append(
                f"{icon} <b>{esc(tok.symbol)}</b> [{esc(tok.chain.upper())}] — "
                f"Min: {fmt_usd(tok.min_usd_threshold)} · {pair_tag}"
            )
            rows.append(
                [
                    InlineKeyboardButton(
                        f"{icon} {tok.symbol} ({tok.chain.upper()}) · {fmt_usd(tok.min_usd_threshold)}",
                        callback_data=f"tok:view:{tok.id}:{page}",
                    )
                ]
            )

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
                InlineKeyboardButton("⬅️ Main Menu", callback_data="menu:home"),
            ]
        )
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
                    InlineKeyboardButton("🔎 Single Token Check", callback_data="menu:quick_check"),
                ],
                [InlineKeyboardButton("⬅️ Main Menu", callback_data="menu:home")],
            ]
        )
        return text, kb

    async def _build_settings_view(self) -> tuple[str, Any]:
        cfg = await self._db.get_bot_config()
        if cfg is None:
            cfg = BotConfig(
                admin_id=self._settings.admin_id,
                alert_chat_id=self._settings.alert_chat_id,
                default_min_usd=self._settings.default_min_usd,
            )
        text = (
            "⚙️ <b>Bot & Alert Settings</b>\n\n"
            f"👤 <b>Admin ID:</b> <code>{cfg.admin_id}</code>\n"
            f"📢 <b>Alert Destination Chat ID:</b> <code>{cfg.alert_chat_id}</code>\n"
            f"🎯 <b>Global Default Min USD:</b> <b>{fmt_usd(cfg.default_min_usd)}</b>\n"
            f"⏱️ <b>Poll Interval:</b> {self._settings.poll_interval_seconds}s"
        )
        kb = InlineKeyboardMarkup(
            [
                [
                    InlineKeyboardButton("📢 Update Alert Chat ID", callback_data="set:alert_chat"),
                    InlineKeyboardButton("💵 Update Default Min USD", callback_data="set:default_min"),
                ],
                [
                    InlineKeyboardButton("🧪 Send Test Alert", callback_data="set:test_alert"),
                    InlineKeyboardButton("⬅️ Main Menu", callback_data="menu:home"),
                ],
            ]
        )
        return text, kb

    async def _build_health_view(self) -> tuple[str, Any]:
        tel = self._watchdog.get_telemetry()
        db_ok = await self._db.ping()
        status_badge = "🟢 HEALTHY" if (tel["overall_status"] == "healthy" and db_ok) else "🟡 DEGRADED"
        uptime_min = round(tel["uptime_seconds"] / 60.0, 1)

        lines = [
            f"🩺 <b>System Health & Watchdog Telemetry</b>",
            "",
            f"📡 <b>Overall:</b> {status_badge}",
            f"⏱️ <b>Uptime:</b> {uptime_min} min ({int(tel['uptime_seconds'])}s)",
            f"🗄️ <b>Supabase DB:</b> {'🟢 Connected' if db_ok else '🔴 Unreachable'}",
            "",
            "<b>Supervised Workers:</b>",
        ]
        for name, info in sorted(tel["workers"].items()):
            icon = "🟢" if info["healthy"] else "🔴"
            err = f" · <i>{esc(info['last_error'][:50])}</i>" if info["last_error"] else ""
            lines.append(
                f"{icon} <code>{esc(name)}</code>: {esc(info['status'])} "
                f"(hb {info['heartbeat_age_seconds']}s, restarts={info['restart_count']}){err}"
            )

        kb = InlineKeyboardMarkup(
            [
                [
                    InlineKeyboardButton("🔄 Refresh Health", callback_data="menu:health"),
                    InlineKeyboardButton("⬅️ Main Menu", callback_data="menu:home"),
                ]
            ]
        )
        return "\n".join(lines), kb

    # -------------------------------------------------------------------------
    # Callback Query Router
    # -------------------------------------------------------------------------
    async def _on_callback(self, update: Any, _context: ContextTypes.DEFAULT_TYPE) -> None:
        if await self._deny_if_not_admin(update):
            return

        query = update.callback_query
        await query.answer()
        data = str(query.data or "")
        parts = data.split(":")

        if data == "menu:home":
            self._flow = None
            text = await self._render_main_menu_text()
            await self._safe_edit(query, text, self._main_menu_keyboard())
            return

        if data == "menu:add":
            self._flow = None
            await self._safe_edit(
                query,
                "➕ <b>Add Token to Watchlist</b>\n\nStep 1/3: Select the blockchain network:",
                self._chain_selector_keyboard("addchain"),
            )
            return

        if parts[0] == "addchain" and len(parts) == 2:
            chain_key = parts[1]
            chain = self._settings.chains.get(chain_key)
            if not chain:
                return
            self._flow = _AdminFlowState(mode="add_addr", chain=chain_key)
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
            if not self._flow or self._flow.mode != "add_threshold":
                await self._safe_edit(
                    query,
                    "Session expired. Please start again.",
                    self._main_menu_keyboard(),
                )
                return
            val = float(parts[1])
            await self._finalize_add_token(query.message, val, edit_msg=query)
            return

        if data == "menu:quick_check":
            self._flow = None
            await self._safe_edit(
                query,
                "🔎 <b>Quick Single-Token Live Liquidity Check</b>\n\nSelect the chain:",
                self._chain_selector_keyboard("quickchain"),
            )
            return

        if parts[0] == "quickchain" and len(parts) == 2:
            chain_key = parts[1]
            chain = self._settings.chains.get(chain_key)
            if not chain:
                return
            self._flow = _AdminFlowState(mode="quick_addr", chain=chain_key)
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
            if not self._last_quick_check:
                await self._safe_edit(
                    query,
                    "Session expired. Please run Quick Live Check or Add Token again.",
                    self._main_menu_keyboard(),
                )
                return
            chain_key, addr = self._last_quick_check
            await self._start_add_threshold_step(query.message, chain_key, addr, edit_query=query)
            return

        if parts[0] == "menu" and len(parts) >= 2 and parts[1] == "watchlist":
            self._flow = None
            page = int(parts[2]) if len(parts) >= 3 else 0
            text, kb = await self._build_watchlist_view(page)
            await self._safe_edit(query, text, kb)
            return

        if data == "menu:live_all":
            self._flow = None
            await self._safe_edit(query, "⏳ Fetching real-time on-chain liquidity for all watchlist tokens…")
            text, kb = await self._build_live_all_view()
            await self._safe_edit(query, text, kb)
            return

        if data == "menu:settings":
            self._flow = None
            text, kb = await self._build_settings_view()
            await self._safe_edit(query, text, kb)
            return

        if data == "menu:health":
            self._flow = None
            text, kb = await self._build_health_view()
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
                self._flow = _AdminFlowState(mode="edit_threshold", token_id=token_id)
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
                self._flow = None
                await self._db.update_watched_token(token_id, min_usd_threshold=new_val)
                text, kb = await self._build_token_detail_view(token_id, page)
                await self._safe_edit(query, text, kb)
                return

            if action == "live":
                tok = await self._db.get_watched_token_by_id(token_id)
                if not tok:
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
                chain = self._settings.chains[tok.chain]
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
                await self._safe_edit(query, f"🔄 Scanning DEX factories on {esc(tok.chain.upper())}…")
                pairs = await self._monitor.discover_pairs_for_token(tok.chain, tok.token_address)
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
                self._flow = _AdminFlowState(mode="set_alert_chat")
                kb = InlineKeyboardMarkup(
                    [
                        [
                            InlineKeyboardButton(
                                "📩 Use My Admin DM", callback_data="set:alert_chat_self"
                            )
                        ],
                        [InlineKeyboardButton("❌ Cancel", callback_data="menu:settings")],
                    ]
                )
                await self._safe_edit(
                    query,
                    "📢 <b>Update Alert Destination Chat ID</b>\n\n"
                    "Send the numeric Telegram Chat ID (e.g. <code>-1001234567890</code> for a channel/group) "
                    "or tap <b>Use My Admin DM</b>:",
                    kb,
                )
                return

            if setting_action == "alert_chat_self":
                self._flow = None
                await self._db.update_bot_config(alert_chat_id=self._settings.admin_id)
                text, kb = await self._build_settings_view()
                await self._safe_edit(query, text, kb)
                return

            if setting_action == "default_min":
                self._flow = _AdminFlowState(mode="set_default_min")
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

            if setting_action == "test_alert":
                cfg = await self._db.get_bot_config()
                target_chat = cfg.alert_chat_id if cfg else self._settings.alert_chat_id
                try:
                    await self._app.bot.send_message(
                        chat_id=target_chat,
                        text=(
                            "🧪 <b>Liquidity Radar Test Alert</b>\n\n"
                            "✅ Your alert channel is properly connected and receiving messages."
                        ),
                        parse_mode=ParseMode.HTML,
                    )
                    status_note = f"✅ Test alert delivered to <code>{target_chat}</code>."
                except Exception as exc:
                    status_note = f"❌ Failed to send to <code>{target_chat}</code>: {esc(exc)}"
                text, kb = await self._build_settings_view()
                await self._safe_edit(query, f"{text}\n\n{status_note}", kb)
                return

    # -------------------------------------------------------------------------
    # Free-Text Input Handler for Active Admin Flows
    # -------------------------------------------------------------------------
    async def _on_text(self, update: Any, _context: ContextTypes.DEFAULT_TYPE) -> None:
        if await self._deny_if_not_admin(update):
            return

        if self._flow is None:
            return

        text = (update.effective_message.text or "").strip()

        if self._flow.mode == "add_addr":
            if not is_valid_evm_address(text):
                await update.effective_message.reply_text(
                    "❌ Invalid EVM address. Please send a valid 42-character hex address starting with <code>0x</code>.",
                    parse_mode=ParseMode.HTML,
                )
                return
            assert self._flow.chain is not None
            await self._start_add_threshold_step(update.effective_message, self._flow.chain, text)
            return

        if self._flow.mode == "add_threshold":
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
            await self._finalize_add_token(update.effective_message, val)
            return

        if self._flow.mode == "quick_addr":
            if not is_valid_evm_address(text):
                await update.effective_message.reply_text(
                    "❌ Invalid EVM address. Please send a valid <code>0x...</code> address.",
                    parse_mode=ParseMode.HTML,
                )
                return
            chain_key = self._flow.chain or "bsc"
            self._flow = None
            status_msg = await update.effective_message.reply_text(
                "⏳ Querying on-chain token metadata and DEX liquidity…"
            )
            snap = await self._monitor.fetch_live_liquidity_for_token(chain_key, text)
            chain = self._settings.chains[chain_key]
            report = format_single_liquidity_html(snap, chain.explorer_url, chain.dexscreener_chain)
            norm = normalize_address(text)
            self._last_quick_check = (chain_key, norm)
            kb = InlineKeyboardMarkup(
                [
                    [
                        InlineKeyboardButton(
                            "➕ Add This Token to Watchlist",
                            callback_data="quickadd:last",
                        )
                    ],
                    [
                        InlineKeyboardButton("🔎 Check Another", callback_data="menu:quick_check"),
                        InlineKeyboardButton("🏠 Main Menu", callback_data="menu:home"),
                    ],
                ]
            )
            await status_msg.edit_text(
                text=report,
                parse_mode=ParseMode.HTML,
                reply_markup=kb,
                disable_web_page_preview=True,
            )
            return

        if self._flow.mode == "edit_threshold" and self._flow.token_id is not None:
            try:
                val = float(text.replace("$", "").replace(",", "").strip())
                if val < 0:
                    raise ValueError("negative")
            except ValueError:
                await update.effective_message.reply_text(
                    "❌ Please enter a valid USD number (e.g. <code>500</code>).",
                    parse_mode=ParseMode.HTML,
                )
                return
            token_id = self._flow.token_id
            self._flow = None
            await self._db.update_watched_token(token_id, min_usd_threshold=val)
            detail_text, kb = await self._build_token_detail_view(token_id, 0)
            await update.effective_message.reply_text(
                text=f"✅ Threshold updated!\n\n{detail_text}",
                parse_mode=ParseMode.HTML,
                reply_markup=kb,
            )
            return

        if self._flow.mode == "set_alert_chat":
            try:
                chat_id = int(text)
            except ValueError:
                await update.effective_message.reply_text(
                    "❌ Chat ID must be an integer (e.g. <code>-1001234567890</code>).",
                    parse_mode=ParseMode.HTML,
                )
                return
            self._flow = None
            await self._db.update_bot_config(alert_chat_id=chat_id)
            settings_text, kb = await self._build_settings_view()
            await update.effective_message.reply_text(
                text=f"✅ Alert Chat ID updated!\n\n{settings_text}",
                parse_mode=ParseMode.HTML,
                reply_markup=kb,
            )
            return

        if self._flow.mode == "set_default_min":
            try:
                val = float(text.replace("$", "").replace(",", "").strip())
                if val < 0:
                    raise ValueError("negative")
            except ValueError:
                await update.effective_message.reply_text(
                    "❌ Please enter a valid non-negative USD value.",
                    parse_mode=ParseMode.HTML,
                )
                return
            self._flow = None
            await self._db.update_bot_config(default_min_usd=val)
            settings_text, kb = await self._build_settings_view()
            await update.effective_message.reply_text(
                text=f"✅ Global Default Min USD updated!\n\n{settings_text}",
                parse_mode=ParseMode.HTML,
                reply_markup=kb,
            )
            return

    async def _start_add_threshold_step(
        self,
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

        self._flow = _AdminFlowState(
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
        self, message: Any, min_usd_threshold: float, *, edit_msg: Optional[Any] = None
    ) -> None:
        assert self._flow is not None
        assert self._flow.chain is not None
        assert self._flow.token_address is not None
        assert self._flow.metadata is not None

        chain_key = self._flow.chain
        meta = self._flow.metadata
        best_pair = self._flow.discovered_pairs[0] if self._flow.discovered_pairs else None

        try:
            latest_block = await self._monitor.get_latest_block(chain_key)
        except Exception:
            latest_block = 0

        token = WatchedToken(
            chain=chain_key,
            token_address=self._flow.token_address,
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
        self._flow = None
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

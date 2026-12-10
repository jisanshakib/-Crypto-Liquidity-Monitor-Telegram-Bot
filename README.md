# Multi-Token Crypto Liquidity Monitor Telegram Bot

A production-grade, self-healing EVM liquidity radar and admin-controlled Telegram bot designed for 24/7 operation on **Railway** with direct **PostgreSQL / Supabase (`DATABASE_URL`)** persistence via `asyncpg` and an integrated `/health` HTTP telemetry endpoint.

---

## Architecture Overview

```
liquidity-radar-bot/
├── main.py                  # Orchestrator, signal handling, graceful startup/shutdown
├── bot/
│   ├── abis.py              # Minimal ERC-20, Uniswap V2 Factory/Pair, Chainlink ABIs & topic hashes
│   ├── config.py            # Typed settings, multi-chain EVM registry (BSC, Base, ETH, Arb, Polygon)
│   ├── models.py            # Shared dataclasses for DB rows, liquidity snapshots, and alerts
│   ├── logging_config.py    # Structured JSON (Railway) & console logging
│   ├── database.py          # Async PostgreSQL pool (asyncpg, PgBouncer/Supavisor-safe) & atomic deduplication
│   ├── price_engine.py      # Multi-source USD oracle (DefiLlama -> CoinGecko -> Chainlink -> stale cache)
│   ├── web3_monitor.py      # Multi-RPC failover pool, WebSocket eth_subscribe fast path, block poller & reserve fallback
│   ├── telegram_admin.py    # Admin-only inline control panel & HTML alert dispatcher
│   ├── watchdog.py          # Self-healing supervisor tracking heartbeats & auto-restarting stalled/failed workers
│   └── health_server.py     # Lightweight aiohttp HTTP server exposing GET /health on $PORT
├── supabase_schema.sql      # Idempotent PostgreSQL schema + indexes + triggers
├── requirements.txt         # Lean async Python dependencies (asyncpg, aiohttp, websockets, python-telegram-bot)
├── Dockerfile               # Python 3.12 slim production container
├── railway.json             # Railway build, start, and /health check config
├── Procfile                 # Process definition for Railway / PaaS
├── .env.example             # Full environment variable template
└── tests/
    └── test_core.py         # Automated unit & async integration test suite
```

### Key Production Features
- **Single Postgres Connection String (`DATABASE_URL`):** Connects directly via an `asyncpg` connection pool (`statement_cache_size=0` + TLS SSL) compatible with Supabase Transaction Pooler (Supavisor/PgBouncer port `6543`), Supabase Direct Postgres (`5432`), or Railway Postgres — no `SUPABASE_URL` or `SUPABASE_SERVICE_ROLE_KEY` required.
- **Dual-Path Real-Time Detection:** Primary WebSocket `eth_subscribe` log stream (`PairCreated` on DEX factories + `Mint` on active watched pairs) paired with an adaptive chunked `eth_getLogs` catch-up poller and a reserve-increase fallback detector.
- **Accurate USD Liquidity Valuation:** Decimal-safe on-chain reserve math with multi-provider USD pricing (DefiLlama → CoinGecko → on-chain Chainlink USD feeds → stale-cache fallback) and automatic stablecoin recognition.
- **Persistent Deduplication:** Atomic `INSERT ... ON CONFLICT (tx_hash, log_index) DO NOTHING RETURNING id` in `processed_events` with an in-memory LRU pre-filter so restarts or overlapping WS/polling events never send duplicate alerts.
- **Multi-RPC & WebSocket Failover:** Comma-separated RPC and WSS URLs per chain with automatic failover, exponential cooldown on HTTP 429 / timeouts / 5xx, and adaptive `eth_getLogs` chunk shrinking.
- **Self-Healing Watchdog:** Tracks monotonic heartbeats for every critical worker (`http_health_server`, `telegram_bot`, `ws_<chain>`, `poller_<chain>`), cancels stalled tasks, restarts failed tasks with exponential backoff + jitter, and persists status to `worker_heartbeats`.
- **Built-in Multi-Chain Asset Registry + Env Overrides:** Includes native assets (`BNB`, `ETH`, `POL`) and major stablecoins (`USDT`, `USDC`, `DAI`, `FDUSD`, `BUSD`, `USDbC`) per chain, plus custom tokens via `EXTRA_TOKENS_JSON` or per-chain `BSC_EXTRA_TOKENS` / `ETH_EXTRA_TOKENS` / `BASE_EXTRA_TOKENS` / `ARB_EXTRA_TOKENS` / `POLYGON_EXTRA_TOKENS`.
- **Target Wallet / Contract Monitoring & Priority Outgoing Alerts:** Track incoming token/native increases above preset (`$100`, `$500`, `$1,000`, `$2,000`) or custom USD thresholds, inspect **24h / 48h / 72h** incoming & outgoing transactions with totals, and send individual **Priority Outgoing Alerts** to all Admins (Owner + Sub-Admins) and all active opted-in Users.
- **Role Hierarchy (Owner / Admin / Public Users):**
  - **Owner (`ADMIN_ID`):** Full control over the bot, plus exclusive access to **👑 Manage Admins** (`bot_admins`) to add or revoke delegated Admins.
  - **Delegated Admins:** Full access to `/admin`, watchlist management, live liquidity checks, and alert settings, but strictly blocked from adding/removing Admins.
  - **Regular Users:** Can `/start` the bot to opt into instant DM inbox liquidity alerts (`bot_users`) and `/stop` (or toggle via inline button) anytime; admin commands remain strictly blocked.
- **Rate-Limited DM Broadcasts:** New qualifying liquidity alerts are deduplicated and broadcast concurrently with pacing to `alert_chat_id` and all active opted-in user DMs; blocked/unreachable DMs (`Forbidden`) are automatically deactivated without disrupting monitoring.

---

## 1. Database Setup (Supabase Postgres or Standard PostgreSQL)

1. Create a Supabase project at [supabase.com](https://supabase.com) (or provision a Railway PostgreSQL service).
2. Run [`supabase_schema.sql`](supabase_schema.sql) once in the **Supabase SQL Editor** (or via `psql "$DATABASE_URL" -f supabase_schema.sql`). This creates:
   - `watched_tokens`
   - `processed_events`
   - `bot_config`
   - `worker_heartbeats`
   - `bot_admins`
   - `bot_users`
   - `watched_wallets`
   - `wallet_events`
   - `chain_cursors`
3. Copy your **Postgres Connection String**:
   - In Supabase: click **Connect** (top toolbar) → **Transaction Pooler** (recommended for Railway IPv4 compatibility, port `6543`) or **Direct Connection** (port `5432`).
   - Example:
     ```
     postgresql://postgres.<project-ref>:<password>@aws-0-<region>.pooler.supabase.com:6543/postgres
     ```
   - Set it as `DATABASE_URL` (or `SUPABASE_DB_URL` as an accepted fallback). No `SUPABASE_URL` or `SUPABASE_SERVICE_ROLE_KEY` is needed.

---

## 2. Telegram Bot Setup

1. Message `@BotFather` on Telegram and run `/newbot` to obtain `TELEGRAM_BOT_TOKEN`.
2. Get your personal numeric Telegram User ID (`ADMIN_ID`) by messaging `@userinfobot`.
3. *(Optional)* To send alerts to a Telegram Channel or Group instead of your DM:
   - Add your bot as an administrator of the channel/group with permission to post messages.
   - Obtain the numeric chat ID (starts with `-100...`) and set `ALERT_CHAT_ID`, or update it anytime inside the bot via **⚙️ Bot & Alert Settings → 📢 Update Alert Chat ID**.

---

## 3. Deploying to Railway (24/7 Hosting)

1. Push this directory to a GitHub repository.
2. In [Railway](https://railway.app), click **New Project → Deploy from GitHub repo** and select the repo.
3. Railway automatically detects `railway.json` and `Dockerfile`.
4. Open the service **Variables** tab and set the required variables from `.env.example`:
   - `TELEGRAM_BOT_TOKEN`
   - `ADMIN_ID`
   - `ALERT_CHAT_ID` *(optional, defaults to `ADMIN_ID`)*
   - `DATABASE_URL` *(your Supabase Pooler/Direct Postgres URL — or `SUPABASE_DB_URL`)*
   - `ENABLED_CHAINS` *(e.g. `bsc,base,ethereum`)*
   - *(Recommended)* Dedicated RPC/WS endpoints (`BSC_RPC_URLS`, `BSC_WS_URLS`, `BASE_RPC_URLS`, `BASE_WS_URLS`, `ETH_RPC_URLS`, `ETH_WS_URLS`) from Alchemy, QuickNode, Ankr, or Chainstack for zero rate limiting.
5. Enable a public domain under **Settings → Networking → Generate Domain**.
6. Verify your live health endpoint:
   ```
   GET https://<your-railway-domain>/health
   ```
   Returns HTTP `200` with JSON telemetry (`status`, `uptime_seconds`, `database_ok`, `watchlist`, `workers`, `rpc_health`).
7. *(Optional)* Point an external uptime monitor (e.g., UptimeRobot, BetterStack, or cron-job.org) at `https://<your-railway-domain>/health` every 5 minutes to monitor uptime and keep the service awake.

---

## 4. Local Development & Testing

```bash
python -m venv .venv
# Windows: .venv\Scripts\activate  |  Linux/macOS: source .venv/bin/activate
pip install -r requirements.txt
cp .env.example .env
# Edit .env with TELEGRAM_BOT_TOKEN, ADMIN_ID, and DATABASE_URL

# Run automated tests
python -m unittest discover -s tests -v

# Start the bot locally
python main.py
```

---

## 5. Commands & Role Permissions

### Public User Commands (Everyone)
- `/start` — Subscribe to real-time DM liquidity alerts (opens the Admin Control Panel automatically if you are the Owner or a delegated Admin)
- `/stop` — Pause your personal DM liquidity notifications

### Admin & Owner Commands
- `/admin` — Open the interactive Admin Control Panel
  - **➕ Add Token:** Pick chain → paste contract address → auto-detect metadata & DEX pair (or watch for future `PairCreated`) → set custom minimum USD threshold
  - **📋 Manage Watchlist:** Paginated list, pause/resume per token, edit `min_usd_threshold`, live check, re-scan DEX pairs, or remove token
  - **📊 Live Liquidity (All):** Concurrent real-time liquidity summary across every tracked token
  - **🔎 Quick Live Check:** Instant live liquidity & reserve report for any contract address on any supported chain
  - **⚙️ Bot & Alert Settings:** View/update `alert_chat_id`, global `default_min_usd`, and send a test alert
  - **🩺 System Health:** Live Watchdog worker heartbeats, restart counters, uptime, subscriber stats, and Postgres DB status
  - **👑 Manage Admins *(Owner Only)*:** Add new Admins by Telegram User ID (with optional label) or revoke existing Admins
- `/live` — Shortcut to fetch live liquidity for all watchlist tokens
- `/health` — Shortcut to display live Watchdog telemetry

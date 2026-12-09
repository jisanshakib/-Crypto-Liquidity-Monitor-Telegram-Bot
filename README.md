# Multi-Token Crypto Liquidity Monitor Telegram Bot

A production-grade, self-healing EVM liquidity radar and admin-controlled Telegram bot designed for 24/7 operation on **Railway** with **Supabase** persistence and an integrated `/health` HTTP telemetry endpoint.

---

## Architecture Overview

```
liquidity-radar-bot/
├── main.py                  # Orchestrator, signal handling, graceful shutdown
├── bot/
│   ├── abis.py              # Minimal ERC-20, Uniswap V2 Factory/Pair, Chainlink ABIs & topic hashes
│   ├── config.py            # Typed settings, multi-chain EVM registry (BSC, Base, ETH, Arb, Polygon)
│   ├── models.py            # Shared dataclasses for DB rows, liquidity snapshots, and alerts
│   ├── logging_config.py    # Structured JSON (Railway) & console logging
│   ├── database.py          # Async Supabase PostgREST client with retry & atomic deduplication
│   ├── price_engine.py      # Multi-source USD oracle (DefiLlama -> CoinGecko -> Chainlink -> stale cache)
│   ├── web3_monitor.py      # Multi-RPC failover pool, WebSocket eth_subscribe fast path, block poller & reserve fallback
│   ├── telegram_admin.py    # Admin-only inline control panel & HTML alert dispatcher
│   ├── watchdog.py          # Self-healing supervisor tracking heartbeats & auto-restarting stalled/failed workers
│   └── health_server.py     # Lightweight aiohttp HTTP server exposing GET /health on $PORT
├── supabase_schema.sql      # Idempotent PostgreSQL schema + indexes + triggers
├── requirements.txt         # Lean, C-compiler-free async Python dependencies
├── Dockerfile               # Python 3.12 slim production container
├── railway.json             # Railway build, start, and /health check config
├── Procfile                 # Process definition for Railway / PaaS
├── .env.example             # Full environment variable template
└── tests/
    └── test_core.py         # Automated unit & async integration test suite
```

### Key Production Features
- **Dual-Path Real-Time Detection:** Primary WebSocket `eth_subscribe` log stream (`PairCreated` on DEX factories + `Mint` on active watched pairs) paired with an adaptive chunked `eth_getLogs` catch-up poller and a reserve-increase fallback detector.
- **Accurate USD Liquidity Valuation:** Decimal-safe on-chain reserve math with multi-provider USD pricing (DefiLlama → CoinGecko → on-chain Chainlink USD feeds → stale-cache fallback) and automatic stablecoin recognition.
- **Persistent Deduplication:** Unique `(tx_hash, log_index)` constraint in Supabase `processed_events` with an in-memory LRU pre-filter so restarts or overlapping WS/polling events never send duplicate alerts.
- **Multi-RPC & WebSocket Failover:** Comma-separated RPC and WSS URLs per chain with automatic failover, exponential cooldown on HTTP 429 / timeouts / 5xx, and adaptive `eth_getLogs` chunk shrinking.
- **Self-Healing Watchdog:** Tracks monotonic heartbeats for every critical worker (`http_health_server`, `telegram_bot`, `ws_<chain>`, `poller_<chain>`), cancels stalled tasks, restarts failed tasks with exponential backoff + jitter, and persists status to `worker_heartbeats`.
- **Admin-Only Control Panel:** Strictly gated to `ADMIN_ID` across all commands (`/start`, `/admin`, `/live`, `/health`), inline callbacks, and text prompts.

---

## 1. Supabase Setup

1. Create a free project at [supabase.com](https://supabase.com).
2. Open the **SQL Editor** in your Supabase dashboard.
3. Paste and run the entire contents of [`supabase_schema.sql`](supabase_schema.sql). This creates:
   - `watched_tokens`
   - `processed_events`
   - `bot_config`
   - `worker_heartbeats`
4. Navigate to **Project Settings → API** and copy:
   - **Project URL** (`SUPABASE_URL`)
   - **service_role secret key** (`SUPABASE_SERVICE_ROLE_KEY`)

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
   - `SUPABASE_URL`
   - `SUPABASE_SERVICE_ROLE_KEY`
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
# Edit .env with your credentials

# Run automated tests
python -m unittest discover -s tests -v

# Start the bot locally
python main.py
```

---

## 5. Admin Commands

- `/start` or `/admin` — Open the interactive Admin Control Panel
  - **➕ Add Token:** Pick chain → paste contract address → auto-detect metadata & DEX pair (or watch for future `PairCreated`) → set custom minimum USD threshold
  - **📋 Manage Watchlist:** Paginated list, pause/resume per token, edit `min_usd_threshold`, live check, re-scan DEX pairs, or remove token
  - **📊 Live Liquidity (All):** Concurrent real-time liquidity summary across every tracked token
  - **🔎 Quick Live Check:** Instant live liquidity & reserve report for any contract address on any supported chain
  - **⚙️ Bot & Alert Settings:** View/update `alert_chat_id`, global `default_min_usd`, and send a test alert
  - **🩺 System Health:** Live Watchdog worker heartbeats, restart counters, uptime, and Supabase status
- `/live` — Shortcut to fetch live liquidity for all watchlist tokens
- `/health` — Shortcut to display live Watchdog telemetry

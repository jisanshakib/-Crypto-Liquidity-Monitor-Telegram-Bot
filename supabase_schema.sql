-- =============================================================================
-- Multi-Token Crypto Liquidity Monitor Telegram Bot - Supabase PostgreSQL Schema
-- Run this script once in the Supabase SQL Editor (idempotent).
-- =============================================================================

-- 1. Watched Tokens Table
CREATE TABLE IF NOT EXISTS public.watched_tokens (
    id                  BIGSERIAL PRIMARY KEY,
    chain               TEXT NOT NULL,
    token_address       TEXT NOT NULL,
    symbol              TEXT NOT NULL DEFAULT 'UNKNOWN',
    name                TEXT NOT NULL DEFAULT 'Unknown Token',
    decimals            INTEGER NOT NULL DEFAULT 18,
    pair_address        TEXT,
    dex_name            TEXT,
    min_usd_threshold   DOUBLE PRECISION NOT NULL DEFAULT 1000.0,
    is_active           BOOLEAN NOT NULL DEFAULT TRUE,
    last_checked_block  BIGINT NOT NULL DEFAULT 0,
    created_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT uq_watched_tokens_chain_addr UNIQUE (chain, token_address)
);

CREATE INDEX IF NOT EXISTS idx_watched_tokens_active_chain
    ON public.watched_tokens (chain, is_active);

CREATE INDEX IF NOT EXISTS idx_watched_tokens_pair_address
    ON public.watched_tokens (chain, pair_address)
    WHERE pair_address IS NOT NULL;


-- 2. Processed Events Table (Persistent Deduplication)
CREATE TABLE IF NOT EXISTS public.processed_events (
    id                  BIGSERIAL PRIMARY KEY,
    tx_hash             TEXT NOT NULL,
    log_index           INTEGER NOT NULL,
    chain               TEXT NOT NULL,
    token_address       TEXT NOT NULL,
    pair_address        TEXT NOT NULL,
    added_native        DOUBLE PRECISION NOT NULL DEFAULT 0.0,
    added_usd           DOUBLE PRECISION NOT NULL DEFAULT 0.0,
    total_pool_usd      DOUBLE PRECISION NOT NULL DEFAULT 0.0,
    alert_sent          BOOLEAN NOT NULL DEFAULT FALSE,
    created_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT uq_processed_events_tx_log UNIQUE (tx_hash, log_index)
);

CREATE INDEX IF NOT EXISTS idx_processed_events_chain_created
    ON public.processed_events (chain, created_at DESC);

CREATE INDEX IF NOT EXISTS idx_processed_events_token
    ON public.processed_events (chain, token_address, created_at DESC);


-- 3. Bot Configuration Singleton Table
CREATE TABLE IF NOT EXISTS public.bot_config (
    id                              INTEGER PRIMARY KEY DEFAULT 1 CHECK (id = 1),
    admin_id                        BIGINT NOT NULL,
    alert_chat_id                   BIGINT NOT NULL,
    default_min_usd                 DOUBLE PRECISION NOT NULL DEFAULT 1000.0,
    priority_outgoing_enabled       BOOLEAN NOT NULL DEFAULT TRUE,
    priority_outgoing_min_usd       DOUBLE PRECISION NOT NULL DEFAULT 500.0,
    public_notifications_enabled    BOOLEAN NOT NULL DEFAULT TRUE,
    updated_at                      TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- Safe idempotent migration for existing deployments
ALTER TABLE public.bot_config
    ADD COLUMN IF NOT EXISTS priority_outgoing_enabled BOOLEAN NOT NULL DEFAULT TRUE;
ALTER TABLE public.bot_config
    ADD COLUMN IF NOT EXISTS priority_outgoing_min_usd DOUBLE PRECISION NOT NULL DEFAULT 500.0;
ALTER TABLE public.bot_config
    ADD COLUMN IF NOT EXISTS public_notifications_enabled BOOLEAN NOT NULL DEFAULT TRUE;


-- 4. Worker Heartbeats & Self-Healing Telemetry Table
CREATE TABLE IF NOT EXISTS public.worker_heartbeats (
    worker_name         TEXT PRIMARY KEY,
    status              TEXT NOT NULL DEFAULT 'starting',
    last_heartbeat      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    restart_count       INTEGER NOT NULL DEFAULT 0,
    last_error          TEXT
);


-- 5. Delegated Bot Admins Table (Managed Exclusively by Owner = ADMIN_ID)
CREATE TABLE IF NOT EXISTS public.bot_admins (
    user_id             BIGINT PRIMARY KEY,
    label               TEXT,
    added_by            BIGINT NOT NULL,
    created_at          TIMESTAMPTZ NOT NULL DEFAULT NOW()
);


-- 6. Public Opt-In Users Table (DM Inbox Liquidity Notifications)
CREATE TABLE IF NOT EXISTS public.bot_users (
    chat_id             BIGINT PRIMARY KEY,
    username            TEXT,
    first_name          TEXT,
    is_active           BOOLEAN NOT NULL DEFAULT TRUE,
    created_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at          TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_bot_users_active
    ON public.bot_users (is_active)
    WHERE is_active = TRUE;


-- 7. Watched Target Wallets / Contracts Table
CREATE TABLE IF NOT EXISTS public.watched_wallets (
    id                          BIGSERIAL PRIMARY KEY,
    chain                       TEXT NOT NULL,
    wallet_address              TEXT NOT NULL,
    label                       TEXT,
    target_tokens               JSONB NOT NULL DEFAULT '["ALL"]'::jsonb,
    min_usd_threshold           DOUBLE PRECISION NOT NULL DEFAULT 500.0,
    priority_outgoing_enabled   BOOLEAN NOT NULL DEFAULT TRUE,
    priority_outgoing_threshold DOUBLE PRECISION,
    is_active                   BOOLEAN NOT NULL DEFAULT TRUE,
    last_checked_block          BIGINT NOT NULL DEFAULT 0,
    created_at                  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at                  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT uq_watched_wallets_chain_addr UNIQUE (chain, wallet_address)
);

CREATE INDEX IF NOT EXISTS idx_watched_wallets_active_chain
    ON public.watched_wallets (chain, is_active);


-- 8. Deduplicated Wallet Inflow / Outflow Events Table
CREATE TABLE IF NOT EXISTS public.wallet_events (
    id                      BIGSERIAL PRIMARY KEY,
    event_key               TEXT NOT NULL UNIQUE,
    tx_hash                 TEXT NOT NULL,
    log_index               INTEGER NOT NULL DEFAULT 0,
    chain                   TEXT NOT NULL,
    wallet_address          TEXT NOT NULL,
    direction               TEXT NOT NULL,
    counterparty            TEXT,
    token_symbol            TEXT NOT NULL,
    token_address           TEXT,
    amount                  DOUBLE PRECISION NOT NULL DEFAULT 0.0,
    amount_usd              DOUBLE PRECISION NOT NULL DEFAULT 0.0,
    block_number            BIGINT NOT NULL DEFAULT 0,
    block_timestamp         TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    alert_sent              BOOLEAN NOT NULL DEFAULT FALSE,
    is_priority_outgoing    BOOLEAN NOT NULL DEFAULT FALSE,
    created_at              TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_wallet_events_wallet_ts
    ON public.wallet_events (chain, wallet_address, block_timestamp DESC);

CREATE INDEX IF NOT EXISTS idx_wallet_events_wallet_lower_ts
    ON public.wallet_events (chain, LOWER(wallet_address), block_timestamp DESC);

CREATE INDEX IF NOT EXISTS idx_wallet_events_block_ts
    ON public.wallet_events (block_timestamp);

CREATE INDEX IF NOT EXISTS idx_wallet_events_tx_log
    ON public.wallet_events (tx_hash, log_index);

CREATE INDEX IF NOT EXISTS idx_processed_events_created_at
    ON public.processed_events (created_at);


-- 8b. Smart Block Cursor / Checkpoint Table per Chain & Watcher Type
CREATE TABLE IF NOT EXISTS public.chain_cursors (
    chain           TEXT NOT NULL,
    watcher_type    TEXT NOT NULL,
    last_block      BIGINT NOT NULL DEFAULT 0,
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (chain, watcher_type)
);


-- 9. Automatic updated_at Trigger Function
CREATE OR REPLACE FUNCTION public.set_updated_at()
RETURNS TRIGGER AS $$
BEGIN
    NEW.updated_at = NOW();
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

DROP TRIGGER IF EXISTS trg_watched_tokens_updated_at ON public.watched_tokens;
CREATE TRIGGER trg_watched_tokens_updated_at
    BEFORE UPDATE ON public.watched_tokens
    FOR EACH ROW
    EXECUTE FUNCTION public.set_updated_at();

DROP TRIGGER IF EXISTS trg_bot_config_updated_at ON public.bot_config;
CREATE TRIGGER trg_bot_config_updated_at
    BEFORE UPDATE ON public.bot_config
    FOR EACH ROW
    EXECUTE FUNCTION public.set_updated_at();

DROP TRIGGER IF EXISTS trg_bot_users_updated_at ON public.bot_users;
CREATE TRIGGER trg_bot_users_updated_at
    BEFORE UPDATE ON public.bot_users
    FOR EACH ROW
    EXECUTE FUNCTION public.set_updated_at();

DROP TRIGGER IF EXISTS trg_watched_wallets_updated_at ON public.watched_wallets;
CREATE TRIGGER trg_watched_wallets_updated_at
    BEFORE UPDATE ON public.watched_wallets
    FOR EACH ROW
    EXECUTE FUNCTION public.set_updated_at();


-- 10. Row Level Security (Direct `postgres` user & Supabase `service_role` bypass RLS automatically)
ALTER TABLE public.watched_tokens ENABLE ROW LEVEL SECURITY;
ALTER TABLE public.processed_events ENABLE ROW LEVEL SECURITY;
ALTER TABLE public.bot_config ENABLE ROW LEVEL SECURITY;
ALTER TABLE public.worker_heartbeats ENABLE ROW LEVEL SECURITY;
ALTER TABLE public.bot_admins ENABLE ROW LEVEL SECURITY;
ALTER TABLE public.bot_users ENABLE ROW LEVEL SECURITY;
ALTER TABLE public.watched_wallets ENABLE ROW LEVEL SECURITY;
ALTER TABLE public.wallet_events ENABLE ROW LEVEL SECURITY;
ALTER TABLE public.chain_cursors ENABLE ROW LEVEL SECURITY;

-- Add service_role policies when running on Supabase (no-op on standard PostgreSQL)
DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'service_role') THEN
        IF NOT EXISTS (
            SELECT 1 FROM pg_policies WHERE tablename = 'watched_tokens' AND policyname = 'service_role_all_watched_tokens'
        ) THEN
            CREATE POLICY service_role_all_watched_tokens ON public.watched_tokens
                FOR ALL TO service_role USING (true) WITH CHECK (true);
        END IF;
        IF NOT EXISTS (
            SELECT 1 FROM pg_policies WHERE tablename = 'processed_events' AND policyname = 'service_role_all_processed_events'
        ) THEN
            CREATE POLICY service_role_all_processed_events ON public.processed_events
                FOR ALL TO service_role USING (true) WITH CHECK (true);
        END IF;
        IF NOT EXISTS (
            SELECT 1 FROM pg_policies WHERE tablename = 'bot_config' AND policyname = 'service_role_all_bot_config'
        ) THEN
            CREATE POLICY service_role_all_bot_config ON public.bot_config
                FOR ALL TO service_role USING (true) WITH CHECK (true);
        END IF;
        IF NOT EXISTS (
            SELECT 1 FROM pg_policies WHERE tablename = 'worker_heartbeats' AND policyname = 'service_role_all_worker_heartbeats'
        ) THEN
            CREATE POLICY service_role_all_worker_heartbeats ON public.worker_heartbeats
                FOR ALL TO service_role USING (true) WITH CHECK (true);
        END IF;
        IF NOT EXISTS (
            SELECT 1 FROM pg_policies WHERE tablename = 'bot_admins' AND policyname = 'service_role_all_bot_admins'
        ) THEN
            CREATE POLICY service_role_all_bot_admins ON public.bot_admins
                FOR ALL TO service_role USING (true) WITH CHECK (true);
        END IF;
        IF NOT EXISTS (
            SELECT 1 FROM pg_policies WHERE tablename = 'bot_users' AND policyname = 'service_role_all_bot_users'
        ) THEN
            CREATE POLICY service_role_all_bot_users ON public.bot_users
                FOR ALL TO service_role USING (true) WITH CHECK (true);
        END IF;
        IF NOT EXISTS (
            SELECT 1 FROM pg_policies WHERE tablename = 'watched_wallets' AND policyname = 'service_role_all_watched_wallets'
        ) THEN
            CREATE POLICY service_role_all_watched_wallets ON public.watched_wallets
                FOR ALL TO service_role USING (true) WITH CHECK (true);
        END IF;
        IF NOT EXISTS (
            SELECT 1 FROM pg_policies WHERE tablename = 'wallet_events' AND policyname = 'service_role_all_wallet_events'
        ) THEN
            CREATE POLICY service_role_all_wallet_events ON public.wallet_events
                FOR ALL TO service_role USING (true) WITH CHECK (true);
        END IF;
        IF NOT EXISTS (
            SELECT 1 FROM pg_policies WHERE tablename = 'chain_cursors' AND policyname = 'service_role_all_chain_cursors'
        ) THEN
            CREATE POLICY service_role_all_chain_cursors ON public.chain_cursors
                FOR ALL TO service_role USING (true) WITH CHECK (true);
        END IF;
    END IF;
END $$;


-- =============================================================================
-- 11. Isolated nFXCF (Plume FALX Structured Credit Facility) Tables
-- =============================================================================
CREATE TABLE IF NOT EXISTS public.nfxcf_mint_events (
    event_key           TEXT PRIMARY KEY,
    tx_hash             TEXT NOT NULL,
    log_index           INTEGER NOT NULL,
    block_number        BIGINT NOT NULL,
    block_timestamp     TIMESTAMPTZ NOT NULL,
    recipient           TEXT NOT NULL,
    amount_raw          NUMERIC(78, 0) NOT NULL,
    amount_nfxcf        DOUBLE PRECISION NOT NULL,
    created_at          TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_nfxcf_mint_events_recipient
    ON public.nfxcf_mint_events (recipient);

CREATE INDEX IF NOT EXISTS idx_nfxcf_mint_events_block
    ON public.nfxcf_mint_events (block_number);

CREATE INDEX IF NOT EXISTS idx_nfxcf_mint_events_ts
    ON public.nfxcf_mint_events (block_timestamp DESC);

CREATE TABLE IF NOT EXISTS public.nfxcf_state (
    id                      INTEGER PRIMARY KEY DEFAULT 1 CHECK (id = 1),
    last_scanned_block      BIGINT NOT NULL DEFAULT 26531541,
    end_block               BIGINT,
    last_milestone_alerted  INTEGER NOT NULL DEFAULT 0,
    last_daily_summary_date TEXT,
    final_report_sent       BOOLEAN NOT NULL DEFAULT FALSE,
    updated_at              TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

ALTER TABLE public.nfxcf_mint_events ENABLE ROW LEVEL SECURITY;
ALTER TABLE public.nfxcf_state ENABLE ROW LEVEL SECURITY;

DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'service_role') THEN
        IF NOT EXISTS (
            SELECT 1 FROM pg_policies WHERE tablename = 'nfxcf_mint_events' AND policyname = 'service_role_all_nfxcf_mint_events'
        ) THEN
            CREATE POLICY service_role_all_nfxcf_mint_events ON public.nfxcf_mint_events
                FOR ALL TO service_role USING (true) WITH CHECK (true);
        END IF;
        IF NOT EXISTS (
            SELECT 1 FROM pg_policies WHERE tablename = 'nfxcf_state' AND policyname = 'service_role_all_nfxcf_state'
        ) THEN
            CREATE POLICY service_role_all_nfxcf_state ON public.nfxcf_state
                FOR ALL TO service_role USING (true) WITH CHECK (true);
        END IF;
    END IF;
END $$;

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
    id                  INTEGER PRIMARY KEY DEFAULT 1 CHECK (id = 1),
    admin_id            BIGINT NOT NULL,
    alert_chat_id       BIGINT NOT NULL,
    default_min_usd     DOUBLE PRECISION NOT NULL DEFAULT 1000.0,
    updated_at          TIMESTAMPTZ NOT NULL DEFAULT NOW()
);


-- 4. Worker Heartbeats & Self-Healing Telemetry Table
CREATE TABLE IF NOT EXISTS public.worker_heartbeats (
    worker_name         TEXT PRIMARY KEY,
    status              TEXT NOT NULL DEFAULT 'starting',
    last_heartbeat      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    restart_count       INTEGER NOT NULL DEFAULT 0,
    last_error          TEXT
);


-- 5. Automatic updated_at Trigger Function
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


-- 6. Row Level Security (Direct `postgres` user & Supabase `service_role` bypass RLS automatically)
ALTER TABLE public.watched_tokens ENABLE ROW LEVEL SECURITY;
ALTER TABLE public.processed_events ENABLE ROW LEVEL SECURITY;
ALTER TABLE public.bot_config ENABLE ROW LEVEL SECURITY;
ALTER TABLE public.worker_heartbeats ENABLE ROW LEVEL SECURITY;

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
    END IF;
END $$;

import os
from contextlib import contextmanager

import psycopg
from psycopg.rows import dict_row

DATABASE_URL = os.getenv("DATABASE_URL", "postgresql://bubble:bubble@localhost:5432/bubble_tracker")


@contextmanager
def get_conn():
    conn = psycopg.connect(DATABASE_URL)
    try:
        yield conn
    finally:
        conn.close()


def init_tables():
    statements = [
        """
        CREATE TABLE IF NOT EXISTS source_collection_schedule (
            name TEXT PRIMARY KEY, last_attempt_at TIMESTAMPTZ NOT NULL,
            last_success_at TIMESTAMPTZ, next_attempt_at TIMESTAMPTZ NOT NULL, error TEXT
        )
        """,
        """
        CREATE TABLE IF NOT EXISTS market_observations (
            metric TEXT NOT NULL, observed_date DATE NOT NULL,
            value DOUBLE PRECISION NOT NULL, fetched_at TIMESTAMPTZ NOT NULL,
            source TEXT NOT NULL, source_url TEXT NOT NULL,
            PRIMARY KEY (metric, observed_date)
        )
        """,
        """
        CREATE TABLE IF NOT EXISTS market_feed_status (
            feed TEXT PRIMARY KEY, attempted_at TIMESTAMPTZ NOT NULL,
            succeeded_at TIMESTAMPTZ, latest_date DATE, error TEXT
        )
        """,
        """
        CREATE TABLE IF NOT EXISTS market_assessments (
            kind TEXT NOT NULL, date DATE NOT NULL, raw_state TEXT NOT NULL,
            payload JSONB NOT NULL, evaluated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            PRIMARY KEY (kind, date)
        )
        """,
        """
        CREATE TABLE IF NOT EXISTS market_risk_state (
            kind TEXT PRIMARY KEY, active BOOLEAN NOT NULL DEFAULT FALSE,
            changed_on DATE NOT NULL
        )
        """,
        """
        CREATE TABLE IF NOT EXISTS market_alert_outbox (
            id BIGSERIAL PRIMARY KEY, event_key TEXT UNIQUE NOT NULL,
            kind TEXT NOT NULL, date DATE NOT NULL, subject TEXT NOT NULL, body TEXT NOT NULL,
            active BOOLEAN NOT NULL,
            status TEXT NOT NULL DEFAULT 'pending', attempts INTEGER NOT NULL DEFAULT 0,
            claimed_at TIMESTAMPTZ, sent_at TIMESTAMPTZ, next_attempt_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            message_id TEXT, error TEXT
        )
        """,
        """
        CREATE TABLE IF NOT EXISTS market_worker_status (
            id INTEGER PRIMARY KEY CHECK (id = 1), checked_at TIMESTAMPTZ NOT NULL,
            notifications_enabled BOOLEAN NOT NULL
        )
        """,
        """
        CREATE TABLE IF NOT EXISTS portfolio_state (
            id INTEGER PRIMARY KEY CHECK (id = 1),
            payload JSONB NOT NULL,
            revision INTEGER NOT NULL,
            updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
        )
        """,
        """
        CREATE TABLE IF NOT EXISTS track_deviation (
            date DATE PRIMARY KEY,
            price DOUBLE PRECISION,
            sma_200 DOUBLE PRECISION,
            deviation_pct DOUBLE PRECISION
        )
        """,
        """
        CREATE TABLE IF NOT EXISTS track_liquidity (
            date DATE PRIMARY KEY,
            rrp_billions DOUBLE PRECISION,
            tga_billions DOUBLE PRECISION
        )
        """,
        """
        CREATE TABLE IF NOT EXISTS track_sentiment (
            date DATE PRIMARY KEY,
            fear_greed_score DOUBLE PRECISION,
            rating TEXT
        )
        """,
        """
        CREATE TABLE IF NOT EXISTS track_ipo_heat (
            date DATE PRIMARY KEY,
            ipo_etf_price DOUBLE PRECISION,
            vol_heat_ratio DOUBLE PRECISION
        )
        """,
        """
        CREATE TABLE IF NOT EXISTS track_valuation (
            date DATE PRIMARY KEY,
            spy_pe DOUBLE PRECISION,
            qqq_pe DOUBLE PRECISION,
            spy_pe_deviation_pct DOUBLE PRECISION
        )
        """,
        """
        CREATE TABLE IF NOT EXISTS track_volatility (
            date DATE PRIMARY KEY,
            vix_level DOUBLE PRECISION,
            vix_sma_20 DOUBLE PRECISION
        )
        """,
        """
        CREATE TABLE IF NOT EXISTS track_credit (
            date DATE PRIMARY KEY,
            hy_spread_pct DOUBLE PRECISION
        )
        """,
        """
        CREATE TABLE IF NOT EXISTS track_concentration (
            date DATE PRIMARY KEY,
            smh_spy_ratio DOUBLE PRECISION,
            smh_spy_dev_pct DOUBLE PRECISION,
            qqq_qqqe_ratio DOUBLE PRECISION,
            qqq_qqqe_dev_pct DOUBLE PRECISION
        )
        """,
        """
        CREATE TABLE IF NOT EXISTS track_term_structure (
            date DATE PRIMARY KEY,
            vix_1m DOUBLE PRECISION,
            vix_3m DOUBLE PRECISION,
            vix_ratio DOUBLE PRECISION
        )
        """,
        """
        CREATE TABLE IF NOT EXISTS track_margin_debt (
            date DATE PRIMARY KEY,
            debit_balances_billions DOUBLE PRECISION,
            yoy_growth_pct DOUBLE PRECISION
        )
        """,
        """
        CREATE TABLE IF NOT EXISTS track_put_call (
            date DATE PRIMARY KEY,
            total_pc_ratio DOUBLE PRECISION,
            equity_pc_ratio DOUBLE PRECISION
        )
        """,
        """
        CREATE TABLE IF NOT EXISTS track_hot_sector (
            date DATE PRIMARY KEY,
            sector TEXT,
            dev_pct DOUBLE PRECISION
        )
        """,
        """
        ALTER TABLE track_ipo_heat ADD COLUMN IF NOT EXISTS ipo_rel_dev_pct DOUBLE PRECISION
        """,
        """
        CREATE TABLE IF NOT EXISTS track_fundamentals (
            date DATE PRIMARY KEY,
            erp_pct DOUBLE PRECISION,
            multiple_expansion_pct DOUBLE PRECISION,
            cape DOUBLE PRECISION,
            cape_percentile DOUBLE PRECISION,
            margins_pct DOUBLE PRECISION,
            credit_gap_pct DOUBLE PRECISION
        )
        """,
        # Native-cadence (monthly/quarterly) history for the slow fundamental
        # metrics, so their charts show real steps instead of one flat daily line.
        """
        CREATE TABLE IF NOT EXISTS track_metric_history (
            metric TEXT,
            date DATE,
            value DOUBLE PRECISION,
            PRIMARY KEY (metric, date)
        )
        """,
        """
        CREATE TABLE IF NOT EXISTS track_crypto (
            date DATE NOT NULL,
            asset TEXT NOT NULL,
            close DOUBLE PRECISION,
            ma_value DOUBLE PRECISION,
            ma_n INTEGER,
            deviation_pct DOUBLE PRECISION,
            vol_20_pct DOUBLE PRECISION,
            regime TEXT,
            overlay_weight_pct DOUBLE PRECISION,
            PRIMARY KEY (date, asset)
        )
        """,
        # 2026-08-22: the MA length is now per-asset (BTC 120, ETH 130), so the
        # hardcoded ma_120 column name became a lie. Rename it and record which
        # length produced each row — a column called ma_120 holding a 130-day MA
        # is exactly the sort of thing that hides a mis-parameterized signal.
        """
        DO $$
        BEGIN
            IF EXISTS (SELECT 1 FROM information_schema.columns
                       WHERE table_name = 'track_crypto' AND column_name = 'ma_120')
            THEN
                ALTER TABLE track_crypto RENAME COLUMN ma_120 TO ma_value;
            END IF;
        END $$
        """,
        """
        ALTER TABLE track_crypto ADD COLUMN IF NOT EXISTS ma_value DOUBLE PRECISION
        """,
        """
        ALTER TABLE track_crypto ADD COLUMN IF NOT EXISTS ma_n INTEGER
        """,
        # Ledger of regime crossings we have already emailed about. The worker
        # re-upserts ~13 months of crypto rows every 30 minutes, so without this
        # every run would re-send the same alerts. PK (asset, date) makes the
        # claim atomic: INSERT .. ON CONFLICT DO NOTHING wins exactly once.
        # `seeded` marks crossings recorded WITHOUT sending — used on first
        # install so historical crossings don't all fire at once.
        """
        CREATE TABLE IF NOT EXISTS crypto_signal_alerts (
            asset TEXT NOT NULL,
            date DATE NOT NULL,
            regime TEXT,
            notified_at TIMESTAMPTZ DEFAULT NOW(),
            seeded BOOLEAN DEFAULT FALSE,
            PRIMARY KEY (asset, date)
        )
        """,
    ]

    with get_conn() as conn:
        with conn.cursor() as cur:
            # API and worker may start together during a release.
            cur.execute("SELECT pg_advisory_xact_lock(824616)")
            for statement in statements:
                cur.execute(statement)
        conn.commit()


def fetch_all(query: str, params: tuple = ()) -> list[dict]:
    with get_conn() as conn:
        with conn.cursor(row_factory=dict_row) as cur:
            cur.execute(query, params)
            return cur.fetchall()


def fetch_one(query: str, params: tuple = ()) -> dict | None:
    with get_conn() as conn:
        with conn.cursor(row_factory=dict_row) as cur:
            cur.execute(query, params)
            return cur.fetchone()

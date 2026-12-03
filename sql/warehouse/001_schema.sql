-- Warehouse objects for the CRM pipeline. Idempotent: safe to run on every pipeline start.
-- Postgres 16 standing in for Snowflake; see LEARNING.md (Phase 4) for the differences.
-- ALL DATA IS SYNTHETIC.

CREATE SCHEMA IF NOT EXISTS staging;   -- per-run landing table, wiped each run
CREATE SCHEMA IF NOT EXISTS core;      -- the deduplicated, current-state table
CREATE SCHEMA IF NOT EXISTS ops;       -- pipeline bookkeeping: watermark, run log

-- Staging: one run's validated rows, exactly as they came out of the contract.
-- No primary key on purpose: a batch may contain the same record twice; MERGE dedupes.
CREATE TABLE IF NOT EXISTS staging.customer_interactions (
    record_id                TEXT        NOT NULL,
    customer_id              TEXT        NOT NULL,
    customer_phone           TEXT        NOT NULL,
    channel                  TEXT        NOT NULL,
    agent_id                 TEXT        NOT NULL,
    region                   TEXT        NOT NULL,
    message_length           INTEGER     NOT NULL,
    num_links                INTEGER     NOT NULL,
    contains_payment_request BOOLEAN     NOT NULL,
    account_age_days         INTEGER     NOT NULL,
    reported_by_customer     BOOLEAN     NOT NULL,
    is_scam                  BOOLEAN     NOT NULL,
    created_at               TIMESTAMPTZ NOT NULL,
    updated_at               TIMESTAMPTZ NOT NULL,
    _run_id                  TEXT        NOT NULL
);

-- Target: one row per record_id, always its newest known version.
CREATE TABLE IF NOT EXISTS core.customer_interactions (
    record_id                TEXT        PRIMARY KEY,
    customer_id              TEXT        NOT NULL,
    customer_phone           TEXT        NOT NULL,
    channel                  TEXT        NOT NULL,
    agent_id                 TEXT        NOT NULL,
    region                   TEXT        NOT NULL,
    message_length           INTEGER     NOT NULL,
    num_links                INTEGER     NOT NULL,
    contains_payment_request BOOLEAN     NOT NULL,
    account_age_days         INTEGER     NOT NULL,
    reported_by_customer     BOOLEAN     NOT NULL,
    is_scam                  BOOLEAN     NOT NULL,
    created_at               TIMESTAMPTZ NOT NULL,
    updated_at               TIMESTAMPTZ NOT NULL,
    _first_loaded_at         TIMESTAMPTZ NOT NULL,
    _last_loaded_at          TIMESTAMPTZ NOT NULL,
    _last_run_id             TEXT        NOT NULL
);
CREATE INDEX IF NOT EXISTS ix_core_ci_updated_at ON core.customer_interactions (updated_at);

-- First seen: the EARLIEST version of each record this warehouse ever received, for the fields
-- that change after first contact. core.customer_interactions keeps only the newest version,
-- which is right for reporting and wrong for training a model: a model scoring a new
-- interaction only sees it as it was then (see scam_model/features.py, LEARNING.md Phase 9).
-- Written in the same transaction as the MERGE. A later version never overwrites it; an
-- EARLIER one does (a reprocess or backfill of an older hour arriving after a newer one).
CREATE TABLE IF NOT EXISTS core.interaction_first_seen (
    record_id                TEXT        PRIMARY KEY,
    version_updated_at       TIMESTAMPTZ NOT NULL,   -- updated_at of the version captured
    message_length           INTEGER     NOT NULL,
    reported_by_customer     BOOLEAN     NOT NULL,
    is_scam                  BOOLEAN     NOT NULL,   -- the label as first seen (it can change)
    captured_at              TIMESTAMPTZ NOT NULL,   -- when we wrote it (the load, not the CRM)
    _run_id                  TEXT        NOT NULL
);

-- Watermark: the newest updated_at that has been durably loaded, per source.
CREATE TABLE IF NOT EXISTS ops.pipeline_state (
    source          TEXT        PRIMARY KEY,
    watermark       TIMESTAMPTZ NOT NULL,
    last_run_id     TEXT        NOT NULL,
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- One row per run attempt: what happened, for debugging and monitoring (Phase 7).
CREATE TABLE IF NOT EXISTS ops.load_runs (
    run_id            TEXT        PRIMARY KEY,
    source            TEXT        NOT NULL,
    mode              TEXT        NOT NULL,          -- incremental | reprocess | full_reload
    logical_hour      TIMESTAMPTZ,
    window_start      TIMESTAMPTZ,
    window_end        TIMESTAMPTZ,
    status            TEXT        NOT NULL,          -- running | success | failed
    rows_extracted    INTEGER,
    rows_valid        INTEGER,
    rows_quarantined  INTEGER,
    rows_inserted     INTEGER,
    rows_updated      INTEGER,
    rows_unchanged    INTEGER,
    batch_duplicates  INTEGER,
    watermark_before  TIMESTAMPTZ,
    watermark_after   TIMESTAMPTZ,
    started_at        TIMESTAMPTZ NOT NULL DEFAULT now(),
    finished_at       TIMESTAMPTZ,
    error             TEXT
);

-- One row per check per run (Phase 7). Re-running a run's checks replaces its rows.
CREATE TABLE IF NOT EXISTS ops.dq_results (
    run_id        TEXT        NOT NULL,
    logical_hour  TIMESTAMPTZ,
    check_name    TEXT        NOT NULL,
    severity      TEXT        NOT NULL CHECK (severity IN ('error', 'warn')),
    passed        BOOLEAN     NOT NULL,
    observed      DOUBLE PRECISION,
    threshold     TEXT,
    detail        TEXT,
    checked_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (run_id, check_name)
);

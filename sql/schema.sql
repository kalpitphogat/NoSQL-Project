-- Relational reporting schema (PostgreSQL).
-- One result table per query; every result row carries pipeline_name, run_id, batch_id, executed_at.

CREATE TABLE IF NOT EXISTS runs (
    run_id            SERIAL PRIMARY KEY,
    pipeline_name     TEXT        NOT NULL CHECK (pipeline_name IN ('pig','mapreduce','mongodb','hive')),
    batch_size        BIGINT      NOT NULL,
    input_files       TEXT        NOT NULL,
    status            TEXT        NOT NULL DEFAULT 'running',   -- running | success | failed
    started_at        TIMESTAMPTZ,            -- moment the tool starts reading the input
    finished_at       TIMESTAMPTZ,            -- moment the results are committed to this database
    runtime_seconds   NUMERIC(12,3),
    total_records     BIGINT,                 -- all input records, malformed ones included
    malformed_records BIGINT,
    num_batches       INTEGER,                -- number of non-empty batches
    avg_batch_size    NUMERIC(14,2),          -- total_records / num_batches
    error_message     TEXT
);

-- one row per batch of input records (batch_id starts at 1 and increases by 1)
CREATE TABLE IF NOT EXISTS batches (
    run_id            INTEGER     NOT NULL REFERENCES runs(run_id) ON DELETE CASCADE,
    batch_id          INTEGER     NOT NULL,
    pipeline_name     TEXT        NOT NULL,
    records_in_batch  BIGINT      NOT NULL,   -- the actual batch size of this batch
    malformed_records BIGINT      NOT NULL,
    seconds           NUMERIC(12,3) NOT NULL, -- time to ingest + parse this batch in the engine
    executed_at       TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (run_id, batch_id)
);

-- one row per query of a run
CREATE TABLE IF NOT EXISTS query_runs (
    run_id            INTEGER     NOT NULL REFERENCES runs(run_id) ON DELETE CASCADE,
    query_name        TEXT        NOT NULL,
    pipeline_name     TEXT        NOT NULL,
    runtime_seconds   NUMERIC(12,3) NOT NULL,
    row_count         INTEGER     NOT NULL,
    executed_at       TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (run_id, query_name)
);

-- batch_id on a result row = the last batch included in the aggregate.  Q2 and Q3 need distinct
-- counts and a global top-20, which only exist once every batch has been processed, so results
-- are written once per run, after the final batch.
CREATE TABLE IF NOT EXISTS q1_daily_traffic (
    run_id            INTEGER     NOT NULL REFERENCES runs(run_id) ON DELETE CASCADE,
    pipeline_name     TEXT        NOT NULL,
    batch_id          INTEGER     NOT NULL,
    executed_at       TIMESTAMPTZ NOT NULL,
    log_date          DATE        NOT NULL,
    status_code       INTEGER     NOT NULL,
    request_count     BIGINT      NOT NULL,
    total_bytes       BIGINT      NOT NULL,
    PRIMARY KEY (run_id, log_date, status_code)
);

CREATE TABLE IF NOT EXISTS q2_top_resources (
    run_id              INTEGER     NOT NULL REFERENCES runs(run_id) ON DELETE CASCADE,
    pipeline_name       TEXT        NOT NULL,
    batch_id            INTEGER     NOT NULL,
    executed_at         TIMESTAMPTZ NOT NULL,
    resource_path       TEXT        NOT NULL,
    request_count       BIGINT      NOT NULL,
    total_bytes         BIGINT      NOT NULL,
    distinct_host_count BIGINT      NOT NULL,
    PRIMARY KEY (run_id, resource_path)
);

CREATE TABLE IF NOT EXISTS q3_hourly_errors (
    run_id               INTEGER     NOT NULL REFERENCES runs(run_id) ON DELETE CASCADE,
    pipeline_name        TEXT        NOT NULL,
    batch_id             INTEGER     NOT NULL,
    executed_at          TIMESTAMPTZ NOT NULL,
    log_date             DATE        NOT NULL,
    log_hour             INTEGER     NOT NULL CHECK (log_hour BETWEEN 0 AND 23),
    error_request_count  BIGINT      NOT NULL,
    total_request_count  BIGINT      NOT NULL,
    error_rate           NUMERIC(8,6) NOT NULL,
    distinct_error_hosts BIGINT      NOT NULL,
    PRIMARY KEY (run_id, log_date, log_hour)
);

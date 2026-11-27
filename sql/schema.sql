-- Relational reporting schema (PostgreSQL).
-- Re-runnable and non-destructive: CREATE ... IF NOT EXISTS for new databases, ALTER ... IF NOT
-- EXISTS for databases created by an older version of the tool.  Old runs are kept.
-- Every result row carries pipeline_name, run_id, batch_id, executed_at.

CREATE TABLE IF NOT EXISTS runs (
    run_id            SERIAL PRIMARY KEY,
    pipeline_name     TEXT        NOT NULL CHECK (pipeline_name IN ('pig','mapreduce','mongodb','hive')),
    batch_size        BIGINT      NOT NULL CHECK (batch_size > 0),
    input_files       TEXT        NOT NULL,
    status            TEXT        NOT NULL DEFAULT 'running',
    started_at        TIMESTAMPTZ,            -- moment the tool starts reading the input
    finished_at       TIMESTAMPTZ,            -- moment the results are committed to this database
    runtime_seconds   NUMERIC(12,3),
    total_records     BIGINT,                 -- all input records, malformed ones included
    malformed_records BIGINT,
    num_batches       INTEGER,                -- number of non-empty batches
    avg_batch_size    NUMERIC(14,2),          -- total_records / num_batches
    error_message     TEXT
);

-- columns added after the first version (new databases get them here as well)
ALTER TABLE runs ADD COLUMN IF NOT EXISTS experiment_id      TEXT;
ALTER TABLE runs ADD COLUMN IF NOT EXISTS repeat_no          INTEGER;
ALTER TABLE runs ADD COLUMN IF NOT EXISTS mode               TEXT NOT NULL DEFAULT 'cold';
ALTER TABLE runs ADD COLUMN IF NOT EXISTS scope              TEXT NOT NULL DEFAULT 'global';
ALTER TABLE runs ADD COLUMN IF NOT EXISTS manifest_id        INTEGER;
ALTER TABLE runs ADD COLUMN IF NOT EXISTS snapshot_id        INTEGER;
ALTER TABLE runs ADD COLUMN IF NOT EXISTS parser_version     TEXT;
ALTER TABLE runs ADD COLUMN IF NOT EXISTS git_sha            TEXT;
ALTER TABLE runs ADD COLUMN IF NOT EXISTS environment        JSONB;
ALTER TABLE runs ADD COLUMN IF NOT EXISTS valid_records      BIGINT;
ALTER TABLE runs ADD COLUMN IF NOT EXISTS parser_invocations BIGINT;   -- records passed through the parser in this run
ALTER TABLE runs ADD COLUMN IF NOT EXISTS raw_bytes_read     BIGINT;   -- bytes of raw input staged in this run
ALTER TABLE runs ADD COLUMN IF NOT EXISTS setup_seconds      NUMERIC(12,3);  -- empty-store setup, not in runtime
ALTER TABLE runs ADD COLUMN IF NOT EXISTS read_seconds       NUMERIC(12,3);  -- reading + batching the input
ALTER TABLE runs ADD COLUMN IF NOT EXISTS transfer_seconds   NUMERIC(12,3);  -- moving batches into the engine
ALTER TABLE runs ADD COLUMN IF NOT EXISTS parse_seconds      NUMERIC(12,3);  -- parsing inside the engine
ALTER TABLE runs ADD COLUMN IF NOT EXISTS load_seconds       NUMERIC(12,3);  -- PostgreSQL load + commit

-- the status values: 'loaded' = results committed, final status update still pending
-- (python -m logetl recover completes such runs)
DO $$ BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'runs_status_check') THEN
        ALTER TABLE runs ADD CONSTRAINT runs_status_check
            CHECK (status IN ('running','loaded','success','failed'));
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'runs_mode_check') THEN
        ALTER TABLE runs ADD CONSTRAINT runs_mode_check CHECK (mode IN ('cold','warm'));
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'runs_scope_check') THEN
        ALTER TABLE runs ADD CONSTRAINT runs_scope_check CHECK (scope IN ('global','both'));
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'runs_counts_check') THEN
        ALTER TABLE runs ADD CONSTRAINT runs_counts_check CHECK (
            malformed_records >= 0 AND total_records >= malformed_records
            AND (valid_records IS NULL OR valid_records = total_records - malformed_records));
    END IF;
END $$;

-- ordered fingerprint of the input files (SHA-256 of every file and of the ordered list)
CREATE TABLE IF NOT EXISTS dataset_manifests (
    manifest_id   SERIAL PRIMARY KEY,
    manifest_sha  TEXT NOT NULL UNIQUE,
    files         JSONB NOT NULL,             -- [{name, size, sha256, records}, ...] in input order
    total_records BIGINT NOT NULL,
    created_at    TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- persistent parsed snapshots that warm runs reopen (one per engine, input manifest, parser
-- version and batch size); the snapshot itself lives inside the engine
CREATE TABLE IF NOT EXISTS snapshots (
    snapshot_id       SERIAL PRIMARY KEY,
    pipeline_name     TEXT NOT NULL CHECK (pipeline_name IN ('pig','mapreduce','mongodb','hive')),
    snapshot_key      TEXT NOT NULL,
    manifest_id       INTEGER NOT NULL REFERENCES dataset_manifests(manifest_id),
    parser_version    TEXT NOT NULL,
    batch_size        BIGINT NOT NULL CHECK (batch_size > 0),
    status            TEXT NOT NULL CHECK (status IN ('building','complete')),
    total_records     BIGINT,
    malformed_records BIGINT,
    num_batches       INTEGER,
    batch_stats       JSONB,                  -- [[batch_id, records, malformed], ...]
    location          TEXT,
    built_by_run      INTEGER,
    created_at        TIMESTAMPTZ NOT NULL DEFAULT now(),
    completed_at      TIMESTAMPTZ,
    UNIQUE (pipeline_name, snapshot_key)
);

-- one row per batch of input records (batch_id starts at 1 and increases by 1)
CREATE TABLE IF NOT EXISTS batches (
    run_id            INTEGER     NOT NULL REFERENCES runs(run_id) ON DELETE CASCADE,
    batch_id          INTEGER     NOT NULL,
    pipeline_name     TEXT        NOT NULL,
    records_in_batch  BIGINT      NOT NULL CHECK (records_in_batch > 0),   -- the actual batch size
    malformed_records BIGINT      NOT NULL CHECK (malformed_records >= 0),
    seconds           NUMERIC(12,3) NOT NULL,
    executed_at       TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (run_id, batch_id)
);
ALTER TABLE batches ALTER COLUMN seconds DROP NOT NULL;      -- NULL: reused from a snapshot, not parsed in this run
ALTER TABLE batches ADD COLUMN IF NOT EXISTS valid_records BIGINT;

-- which source ranges make up a batch (file, first and last line, bytes)
CREATE TABLE IF NOT EXISTS batch_pieces (
    run_id        INTEGER NOT NULL,
    batch_id      INTEGER NOT NULL,
    piece_no      INTEGER NOT NULL,
    source_file   TEXT NOT NULL,
    first_line    BIGINT NOT NULL,
    last_line     BIGINT NOT NULL,
    records       BIGINT NOT NULL,
    bytes         BIGINT NOT NULL,
    unterminated  BOOLEAN NOT NULL,           -- last line has no LF (end of the source file)
    PRIMARY KEY (run_id, batch_id, piece_no),
    FOREIGN KEY (run_id, batch_id) REFERENCES batches(run_id, batch_id) ON DELETE CASCADE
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
ALTER TABLE query_runs ADD COLUMN IF NOT EXISTS started_at  TIMESTAMPTZ;
ALTER TABLE query_runs ADD COLUMN IF NOT EXISTS finished_at TIMESTAMPTZ;

-- Result tables.  scope = 'global': exact aggregate over all batches 1..batch_last, stored with
-- batch_id = batch_last (the final batch).  scope = 'batch': exact aggregate over that one batch
-- (batch_first = batch_last = batch_id); written only by runs with scope 'both'.
CREATE TABLE IF NOT EXISTS q1_daily_traffic (
    run_id            INTEGER     NOT NULL REFERENCES runs(run_id) ON DELETE CASCADE,
    pipeline_name     TEXT        NOT NULL,
    batch_id          INTEGER     NOT NULL,
    executed_at       TIMESTAMPTZ NOT NULL,
    log_date          DATE        NOT NULL,
    status_code       INTEGER     NOT NULL,
    request_count     BIGINT      NOT NULL,
    total_bytes       BIGINT      NOT NULL
);

CREATE TABLE IF NOT EXISTS q2_top_resources (
    run_id              INTEGER     NOT NULL REFERENCES runs(run_id) ON DELETE CASCADE,
    pipeline_name       TEXT        NOT NULL,
    batch_id            INTEGER     NOT NULL,
    executed_at         TIMESTAMPTZ NOT NULL,
    resource_path       TEXT        NOT NULL,
    request_count       BIGINT      NOT NULL,
    total_bytes         BIGINT      NOT NULL,
    distinct_host_count BIGINT      NOT NULL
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
    distinct_error_hosts BIGINT      NOT NULL
);

-- scope columns, constraints and keys of the result tables (old rows become scope 'global')
DO $$
DECLARE t TEXT; k TEXT; keycols TEXT;
BEGIN
    FOR t, k IN SELECT * FROM (VALUES
        ('q1_daily_traffic',  'log_date, status_code'),
        ('q2_top_resources',  'resource_path'),
        ('q3_hourly_errors',  'log_date, log_hour')) v
    LOOP
        EXECUTE format('ALTER TABLE %I ADD COLUMN IF NOT EXISTS scope TEXT NOT NULL DEFAULT ''global''', t);
        EXECUTE format('ALTER TABLE %I ADD COLUMN IF NOT EXISTS batch_first INTEGER', t);
        EXECUTE format('UPDATE %I SET batch_first = 1 WHERE batch_first IS NULL AND scope = ''global''', t);
        IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = t || '_scope_check') THEN
            EXECUTE format('ALTER TABLE %I ADD CONSTRAINT %I CHECK (scope IN (''global'',''batch''))',
                           t, t || '_scope_check');
        END IF;
        -- primary key (run_id, scope, batch_id, <natural key>)
        IF NOT EXISTS (SELECT 1 FROM pg_index i JOIN pg_attribute a ON a.attrelid = i.indrelid
                       AND a.attnum = ANY (i.indkey)
                       WHERE i.indrelid = t::regclass AND i.indisprimary AND a.attname = 'scope') THEN
            EXECUTE format('ALTER TABLE %I DROP CONSTRAINT IF EXISTS %I', t, t || '_pkey');
            EXECUTE format('ALTER TABLE %I ADD PRIMARY KEY (run_id, scope, batch_id, %s)', t, k);
        END IF;
        IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = t || '_batch_fk') THEN
            EXECUTE format('ALTER TABLE %I ADD CONSTRAINT %I FOREIGN KEY (run_id, batch_id) '
                           'REFERENCES batches(run_id, batch_id) ON DELETE CASCADE', t, t || '_batch_fk');
        END IF;
    END LOOP;
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'q3_rate_check') THEN
        ALTER TABLE q3_hourly_errors ADD CONSTRAINT q3_rate_check CHECK (
            error_rate BETWEEN 0 AND 1 AND error_request_count BETWEEN 0 AND total_request_count
            AND distinct_error_hosts <= error_request_count);
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'q1_counts_check') THEN
        ALTER TABLE q1_daily_traffic ADD CONSTRAINT q1_counts_check CHECK (
            status_code BETWEEN 0 AND 999 AND request_count > 0 AND total_bytes >= 0);
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'q2_counts_check') THEN
        ALTER TABLE q2_top_resources ADD CONSTRAINT q2_counts_check CHECK (
            request_count > 0 AND total_bytes >= 0 AND distinct_host_count BETWEEN 1 AND request_count);
    END IF;
END $$;

-- runs get their links last, after the tables they point to exist
DO $$ BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'runs_manifest_fk') THEN
        ALTER TABLE runs ADD CONSTRAINT runs_manifest_fk FOREIGN KEY (manifest_id)
            REFERENCES dataset_manifests(manifest_id);
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'runs_snapshot_fk') THEN
        ALTER TABLE runs ADD CONSTRAINT runs_snapshot_fk FOREIGN KEY (snapshot_id)
            REFERENCES snapshots(snapshot_id) ON DELETE SET NULL;
    END IF;
END $$;

CREATE INDEX IF NOT EXISTS runs_experiment_idx ON runs (experiment_id, batch_size, mode);

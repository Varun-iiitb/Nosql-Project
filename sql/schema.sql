-- ===========================================================================
-- Relational reporting store (PostgreSQL) for the multi-pipeline ETL tool.
-- Shared by all four pipelines (pig, mapreduce, mongodb, hive).
--
--   runs             one row per execution of the tool (run metadata)
--   batches          one row per input batch of a run
--   query_meta       execution time / row count of every query of a run
--   q1_daily_traffic, q2_top_resources, q3_hourly_errors
--                    one result table per mandatory query.  Every result row
--                    carries pipeline, run_id, batch_id and executed_at.
--                    result_scope = 'RUN'   -> query over the whole run (batch_id NULL)
--                    result_scope = 'BATCH' -> query over one batch     (batch_id 1..n)
--
-- Idempotent: safe to run repeatedly (CREATE ... IF NOT EXISTS).
-- ===========================================================================

CREATE TABLE IF NOT EXISTS runs (
    run_id             VARCHAR(64)  PRIMARY KEY,
    pipeline           VARCHAR(16)  NOT NULL CHECK (pipeline IN ('pig', 'mapreduce', 'mongodb', 'hive')),
    status             VARCHAR(16)  NOT NULL CHECK (status IN ('RUNNING', 'SUCCESS', 'FAILED')),
    batch_size         INTEGER      NOT NULL CHECK (batch_size > 0),
    input_files        TEXT         NOT NULL,
    engine_version     TEXT,
    host_name          TEXT,
    queries            TEXT,                           -- queries selected for the run, e.g.
                                                       -- 'q1_daily_traffic,q3_hourly_errors' (NULL = all three)
    started_at         TIMESTAMPTZ  NOT NULL,          -- tool starts reading the input
    finished_at        TIMESTAMPTZ,                    -- results committed to PostgreSQL
    runtime_seconds    DOUBLE PRECISION,               -- finished_at - started_at
    ingest_seconds     DOUBLE PRECISION,               -- part of runtime spent in batched extract+transform
    query_seconds      DOUBLE PRECISION,               -- part of runtime spent in the queries
    load_seconds       DOUBLE PRECISION,               -- part of runtime spent writing to PostgreSQL
    total_records      BIGINT,
    parsed_records     BIGINT,
    malformed_records  BIGINT,
    num_batches        INTEGER,
    avg_batch_size     DOUBLE PRECISION,               -- total_records / non-empty batches
    error_message      TEXT
);
-- upgrade for databases created before query selection existed
ALTER TABLE runs ADD COLUMN IF NOT EXISTS queries TEXT;

CREATE TABLE IF NOT EXISTS batches (
    run_id             VARCHAR(64)  NOT NULL REFERENCES runs(run_id) ON DELETE CASCADE,
    batch_id           INTEGER      NOT NULL CHECK (batch_id >= 1),
    pipeline           VARCHAR(16)  NOT NULL,
    first_record_no    BIGINT       NOT NULL,           -- 1-based position in the input stream
    record_count       INTEGER      NOT NULL CHECK (record_count > 0),
    parsed_count       INTEGER      NOT NULL,
    malformed_count    INTEGER      NOT NULL,
    started_at         TIMESTAMPTZ  NOT NULL,
    finished_at        TIMESTAMPTZ  NOT NULL,
    duration_seconds   DOUBLE PRECISION NOT NULL,
    PRIMARY KEY (run_id, batch_id),
    CHECK (parsed_count + malformed_count = record_count)
);

CREATE TABLE IF NOT EXISTS query_meta (
    run_id             VARCHAR(64)  NOT NULL REFERENCES runs(run_id) ON DELETE CASCADE,
    pipeline           VARCHAR(16)  NOT NULL,
    query_name         VARCHAR(32)  NOT NULL,
    result_scope       VARCHAR(8)   NOT NULL CHECK (result_scope IN ('RUN', 'BATCH')),
    row_count          INTEGER      NOT NULL,
    duration_seconds   DOUBLE PRECISION NOT NULL,
    executed_at        TIMESTAMPTZ  NOT NULL,
    PRIMARY KEY (run_id, query_name, result_scope)
);

-- Query 1: Daily Traffic Summary ------------------------------------------
CREATE TABLE IF NOT EXISTS q1_daily_traffic (
    run_id             VARCHAR(64)  NOT NULL REFERENCES runs(run_id) ON DELETE CASCADE,
    pipeline           VARCHAR(16)  NOT NULL,
    result_scope       VARCHAR(8)   NOT NULL CHECK (result_scope IN ('RUN', 'BATCH')),
    batch_id           INTEGER,
    executed_at        TIMESTAMPTZ  NOT NULL,
    log_date           DATE         NOT NULL,
    status_code        SMALLINT     NOT NULL,
    request_count      BIGINT       NOT NULL,
    total_bytes        BIGINT       NOT NULL,
    CHECK ((result_scope = 'RUN' AND batch_id IS NULL) OR (result_scope = 'BATCH' AND batch_id >= 1))
);
CREATE UNIQUE INDEX IF NOT EXISTS q1_daily_traffic_uk
    ON q1_daily_traffic (run_id, result_scope, COALESCE(batch_id, 0), log_date, status_code);

-- Query 2: Top Requested Resources ----------------------------------------
CREATE TABLE IF NOT EXISTS q2_top_resources (
    run_id              VARCHAR(64) NOT NULL REFERENCES runs(run_id) ON DELETE CASCADE,
    pipeline            VARCHAR(16) NOT NULL,
    result_scope        VARCHAR(8)  NOT NULL CHECK (result_scope IN ('RUN', 'BATCH')),
    batch_id            INTEGER,
    executed_at         TIMESTAMPTZ NOT NULL,
    rank                SMALLINT    NOT NULL CHECK (rank BETWEEN 1 AND 20),
    resource_path       TEXT        NOT NULL,
    request_count       BIGINT      NOT NULL,
    total_bytes         BIGINT      NOT NULL,
    distinct_host_count BIGINT      NOT NULL,
    CHECK ((result_scope = 'RUN' AND batch_id IS NULL) OR (result_scope = 'BATCH' AND batch_id >= 1))
);
CREATE UNIQUE INDEX IF NOT EXISTS q2_top_resources_uk
    ON q2_top_resources (run_id, result_scope, COALESCE(batch_id, 0), rank);

-- Query 3: Hourly Error Analysis ------------------------------------------
CREATE TABLE IF NOT EXISTS q3_hourly_errors (
    run_id               VARCHAR(64) NOT NULL REFERENCES runs(run_id) ON DELETE CASCADE,
    pipeline             VARCHAR(16) NOT NULL,
    result_scope         VARCHAR(8)  NOT NULL CHECK (result_scope IN ('RUN', 'BATCH')),
    batch_id             INTEGER,
    executed_at          TIMESTAMPTZ NOT NULL,
    log_date             DATE        NOT NULL,
    log_hour             SMALLINT    NOT NULL,
    error_request_count  BIGINT      NOT NULL,
    total_request_count  BIGINT      NOT NULL,
    error_rate           DOUBLE PRECISION NOT NULL,   -- error_request_count / total_request_count
    distinct_error_hosts BIGINT      NOT NULL,
    CHECK ((result_scope = 'RUN' AND batch_id IS NULL) OR (result_scope = 'BATCH' AND batch_id >= 1))
);
CREATE UNIQUE INDEX IF NOT EXISTS q3_hourly_errors_uk
    ON q3_hourly_errors (run_id, result_scope, COALESCE(batch_id, 0), log_date, log_hour);

-- Convenience view for the reporter / comparisons --------------------------
CREATE OR REPLACE VIEW v_run_summary AS
SELECT r.run_id, r.pipeline, r.status, r.batch_size, r.num_batches, r.avg_batch_size,
       r.total_records, r.parsed_records, r.malformed_records,
       r.runtime_seconds, r.ingest_seconds, r.query_seconds, r.load_seconds,
       r.started_at, r.finished_at, r.queries
FROM runs r;

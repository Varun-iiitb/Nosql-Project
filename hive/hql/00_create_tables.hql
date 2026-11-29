-- ===========================================================================
-- Hive pipeline: working tables of a run (executed once per run, before the
-- runtime clock starts).  {{...}} placeholders are filled in by
-- etl/pipelines/hive_pipeline.py with the shared regexes from etl/spec.py.
-- ===========================================================================
CREATE DATABASE IF NOT EXISTS {{DB}};
USE {{DB}};
DROP TABLE IF EXISTS raw_logs;
DROP TABLE IF EXISTS parsed_logs;

-- Raw batches, staged by the controller as plain text: one partition per batch.
-- RegexSerDe applies the shared Common-Log-Format regex while Hive reads a line:
--   columns 1-11 = capture groups of LINE_REGEX
--   c_unparsed   = the whole line, only when LINE_REGEX does not match
CREATE EXTERNAL TABLE raw_logs (
  c_host     STRING,
  c_day      STRING,
  c_mon      STRING,
  c_year     STRING,
  c_hour     STRING,
  c_min      STRING,
  c_sec      STRING,
  c_tz       STRING,
  c_request  STRING,
  c_status   STRING,
  c_bytes    STRING,
  c_unparsed STRING
)
PARTITIONED BY (batch_id INT)
ROW FORMAT SERDE 'org.apache.hadoop.hive.serde2.RegexSerDe'
WITH SERDEPROPERTIES ('input.regex' = {{RAW_SERDE_REGEX}})
STORED AS TEXTFILE
LOCATION {{STAGING_URI}};

-- Structured, typed representation (ORC, columnar).  Malformed records are
-- kept with is_malformed = true so they are counted and never silently lost.
CREATE TABLE parsed_logs (
  host              STRING,
  `timestamp`       TIMESTAMP,
  tz_offset         STRING,
  log_date          STRING,
  log_hour          INT,
  http_method       STRING,
  resource_path     STRING,
  protocol_version  STRING,
  status_code       INT,
  bytes_transferred BIGINT,
  is_malformed      BOOLEAN,
  raw_line          STRING
)
PARTITIONED BY (batch_id INT)
STORED AS ORC
TBLPROPERTIES ('transactional' = 'false');

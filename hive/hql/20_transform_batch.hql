-- ===========================================================================
-- Hive pipeline, transform(): parse + clean ONE batch (one MapReduce job).
-- Reads partition batch_id = k of raw_logs (line regex applied by RegexSerDe)
-- and writes typed rows, malformed ones flagged, to parsed_logs.
-- ===========================================================================
INSERT INTO TABLE parsed_logs PARTITION (batch_id = {{BATCH_ID}})
SELECT
  IF(ok, c_host, NULL)                                                      AS host,
  IF(ok, CAST(concat(log_date, ' ', c_hour, ':', c_min, ':', c_sec) AS TIMESTAMP), NULL)
                                                                            AS `timestamp`,
  IF(ok, c_tz, NULL)                                                        AS tz_offset,
  IF(ok, log_date, NULL)                                                    AS log_date,
  IF(ok, CAST(c_hour AS INT), NULL)                                         AS log_hour,
  IF(ok, nullif(regexp_extract(c_request, {{REQUEST_REGEX}}, 1), ''), NULL) AS http_method,
  IF(ok, nullif(regexp_extract(c_request, {{REQUEST_REGEX}}, 2), ''), NULL) AS resource_path,
  IF(ok, nullif(regexp_extract(c_request, {{REQUEST_REGEX}}, 3), ''), NULL) AS protocol_version,
  IF(ok, CAST(c_status AS INT), NULL)                                       AS status_code,
  IF(ok, IF(c_bytes = '-', CAST(0 AS BIGINT), CAST(c_bytes AS BIGINT)), NULL)
                                                                            AS bytes_transferred,
  NOT ok                                                                    AS is_malformed,
  c_unparsed                                                                AS raw_line
FROM (
  SELECT m.*,
         (m.c_host IS NOT NULL AND m.mm IS NOT NULL)  AS ok,
         concat(m.c_year, '-', m.mm, '-', m.c_day)    AS log_date
  FROM (
    SELECT r.*,
           CASE r.c_mon
             WHEN 'Jan' THEN '01' WHEN 'Feb' THEN '02' WHEN 'Mar' THEN '03'
             WHEN 'Apr' THEN '04' WHEN 'May' THEN '05' WHEN 'Jun' THEN '06'
             WHEN 'Jul' THEN '07' WHEN 'Aug' THEN '08' WHEN 'Sep' THEN '09'
             WHEN 'Oct' THEN '10' WHEN 'Nov' THEN '11' WHEN 'Dec' THEN '12'
           END AS mm
    FROM raw_logs r
    WHERE r.batch_id = {{BATCH_ID}}
  ) m
) x;

-- ===========================================================================
-- Pig pipeline, transform(): parse + clean ONE batch (one map-only job).
-- Reads the batch's raw lines (staged unchanged by the controller) and writes
-- the structured records, malformed ones flagged, to parsed/batch_<k>.
-- {{...}} placeholders are filled in by etl/pipelines/pig_pipeline.py with the
-- shared regexes / month table from etl/spec.py.
-- ===========================================================================
raw   = LOAD {{BATCH_IN}} USING TextLoader() AS (line:chararray);

-- LINE_REGEX groups: $0 host, $1 day, $2 month, $3 year, $4 hour, $5 min,
--                    $6 sec, $7 tz, $8 request, $9 status, $10 bytes
m     = FOREACH raw GENERATE line, REGEX_EXTRACT_ALL(line, {{LINE_REGEX}}) AS f;
mon   = FOREACH m GENERATE line, f,
          (f IS NULL ? (chararray)NULL
                     : (CASE (chararray)f.$2 {{MONTH_WHEN}} ELSE (chararray)NULL END)) AS mm;

-- malformed = the line regex does not match or the month is unknown
chk   = FOREACH mon GENERATE line, f, mm, ((f IS NOT NULL AND mm IS NOT NULL) ? 1 : 0) AS ok;
req   = FOREACH chk GENERATE line, f, mm, ok,
          REGEX_EXTRACT_ALL((ok == 1 ? (chararray)f.$8 : (chararray)NULL), {{REQUEST_REGEX}}) AS rq;

-- valid records get the structured fields, malformed ones only keep their raw line
records = FOREACH req GENERATE
          (int){{BATCH_ID}}                                                                  AS batch_id,
          (ok == 1 ? (chararray)f.$0 : (chararray)NULL)                                      AS host,
          (ok == 1 ? CONCAT((chararray)f.$3, '-', mm, '-', (chararray)f.$1, ' ',
                            (chararray)f.$4, ':', (chararray)f.$5, ':', (chararray)f.$6)
                   : (chararray)NULL)                                                        AS log_timestamp,
          (ok == 1 ? (chararray)f.$7 : (chararray)NULL)                                      AS tz_offset,
          (ok == 1 ? CONCAT((chararray)f.$3, '-', mm, '-', (chararray)f.$1) : (chararray)NULL) AS log_date,
          (ok == 1 ? (int)(chararray)f.$4 : (int)NULL)                                       AS log_hour,
          (rq IS NULL ? (chararray)NULL : (chararray)rq.$0)                                  AS http_method,
          (rq IS NULL ? (chararray)NULL : (chararray)rq.$1)                                  AS resource_path,
          (rq IS NULL ? (chararray)NULL : (chararray)rq.$2)                                  AS protocol_version,
          (ok == 1 ? (int)(chararray)f.$9 : (int)NULL)                                       AS status_code,
          (ok == 1 ? ((chararray)f.$10 == '-' ? 0L : (long)(chararray)f.$10) : (long)NULL)   AS bytes_transferred,
          (ok == 1 ? 0 : 1)                                                                  AS is_malformed,
          (ok == 1 ? (chararray)NULL : line)                                                 AS raw_line;

STORE records INTO {{PARSED_OUT}} USING BinStorage();

-- Query 1: Daily Traffic Summary (whole run)
recs  = LOAD {{PARSED_GLOB}} USING BinStorage() AS ({{SCHEMA}});
valid = FILTER recs BY is_malformed == 0;
g     = GROUP valid BY (log_date, status_code);
q1    = FOREACH g GENERATE FLATTEN(group)               AS (log_date, status_code),
                           COUNT_STAR(valid)             AS request_count,
                           SUM(valid.bytes_transferred)  AS total_bytes;
STORE q1 INTO {{OUT}} USING JsonStorage();

-- Query 1: Daily Traffic Summary (separately for every batch)
recs  = LOAD {{PARSED_GLOB}} USING BinStorage() AS ({{SCHEMA}});
valid = FILTER recs BY is_malformed == 0;
g     = GROUP valid BY (batch_id, log_date, status_code);
q1    = FOREACH g GENERATE FLATTEN(group)               AS (batch_id, log_date, status_code),
                           COUNT_STAR(valid)             AS request_count,
                           SUM(valid.bytes_transferred)  AS total_bytes;
STORE q1 INTO {{OUT}} USING JsonStorage();

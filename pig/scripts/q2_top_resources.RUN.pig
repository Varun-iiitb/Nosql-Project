-- Query 2: Top 20 Requested Resources (whole run)
-- ranked by request_count DESC, ties broken by resource_path ASC
recs  = LOAD {{PARSED_GLOB}} USING BinStorage() AS ({{SCHEMA}});
valid = FILTER recs BY is_malformed == 0 AND resource_path IS NOT NULL;

-- exact distinct-host count: first one row per (path, host), then per path
ph    = GROUP valid BY (resource_path, host);
phc   = FOREACH ph GENERATE FLATTEN(group)              AS (resource_path, host),
                            COUNT_STAR(valid)            AS n,
                            SUM(valid.bytes_transferred) AS b;
pg    = GROUP phc BY resource_path;
agg   = FOREACH pg GENERATE group                       AS resource_path,
                            SUM(phc.n)                   AS request_count,
                            SUM(phc.b)                   AS total_bytes,
                            COUNT_STAR(phc)              AS distinct_host_count;

ranked = RANK agg BY request_count DESC, resource_path ASC;
top    = FILTER ranked BY rank_agg <= {{TOP_N}};
q2     = FOREACH top GENERATE rank_agg AS resource_rank, resource_path, request_count,
                              total_bytes, distinct_host_count;
STORE q2 INTO {{OUT}} USING JsonStorage();

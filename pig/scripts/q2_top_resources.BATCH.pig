-- Query 2: Top 20 Requested Resources (separately for every batch)
recs  = LOAD {{PARSED_GLOB}} USING BinStorage() AS ({{SCHEMA}});
valid = FILTER recs BY is_malformed == 0 AND resource_path IS NOT NULL;

ph    = GROUP valid BY (batch_id, resource_path, host);
phc   = FOREACH ph GENERATE FLATTEN(group)              AS (batch_id, resource_path, host),
                            COUNT_STAR(valid)            AS n,
                            SUM(valid.bytes_transferred) AS b;
pg    = GROUP phc BY (batch_id, resource_path);
agg   = FOREACH pg GENERATE FLATTEN(group)              AS (batch_id, resource_path),
                            SUM(phc.n)                   AS request_count,
                            SUM(phc.b)                   AS total_bytes,
                            COUNT_STAR(phc)              AS distinct_host_count;

-- one global rank in (batch_id, request_count DESC, resource_path ASC) order;
-- the rank inside a batch = global rank - first global rank of that batch + 1
ranked = RANK agg BY batch_id ASC, request_count DESC, resource_path ASC;
gb     = GROUP ranked BY batch_id;
firsts = FOREACH gb GENERATE group AS batch_id, MIN(ranked.rank_agg) AS first_rank;
j      = JOIN ranked BY batch_id, firsts BY batch_id USING 'replicated';
r2     = FOREACH j GENERATE ranked::batch_id                               AS batch_id,
                            ranked::rank_agg - firsts::first_rank + 1      AS resource_rank,
                            ranked::resource_path                          AS resource_path,
                            ranked::request_count                          AS request_count,
                            ranked::total_bytes                            AS total_bytes,
                            ranked::distinct_host_count                    AS distinct_host_count;
q2     = FILTER r2 BY resource_rank <= {{TOP_N}};
STORE q2 INTO {{OUT}} USING JsonStorage();

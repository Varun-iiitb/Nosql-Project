-- Pig pipeline: parsed / malformed record count per batch, counted from the
-- stored records (used by the controller's integrity check).
recs  = LOAD {{PARSED_GLOB}} USING BinStorage() AS ({{SCHEMA}});
g     = GROUP recs BY batch_id;
stats = FOREACH g GENERATE group                                    AS batch_id,
                           COUNT_STAR(recs) - SUM(recs.is_malformed) AS parsed,
                           SUM(recs.is_malformed)                   AS malformed;
STORE stats INTO {{OUT}} USING JsonStorage();

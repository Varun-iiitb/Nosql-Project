-- ===========================================================================
-- Hive pipeline, load_batch(): Raw Load of ONE batch.
-- The controller has written the batch's raw lines, unchanged, to
-- {{BATCH_URI}}; Hive registers that directory as partition batch_id = k of
-- the RegexSerDe table raw_logs.
-- ===========================================================================
ALTER TABLE raw_logs ADD PARTITION (batch_id = {{BATCH_ID}}) LOCATION {{BATCH_URI}};

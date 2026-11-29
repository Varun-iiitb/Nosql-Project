-- Parsed / malformed record count of every batch, as seen by Hive.
SELECT batch_id,
       sum(IF(is_malformed, 0, 1)) AS parsed_count,
       sum(IF(is_malformed, 1, 0)) AS malformed_count
FROM parsed_logs
GROUP BY batch_id;

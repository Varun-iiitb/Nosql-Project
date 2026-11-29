-- Query 2: Top 20 Requested Resources (separately for every batch)
SELECT batch_id, resource_rank, resource_path, request_count, total_bytes, distinct_host_count
FROM (
  SELECT batch_id, resource_path, request_count, total_bytes, distinct_host_count,
         row_number() OVER (PARTITION BY batch_id
                            ORDER BY request_count DESC, resource_path ASC) AS resource_rank
  FROM (
    SELECT batch_id,
           resource_path,
           count(*)               AS request_count,
           sum(bytes_transferred) AS total_bytes,
           count(DISTINCT host)   AS distinct_host_count
    FROM parsed_logs
    WHERE NOT is_malformed AND resource_path IS NOT NULL
    GROUP BY batch_id, resource_path
  ) g
) t
WHERE resource_rank <= {{TOP_N}};

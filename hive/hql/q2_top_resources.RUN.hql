-- Query 2: Top 20 Requested Resources (whole run)
-- ranked by request_count DESC, ties broken by resource_path ASC
SELECT row_number() OVER (ORDER BY request_count DESC, resource_path ASC) AS resource_rank,
       resource_path,
       request_count,
       total_bytes,
       distinct_host_count
FROM (
  SELECT resource_path,
         count(*)               AS request_count,
         sum(bytes_transferred) AS total_bytes,
         count(DISTINCT host)   AS distinct_host_count
  FROM parsed_logs
  WHERE NOT is_malformed AND resource_path IS NOT NULL
  GROUP BY resource_path
) g
ORDER BY resource_rank
LIMIT {{TOP_N}};

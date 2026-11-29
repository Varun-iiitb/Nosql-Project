-- Query 1: Daily Traffic Summary (whole run)
SELECT log_date,
       status_code,
       count(*)               AS request_count,
       sum(bytes_transferred) AS total_bytes
FROM parsed_logs
WHERE NOT is_malformed
GROUP BY log_date, status_code;

-- Query 3: Hourly Error Analysis (separately for every batch)
SELECT batch_id,
       log_date,
       log_hour,
       sum(IF(status_code BETWEEN {{ERR_MIN}} AND {{ERR_MAX}}, 1, 0))                AS error_request_count,
       count(*)                                                                    AS total_request_count,
       sum(IF(status_code BETWEEN {{ERR_MIN}} AND {{ERR_MAX}}, 1, 0)) / count(*)     AS error_rate,
       count(DISTINCT IF(status_code BETWEEN {{ERR_MIN}} AND {{ERR_MAX}}, host, NULL)) AS distinct_error_hosts
FROM parsed_logs
WHERE NOT is_malformed
GROUP BY batch_id, log_date, log_hour;

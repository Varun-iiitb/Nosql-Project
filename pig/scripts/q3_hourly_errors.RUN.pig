-- Query 3: Hourly Error Analysis (whole run)
recs  = LOAD {{PARSED_GLOB}} USING BinStorage() AS ({{SCHEMA}});
valid = FILTER recs BY is_malformed == 0;
e     = FOREACH valid GENERATE log_date, log_hour, host,
          ((status_code >= {{ERR_MIN}} AND status_code <= {{ERR_MAX}}) ? 1 : 0) AS is_error;

-- per (date, hour, host) first, so distinct error hosts = hosts with >= 1 error
dh    = GROUP e BY (log_date, log_hour, host);
dhc   = FOREACH dh GENERATE FLATTEN(group)  AS (log_date, log_hour, host),
                            COUNT_STAR(e)    AS n,
                            SUM(e.is_error)  AS ne;
dhe   = FOREACH dhc GENERATE log_date, log_hour, n, ne, (ne > 0 ? 1 : 0) AS has_error;
g     = GROUP dhe BY (log_date, log_hour);
q3    = FOREACH g GENERATE FLATTEN(group)                          AS (log_date, log_hour),
                           SUM(dhe.ne)                              AS error_request_count,
                           SUM(dhe.n)                               AS total_request_count,
                           (double)SUM(dhe.ne) / (double)SUM(dhe.n) AS error_rate,
                           SUM(dhe.has_error)                       AS distinct_error_hosts;
STORE q3 INTO {{OUT}} USING JsonStorage();

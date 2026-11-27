-- Q3 Hourly Error Analysis: per (log_date, log_hour) -> error requests (status 400-599),
-- total requests, error rate, distinct hosts that generated error requests.
USE @DB@;
SET mapreduce.job.name=logetl-hive-q3;
INSERT OVERWRITE DIRECTORY '@OUT@'
ROW FORMAT DELIMITED FIELDS TERMINATED BY '\t'
SELECT log_date, log_hour, error_request_count, total_request_count,
       -- error_rate rounded half-up to 6 decimals with integer arithmetic (identical in every pipeline)
       CAST((2000000 * error_request_count + total_request_count) DIV (2 * total_request_count) AS DOUBLE)
           / 1000000.0 AS error_rate,
       distinct_error_hosts
FROM (
    -- level 2: one row per (log_date, log_hour), hours without errors are kept (error count 0)
    SELECT log_date, log_hour, sum(errors) AS error_request_count, sum(total) AS total_request_count,
           sum(CASE WHEN errors > 0 THEN 1 ELSE 0 END) AS distinct_error_hosts
    FROM (
        -- level 1: one row per (log_date, log_hour, host)
        SELECT log_date, log_hour, host, count(*) AS total,
               sum(CASE WHEN status_code >= @ERROR_MIN@ AND status_code <= @ERROR_MAX@ THEN 1 ELSE 0 END) AS errors
        FROM parsed_logs @FILTER@
        GROUP BY log_date, log_hour, host
    ) h
    GROUP BY log_date, log_hour
) a;

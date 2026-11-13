-- Q3 Hourly Error Analysis: per (log_date, log_hour) -> error requests (status 400-599),
-- total requests, error rate, distinct hosts that generated error requests.
SET job.name 'logetl-pig-q3';
@LOAD_PARSED@
s = FOREACH p GENERATE log_date, log_hour, host,
        ((status_code >= @ERROR_MIN@ AND status_code <= @ERROR_MAX@) ? 1L : 0L) AS is_error;

-- level 1: one row per (log_date, log_hour, host)
g1 = GROUP s BY (log_date, log_hour, host);
h = FOREACH g1 GENERATE group.log_date AS log_date, group.log_hour AS log_hour,
        COUNT_STAR(s) AS total, SUM(s.is_error) AS errors;
h2 = FOREACH h GENERATE log_date, log_hour, total, errors, (errors > 0L ? 1L : 0L) AS error_host;

-- level 2: one row per (log_date, log_hour); hours without errors are kept (error count 0)
g2 = GROUP h2 BY (log_date, log_hour);
a = FOREACH g2 GENERATE group.log_date AS log_date, group.log_hour AS log_hour,
        SUM(h2.errors) AS error_request_count, SUM(h2.total) AS total_request_count,
        SUM(h2.error_host) AS distinct_error_hosts;

-- error_rate rounded half-up to 6 decimals with integer arithmetic (identical in every pipeline)
q3 = FOREACH a GENERATE log_date, log_hour, error_request_count, total_request_count,
        (double)((2000000L * error_request_count + total_request_count) / (2L * total_request_count))
            / 1000000.0 AS error_rate,
        distinct_error_hosts;
STORE q3 INTO '@OUT@' USING PigStorage('\t');

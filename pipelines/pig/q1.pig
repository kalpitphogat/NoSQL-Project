-- Q1 Daily Traffic Summary: per (log_date, status_code) -> request_count, total_bytes
SET job.name 'logetl-pig-q1';
@LOAD_PARSED@
s = FOREACH p GENERATE log_date, status_code, bytes_transferred;
g = GROUP s BY (log_date, status_code);
q1 = FOREACH g GENERATE group.log_date, group.status_code,
        COUNT_STAR(s) AS request_count, SUM(s.bytes_transferred) AS total_bytes;
STORE q1 INTO '@OUT@' USING PigStorage('\t');

-- Q1 Daily Traffic Summary: per (log_date, status_code) -> request_count, total_bytes
USE @DB@;
SET mapreduce.job.name=logetl-hive-q1;
INSERT OVERWRITE DIRECTORY '@OUT@'
ROW FORMAT DELIMITED FIELDS TERMINATED BY '\t'
SELECT log_date, status_code, count(*) AS request_count, sum(bytes_transferred) AS total_bytes
FROM parsed_logs @FILTER@
GROUP BY log_date, status_code;

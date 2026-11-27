-- Q2 Top Requested Resources: top 20 resource paths by request count,
-- with total bytes and the exact number of distinct hosts.
USE @DB@;
SET mapreduce.job.name=logetl-hive-q2;
INSERT OVERWRITE DIRECTORY '@OUT@'
ROW FORMAT DELIMITED FIELDS TERMINATED BY '\t'
SELECT resource_path, request_count, total_bytes, distinct_host_count
FROM (
    -- level 2: one row per resource_path (number of level-1 rows = number of distinct hosts)
    SELECT resource_path, sum(c) AS request_count, sum(b) AS total_bytes, count(*) AS distinct_host_count
    FROM (
        -- level 1: one row per (resource_path, host)
        SELECT resource_path, host, count(*) AS c, sum(bytes_transferred) AS b
        FROM parsed_logs @FILTER@
        GROUP BY resource_path, host
    ) ph
    GROUP BY resource_path
) agg
ORDER BY request_count DESC, resource_path ASC
LIMIT @TOP_N@;

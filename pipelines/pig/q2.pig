-- Q2 Top Requested Resources: top 20 resource paths by request count,
-- with total bytes and the exact number of distinct hosts.
SET job.name 'logetl-pig-q2';
@LOAD_PARSED@
s = FOREACH p GENERATE resource_path, host, bytes_transferred;

-- level 1: one row per (resource_path, host)
g1 = GROUP s BY (resource_path, host);
ph = FOREACH g1 GENERATE group.resource_path AS resource_path,
        COUNT_STAR(s) AS c, SUM(s.bytes_transferred) AS b;

-- level 2: one row per resource_path; number of level-1 rows = number of distinct hosts
g2 = GROUP ph BY resource_path;
agg = FOREACH g2 GENERATE group AS resource_path, SUM(ph.c) AS request_count,
        SUM(ph.b) AS total_bytes, COUNT_STAR(ph) AS distinct_host_count;

ordered = ORDER agg BY request_count DESC, resource_path ASC;
q2 = LIMIT ordered @TOP_N@;
STORE q2 INTO '@OUT@' USING PigStorage('\t');

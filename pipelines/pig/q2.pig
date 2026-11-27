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

-- Ties are broken by resource_path in UTF-8 byte order, as in the other engines.
-- On YARN, Pig compares strings as UTF-16, which puts characters above U+FFFF
-- before U+E000..U+FFFF. The sort key prefixes those characters with U+FFFF
-- (and turns U+FFFF itself into U+FFFF U+0001), which restores byte order.
keyed = FOREACH agg GENERATE resource_path, request_count, total_bytes, distinct_host_count,
        REPLACE(REPLACE(resource_path, '\uFFFF', '\uFFFF\u0001'),
                '([\\x{10000}-\\x{10FFFF}])', '\uFFFF$1') AS sort_key;
ordered = ORDER keyed BY request_count DESC, sort_key ASC;
top = LIMIT ordered @TOP_N@;
q2 = FOREACH top GENERATE resource_path, request_count, total_bytes, distinct_host_count;
STORE q2 INTO '@OUT@' USING PigStorage('\t');

-- Pig pipeline, step E+T for ONE batch: raw log lines -> structured records.
-- @...@ placeholders are filled in by the controller (same regular expressions for every pipeline).
SET job.name 'logetl-pig-parse-batch-@BATCH_ID@';

raw = LOAD '@RAW@' USING TextLoader() AS (line:chararray);

-- REGEX_EXTRACT_ALL uses full-match semantics and returns null when the line does not match
matched = FOREACH raw GENERATE line, REGEX_EXTRACT_ALL(line, '@LINE_RE_FULL@') AS t;
SPLIT matched INTO good IF t IS NOT NULL, bad OTHERWISE;

f = FOREACH good GENERATE
        (chararray)t.$0  AS host,
        (chararray)t.$3  AS dd,
        (chararray)t.$4  AS mon,
        (chararray)t.$5  AS yyyy,
        (chararray)t.$6  AS hh,
        (chararray)t.$7  AS mi,
        (chararray)t.$8  AS ss,
        (chararray)t.$10 AS request,
        (chararray)t.$11 AS status,
        (chararray)t.$12 AS bytes_s;

g = FOREACH f GENERATE
        host,
        CONCAT(yyyy, '-',
               (CASE mon WHEN 'Jan' THEN '01' WHEN 'Feb' THEN '02' WHEN 'Mar' THEN '03'
                         WHEN 'Apr' THEN '04' WHEN 'May' THEN '05' WHEN 'Jun' THEN '06'
                         WHEN 'Jul' THEN '07' WHEN 'Aug' THEN '08' WHEN 'Sep' THEN '09'
                         WHEN 'Oct' THEN '10' WHEN 'Nov' THEN '11' WHEN 'Dec' THEN '12' END),
               '-', dd) AS log_date,
        hh, mi, ss, request,
        REGEX_EXTRACT_ALL(request, '@REQ_RE_FULL@') AS r,
        (int)status AS status_code,
        ((bytes_s IS NULL OR bytes_s == '' OR bytes_s == '-') ? 0L : (long)bytes_s) AS bytes_transferred;

parsed = FOREACH g GENERATE
        host,
        CONCAT(log_date, ' ', hh, ':', mi, ':', ss)          AS ts,
        log_date,
        (int)hh                                              AS log_hour,
        (r IS NULL ? null    : (chararray)r.$0)              AS http_method,
        (r IS NULL ? null    : (chararray)r.$2)              AS protocol_version,
        status_code,
        bytes_transferred,
        (r IS NULL ? request : (chararray)r.$1)              AS resource_path;

-- resource_path is the last field because it may contain any character (see load_parsed.pig)
STORE parsed INTO '@PARSED@' USING PigStorage('\t');

-- malformed records are kept and counted, never dropped silently
bad_lines = FOREACH bad GENERATE line;
STORE bad_lines INTO '@MALFORMED@' USING PigStorage('\t');

flags = FOREACH matched GENERATE (t IS NULL ? 1L : 0L) AS is_bad;
stats = FOREACH (GROUP flags ALL) GENERATE COUNT_STAR(flags) AS records, SUM(flags.is_bad) AS malformed;
STORE stats INTO '@STATS@' USING PigStorage('\t');

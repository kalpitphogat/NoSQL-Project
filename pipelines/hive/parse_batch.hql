-- Hive pipeline, step E+T for ONE batch: raw log lines -> structured records.
-- @...@ placeholders are filled in by the controller (same regular expressions for every pipeline).
USE @DB@;
SET mapreduce.job.name=logetl-hive-parse-batch-@BATCH_ID@;

ALTER TABLE raw_logs ADD IF NOT EXISTS PARTITION (batch_id=@BATCH_ID@) LOCATION '@RAW@/batch_id=@BATCH_ID@';

FROM (
    SELECT line,
           COALESCE(line RLIKE '@LINE_RE_ANCHORED@', false)       AS ok,
           regexp_extract(line, '@LINE_RE_ANCHORED@', 1)          AS host,
           regexp_extract(line, '@LINE_RE_ANCHORED@', 4)          AS dd,
           regexp_extract(line, '@LINE_RE_ANCHORED@', 5)          AS mon,
           regexp_extract(line, '@LINE_RE_ANCHORED@', 6)          AS yyyy,
           regexp_extract(line, '@LINE_RE_ANCHORED@', 7)          AS hh,
           regexp_extract(line, '@LINE_RE_ANCHORED@', 8)          AS mi,
           regexp_extract(line, '@LINE_RE_ANCHORED@', 9)          AS ss,
           regexp_extract(line, '@LINE_RE_ANCHORED@', 11)         AS request,
           regexp_extract(line, '@LINE_RE_ANCHORED@', 12)         AS status,
           regexp_extract(line, '@LINE_RE_ANCHORED@', 13)         AS bytes_s
    FROM raw_logs
    WHERE batch_id = @BATCH_ID@
) r
INSERT OVERWRITE TABLE parsed_logs PARTITION (batch_id=@BATCH_ID@)
    SELECT host,
           concat(yyyy, '-',
                  CASE mon WHEN 'Jan' THEN '01' WHEN 'Feb' THEN '02' WHEN 'Mar' THEN '03'
                           WHEN 'Apr' THEN '04' WHEN 'May' THEN '05' WHEN 'Jun' THEN '06'
                           WHEN 'Jul' THEN '07' WHEN 'Aug' THEN '08' WHEN 'Sep' THEN '09'
                           WHEN 'Oct' THEN '10' WHEN 'Nov' THEN '11' WHEN 'Dec' THEN '12' END,
                  '-', dd, ' ', hh, ':', mi, ':', ss),
           concat(yyyy, '-',
                  CASE mon WHEN 'Jan' THEN '01' WHEN 'Feb' THEN '02' WHEN 'Mar' THEN '03'
                           WHEN 'Apr' THEN '04' WHEN 'May' THEN '05' WHEN 'Jun' THEN '06'
                           WHEN 'Jul' THEN '07' WHEN 'Aug' THEN '08' WHEN 'Sep' THEN '09'
                           WHEN 'Oct' THEN '10' WHEN 'Nov' THEN '11' WHEN 'Dec' THEN '12' END,
                  '-', dd),
           CAST(hh AS INT),
           CASE WHEN request RLIKE '@REQ_RE_ANCHORED@'
                THEN regexp_extract(request, '@REQ_RE_ANCHORED@', 1) END,
           CASE WHEN request RLIKE '@REQ_RE_ANCHORED@'
                THEN regexp_extract(request, '@REQ_RE_ANCHORED@', 2) ELSE request END,
           CASE WHEN request RLIKE '@REQ_RE_ANCHORED@'
                     AND regexp_extract(request, '@REQ_RE_ANCHORED@', 3) <> ''
                THEN regexp_extract(request, '@REQ_RE_ANCHORED@', 3) END,
           CAST(status AS INT),
           CASE WHEN bytes_s IS NULL OR bytes_s = '' OR bytes_s = '-' THEN CAST(0 AS BIGINT) ELSE CAST(bytes_s AS BIGINT) END
    WHERE ok
INSERT OVERWRITE TABLE malformed_logs PARTITION (batch_id=@BATCH_ID@)
    SELECT line WHERE NOT ok
INSERT OVERWRITE TABLE batch_stats PARTITION (batch_id=@BATCH_ID@)
    SELECT count(*), COALESCE(sum(CASE WHEN ok THEN 0 ELSE 1 END), 0);

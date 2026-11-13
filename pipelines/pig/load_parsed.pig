-- Shared by q1/q2/q3: loads the structured records written by parse_batch.pig.
-- resource_path can contain any character (even tabs), so it is stored as the LAST field and the
-- line is split into at most 9 pieces: everything after the 8th tab is the resource path.
lines = LOAD '@PARSED@' USING TextLoader() AS (line:chararray);
cols = FOREACH lines GENERATE FLATTEN(STRSPLIT(line, '\\t', 9))
        AS (host:chararray, ts:chararray, log_date:chararray, log_hour_s:chararray,
            http_method:chararray, protocol_version:chararray, status_s:chararray,
            bytes_s:chararray, resource_path:chararray);
p = FOREACH cols GENERATE host, ts, log_date, (int)log_hour_s AS log_hour, http_method,
        resource_path, protocol_version, (int)status_s AS status_code,
        (long)bytes_s AS bytes_transferred;

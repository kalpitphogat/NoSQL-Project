-- Hive pipeline: per-run database and tables.
DROP DATABASE IF EXISTS @DB@ CASCADE;
CREATE DATABASE @DB@ LOCATION '@BASE@/warehouse';
USE @DB@;

-- raw log lines exactly as they are in the input (one STRING column), one partition per batch
-- RegexSerDe with '(.*)' maps the whole line to the single column, whatever characters it contains
-- (a delimited table would cut the line at the first delimiter character).
CREATE EXTERNAL TABLE raw_logs (line STRING)
PARTITIONED BY (batch_id INT)
ROW FORMAT SERDE 'org.apache.hadoop.hive.serde2.RegexSerDe'
WITH SERDEPROPERTIES ('input.regex' = '(?s)(.*)')
STORED AS TEXTFILE
LOCATION '@RAW@';

-- structured records (ORC: field values may contain any character, no delimiter problems)
CREATE TABLE parsed_logs (
    host              STRING,
    ts                STRING,
    log_date          STRING,
    log_hour          INT,
    http_method       STRING,
    resource_path     STRING,
    protocol_version  STRING,
    status_code       INT,
    bytes_transferred BIGINT
) PARTITIONED BY (batch_id INT) STORED AS ORC;

-- malformed records are kept and counted, never dropped silently
CREATE TABLE malformed_logs (line STRING) PARTITIONED BY (batch_id INT) STORED AS ORC;

CREATE TABLE batch_stats (records BIGINT, malformed BIGINT) PARTITIONED BY (batch_id INT)
ROW FORMAT DELIMITED FIELDS TERMINATED BY '\t' STORED AS TEXTFILE;

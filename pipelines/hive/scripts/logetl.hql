SET hive.execution.engine=mr;

-- External tables pointing to staging dirs (avoids LOAD DATA LOCAL restrictions)
CREATE EXTERNAL TABLE raw_jul_${run_token} (raw_line STRING)
ROW FORMAT DELIMITED
STORED AS TEXTFILE
LOCATION '${jul_stage}';

CREATE EXTERNAL TABLE raw_aug_${run_token} (raw_line STRING)
ROW FORMAT DELIMITED
STORED AS TEXTFILE
LOCATION '${aug_stage}';

-- Parse all fields once into a structured table
CREATE TABLE structured_${run_token}
ROW FORMAT DELIMITED FIELDS TERMINATED BY '\t'
STORED AS TEXTFILE
AS
SELECT
    batch_id,
    host,
    timestamp_raw,
    SUBSTR(timestamp_raw, 1, 11)           AS log_date,
    CAST(SUBSTR(timestamp_raw, 13, 2) AS INT) AS log_hour,
    REGEXP_EXTRACT(request, '^(\\S+)\\s+(\\S+)(?:\\s+(\\S+))?$', 1) AS http_method,
    REGEXP_EXTRACT(request, '^(\\S+)\\s+(\\S+)(?:\\s+(\\S+))?$', 2) AS resource_path,
    REGEXP_EXTRACT(request, '^(\\S+)\\s+(\\S+)(?:\\s+(\\S+))?$', 3) AS protocol_version,
    CAST(status_raw AS INT) AS status_code,
    CASE
        WHEN bytes_raw IS NULL OR bytes_raw = '' OR bytes_raw = '-' THEN 0
        WHEN bytes_raw RLIKE '^[0-9]+$' THEN CAST(bytes_raw AS BIGINT)
        ELSE 0
    END AS bytes_transferred,
    CASE
        WHEN host        IS NOT NULL AND host        != ''
         AND timestamp_raw IS NOT NULL
         AND status_raw  IS NOT NULL AND status_raw  != ''
         AND REGEXP_EXTRACT(request, '^(\\S+)\\s+(\\S+)(?:\\s+(\\S+))?$', 1) != ''
         AND REGEXP_EXTRACT(request, '^(\\S+)\\s+(\\S+)(?:\\s+(\\S+))?$', 2) != ''
        THEN 1 ELSE 0
    END AS valid
FROM (
    SELECT
        batch_id,
        REGEXP_EXTRACT(raw_line, '^(\\S+) \\S+ \\S+ \\[([^\\]]+)\\] "([^"]*)" (\\d{3})(?: (\\S+))?$', 1) AS host,
        REGEXP_EXTRACT(raw_line, '^(\\S+) \\S+ \\S+ \\[([^\\]]+)\\] "([^"]*)" (\\d{3})(?: (\\S+))?$', 2) AS timestamp_raw,
        REGEXP_EXTRACT(raw_line, '^(\\S+) \\S+ \\S+ \\[([^\\]]+)\\] "([^"]*)" (\\d{3})(?: (\\S+))?$', 3) AS request,
        REGEXP_EXTRACT(raw_line, '^(\\S+) \\S+ \\S+ \\[([^\\]]+)\\] "([^"]*)" (\\d{3})(?: (\\S+))?$', 4) AS status_raw,
        REGEXP_EXTRACT(raw_line, '^(\\S+) \\S+ \\S+ \\[([^\\]]+)\\] "([^"]*)" (\\d{3})(?: (\\S+))?$', 5) AS bytes_raw
    FROM (
        SELECT 1 AS batch_id, raw_line FROM raw_jul_${run_token}
        UNION ALL
        SELECT 2 AS batch_id, raw_line FROM raw_aug_${run_token}
    ) combined
) extracted;

-- Batch summary: record count and malformed count per batch
INSERT OVERWRITE LOCAL DIRECTORY '${output_dir}/batches'
ROW FORMAT DELIMITED FIELDS TERMINATED BY '\t'
SELECT
    batch_id,
    COUNT(*)                                          AS record_count,
    SUM(CASE WHEN valid = 0 THEN 1 ELSE 0 END)       AS malformed_count
FROM structured_${run_token}
GROUP BY batch_id
ORDER BY batch_id ASC;

-- Daily traffic per batch
INSERT OVERWRITE LOCAL DIRECTORY '${output_dir}/daily_batch'
ROW FORMAT DELIMITED FIELDS TERMINATED BY '\t'
SELECT
    batch_id,
    log_date,
    status_code,
    COUNT(*)               AS request_count,
    SUM(bytes_transferred) AS total_bytes
FROM structured_${run_token}
WHERE valid = 1
GROUP BY batch_id, log_date, status_code
ORDER BY batch_id ASC, log_date ASC, status_code ASC;

-- Daily traffic across all batches
INSERT OVERWRITE LOCAL DIRECTORY '${output_dir}/daily_final'
ROW FORMAT DELIMITED FIELDS TERMINATED BY '\t'
SELECT
    log_date,
    status_code,
    COUNT(*)               AS request_count,
    SUM(bytes_transferred) AS total_bytes
FROM structured_${run_token}
WHERE valid = 1
GROUP BY log_date, status_code
ORDER BY log_date ASC, status_code ASC;

-- Top 20 resources by request count per batch
INSERT OVERWRITE LOCAL DIRECTORY '${output_dir}/resources_batch'
ROW FORMAT DELIMITED FIELDS TERMINATED BY '\t'
SELECT batch_id, resource_path, request_count, total_bytes, distinct_host_count
FROM (
    SELECT
        batch_id,
        resource_path,
        request_count,
        total_bytes,
        distinct_host_count,
        ROW_NUMBER() OVER (PARTITION BY batch_id ORDER BY request_count DESC, resource_path ASC) AS rn
    FROM (
        SELECT
            batch_id,
            resource_path,
            COUNT(*)               AS request_count,
            SUM(bytes_transferred) AS total_bytes,
            COUNT(DISTINCT host)   AS distinct_host_count
        FROM structured_${run_token}
        WHERE valid = 1
        GROUP BY batch_id, resource_path
    ) agg
) ranked
WHERE rn <= 20
ORDER BY batch_id ASC, request_count DESC, resource_path ASC;

-- Top 20 resources overall
INSERT OVERWRITE LOCAL DIRECTORY '${output_dir}/resources_final'
ROW FORMAT DELIMITED FIELDS TERMINATED BY '\t'
SELECT resource_path, request_count, total_bytes, distinct_host_count
FROM (
    SELECT
        resource_path,
        request_count,
        total_bytes,
        distinct_host_count,
        ROW_NUMBER() OVER (ORDER BY request_count DESC, resource_path ASC) AS rn
    FROM (
        SELECT
            resource_path,
            COUNT(*)               AS request_count,
            SUM(bytes_transferred) AS total_bytes,
            COUNT(DISTINCT host)   AS distinct_host_count
        FROM structured_${run_token}
        WHERE valid = 1
        GROUP BY resource_path
    ) agg
) ranked
WHERE rn <= 20
ORDER BY request_count DESC, resource_path ASC;

-- Hourly error analysis per batch
INSERT OVERWRITE LOCAL DIRECTORY '${output_dir}/hourly_batch'
ROW FORMAT DELIMITED FIELDS TERMINATED BY '\t'
SELECT
    batch_id,
    log_date,
    log_hour,
    SUM(CASE WHEN status_code >= 400 AND status_code <= 599 THEN 1 ELSE 0 END)        AS error_count,
    COUNT(*)                                                                            AS total_count,
    CAST(SUM(CASE WHEN status_code >= 400 AND status_code <= 599 THEN 1 ELSE 0 END) AS DOUBLE)
        / COUNT(*)                                                                      AS error_rate,
    COUNT(DISTINCT CASE WHEN status_code >= 400 AND status_code <= 599 THEN host END) AS distinct_error_hosts
FROM structured_${run_token}
WHERE valid = 1
GROUP BY batch_id, log_date, log_hour
ORDER BY batch_id ASC, log_date ASC, log_hour ASC;

-- Hourly error analysis across all batches
INSERT OVERWRITE LOCAL DIRECTORY '${output_dir}/hourly_final'
ROW FORMAT DELIMITED FIELDS TERMINATED BY '\t'
SELECT
    log_date,
    log_hour,
    SUM(CASE WHEN status_code >= 400 AND status_code <= 599 THEN 1 ELSE 0 END)        AS error_count,
    COUNT(*)                                                                            AS total_count,
    CAST(SUM(CASE WHEN status_code >= 400 AND status_code <= 599 THEN 1 ELSE 0 END) AS DOUBLE)
        / COUNT(*)                                                                      AS error_rate,
    COUNT(DISTINCT CASE WHEN status_code >= 400 AND status_code <= 599 THEN host END) AS distinct_error_hosts
FROM structured_${run_token}
WHERE valid = 1
GROUP BY log_date, log_hour
ORDER BY log_date ASC, log_hour ASC;

-- Cleanup: structured is managed (drops data), raw tables are external (leaves staging dirs)
DROP TABLE IF EXISTS structured_${run_token};
DROP TABLE IF EXISTS raw_jul_${run_token};
DROP TABLE IF EXISTS raw_aug_${run_token};

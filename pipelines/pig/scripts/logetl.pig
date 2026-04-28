july_raw = LOAD '$july_log' USING TextLoader() AS (raw_line:chararray);
aug_raw = LOAD '$aug_log' USING TextLoader() AS (raw_line:chararray);

july_ranked = RANK july_raw;
july_numbered = FOREACH july_ranked GENERATE
    rank_july_raw AS line_no:long,
    raw_line AS raw_line:chararray;

july_count_grouped = GROUP july_raw ALL;
july_count = FOREACH july_count_grouped GENERATE COUNT(july_raw) AS row_count:long;

aug_ranked = RANK aug_raw;
aug_numbered_base = FOREACH aug_ranked GENERATE
    rank_aug_raw AS aug_line_no:long,
    raw_line AS raw_line:chararray;
aug_with_offset = CROSS aug_numbered_base, july_count;
aug_numbered = FOREACH aug_with_offset GENERATE
    aug_numbered_base::aug_line_no + july_count::row_count AS line_no:long,
    aug_numbered_base::raw_line AS raw_line:chararray;

raw = UNION july_numbered, aug_numbered;

parsed = FOREACH raw GENERATE
    (int)FLOOR((double)(line_no - 1L) / (double)$batch_size) + 1 AS batch_id:int,
    REGEX_EXTRACT(raw_line, '^(\\S+) \\S+ \\S+ \\[([^\\]]+)\\] "([^"]*)" (\\d{3})(?: (\\S+))?$', 1) AS host:chararray,
    REGEX_EXTRACT(raw_line, '^(\\S+) \\S+ \\S+ \\[([^\\]]+)\\] "([^"]*)" (\\d{3})(?: (\\S+))?$', 2) AS timestamp_raw:chararray,
    REGEX_EXTRACT(raw_line, '^(\\S+) \\S+ \\S+ \\[([^\\]]+)\\] "([^"]*)" (\\d{3})(?: (\\S+))?$', 3) AS request:chararray,
    REGEX_EXTRACT(raw_line, '^(\\S+) \\S+ \\S+ \\[([^\\]]+)\\] "([^"]*)" (\\d{3})(?: (\\S+))?$', 4) AS status_raw:chararray,
    REGEX_EXTRACT(raw_line, '^(\\S+) \\S+ \\S+ \\[([^\\]]+)\\] "([^"]*)" (\\d{3})(?: (\\S+))?$', 5) AS bytes_raw:chararray;

structured = FOREACH parsed GENERATE
    batch_id,
    host,
    timestamp_raw,
    SUBSTRING(timestamp_raw, 0, 11) AS log_date:chararray,
    (int)SUBSTRING(timestamp_raw, 12, 14) AS log_hour:int,
    REGEX_EXTRACT(request, '^(\\S+)\\s+(\\S+)(?:\\s+(\\S+))?$', 1) AS http_method:chararray,
    REGEX_EXTRACT(request, '^(\\S+)\\s+(\\S+)(?:\\s+(\\S+))?$', 2) AS resource_path:chararray,
    REGEX_EXTRACT(request, '^(\\S+)\\s+(\\S+)(?:\\s+(\\S+))?$', 3) AS protocol_version:chararray,
    (int)status_raw AS status_code:int,
    (
        bytes_raw IS NULL OR bytes_raw == '' OR bytes_raw == '-'
        ? 0L
        : (
            bytes_raw MATCHES '\\d+'
            ? (long)bytes_raw
            : 0L
        )
    ) AS bytes_transferred:long,
    (
        host IS NOT NULL
        AND timestamp_raw IS NOT NULL
        AND request IS NOT NULL
        AND status_raw IS NOT NULL
        AND (bytes_raw IS NULL OR bytes_raw == '' OR bytes_raw == '-' OR bytes_raw MATCHES '\\d+')
        AND REGEX_EXTRACT(request, '^(\\S+)\\s+(\\S+)(?:\\s+(\\S+))?$', 1) IS NOT NULL
        AND REGEX_EXTRACT(request, '^(\\S+)\\s+(\\S+)(?:\\s+(\\S+))?$', 2) IS NOT NULL
        ? 1
        : 0
    ) AS valid:int;

valid_logs = FILTER structured BY valid == 1;

batches_grouped = GROUP structured BY batch_id;
batches = FOREACH batches_grouped {
    malformed = FILTER structured BY valid == 0;
    GENERATE
        group AS batch_id:int,
        COUNT(structured) AS record_count:long,
        COUNT(malformed) AS malformed_record_count:long;
};
STORE batches INTO '$output_dir/batches' USING PigStorage('\t');

daily_batch_grouped = GROUP valid_logs BY (batch_id, log_date, status_code);
daily_batch = FOREACH daily_batch_grouped GENERATE
    group.batch_id AS batch_id:int,
    group.log_date AS log_date:chararray,
    group.status_code AS status_code:int,
    COUNT(valid_logs) AS request_count:long,
    SUM(valid_logs.bytes_transferred) AS total_bytes:long;
daily_batch_sorted = ORDER daily_batch BY batch_id ASC, log_date ASC, status_code ASC;
STORE daily_batch_sorted INTO '$output_dir/daily_batch' USING PigStorage('\t');

daily_final_grouped = GROUP valid_logs BY (log_date, status_code);
daily_final = FOREACH daily_final_grouped GENERATE
    group.log_date AS log_date:chararray,
    group.status_code AS status_code:int,
    COUNT(valid_logs) AS request_count:long,
    SUM(valid_logs.bytes_transferred) AS total_bytes:long;
daily_final_sorted = ORDER daily_final BY log_date ASC, status_code ASC;
STORE daily_final_sorted INTO '$output_dir/daily_final' USING PigStorage('\t');

resources_batch_grouped = GROUP valid_logs BY (batch_id, resource_path);
resources_batch_counts = FOREACH resources_batch_grouped {
    hosts = DISTINCT valid_logs.host;
    GENERATE
        group.batch_id AS batch_id:int,
        group.resource_path AS resource_path:chararray,
        COUNT(valid_logs) AS request_count:long,
        SUM(valid_logs.bytes_transferred) AS total_bytes:long,
        COUNT(hosts) AS distinct_host_count:long;
};
resources_batch_by_batch = GROUP resources_batch_counts BY batch_id;
resources_batch_top = FOREACH resources_batch_by_batch {
    ordered_resources = ORDER resources_batch_counts BY request_count DESC, resource_path ASC;
    top_resources = LIMIT ordered_resources 20;
    GENERATE FLATTEN(top_resources);
};
resources_batch_sorted = ORDER resources_batch_top BY batch_id ASC, request_count DESC, resource_path ASC;
STORE resources_batch_sorted INTO '$output_dir/resources_batch' USING PigStorage('\t');

resources_final_grouped = GROUP valid_logs BY resource_path;
resources_final_counts = FOREACH resources_final_grouped {
    hosts = DISTINCT valid_logs.host;
    GENERATE
        group AS resource_path:chararray,
        COUNT(valid_logs) AS request_count:long,
        SUM(valid_logs.bytes_transferred) AS total_bytes:long,
        COUNT(hosts) AS distinct_host_count:long;
};
resources_final_sorted = ORDER resources_final_counts BY request_count DESC, resource_path ASC;
resources_final_top = LIMIT resources_final_sorted 20;
STORE resources_final_top INTO '$output_dir/resources_final' USING PigStorage('\t');

hourly_batch_grouped = GROUP valid_logs BY (batch_id, log_date, log_hour);
hourly_batch = FOREACH hourly_batch_grouped {
    error_logs = FILTER valid_logs BY status_code >= 400 AND status_code <= 599;
    error_hosts = DISTINCT error_logs.host;
    GENERATE
        group.batch_id AS batch_id:int,
        group.log_date AS log_date:chararray,
        group.log_hour AS log_hour:int,
        COUNT(error_logs) AS error_request_count:long,
        COUNT(valid_logs) AS total_request_count:long,
        (double)COUNT(error_logs) / (double)COUNT(valid_logs) AS error_rate:double,
        COUNT(error_hosts) AS distinct_error_hosts:long;
};
hourly_batch_sorted = ORDER hourly_batch BY batch_id ASC, log_date ASC, log_hour ASC;
STORE hourly_batch_sorted INTO '$output_dir/hourly_batch' USING PigStorage('\t');

hourly_final_grouped = GROUP valid_logs BY (log_date, log_hour);
hourly_final = FOREACH hourly_final_grouped {
    error_logs = FILTER valid_logs BY status_code >= 400 AND status_code <= 599;
    error_hosts = DISTINCT error_logs.host;
    GENERATE
        group.log_date AS log_date:chararray,
        group.log_hour AS log_hour:int,
        COUNT(error_logs) AS error_request_count:long,
        COUNT(valid_logs) AS total_request_count:long,
        (double)COUNT(error_logs) / (double)COUNT(valid_logs) AS error_rate:double,
        COUNT(error_hosts) AS distinct_error_hosts:long;
};
hourly_final_sorted = ORDER hourly_final BY log_date ASC, log_hour ASC;
STORE hourly_final_sorted INTO '$output_dir/hourly_final' USING PigStorage('\t');

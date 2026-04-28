# LogETL Status Report

## GitHub Link
https://github.com/py-xis/LogETL

## Team Members
### Pranav Kulkarni - IMT2022053
### Aryan Singhal - IMT2022036
### Ishan Singh - IMT20221244

## Current Status

The MongoDB pipeline is implemented and running. The Pig pipeline is under development and is currently being built for local-mode execution.


For Phase 1, we will present the proposed architecture of LogETL and demonstrate the working MongoDB prototype. Pig is the next pipeline under development.

The review will cover:

- Overall tool design: one CLI selects the pipeline and batch size.
- Parsing strategy: raw NASA log lines are parsed into common fields such as host, timestamp, date, hour, method, resource, status code, and bytes.
- ETL workflow: read logs, parse records, store batch data, run analytics, and write reporting results.
- Batching approach: records are processed in fixed-size batches, with batch metadata stored for comparison.
- Reporting database schema: PostgreSQL stores run metadata, batch metadata, and query results.
- Pipeline equivalence plan: MongoDB, Pig, Hive, and MapReduce will implement the same query semantics and write to the same reporting tables.

## MongoDB Pipeline

The MongoDB backend reads the NASA July and August access logs in batches. The default batch size is `10000`, but it can be changed from the CLI.

Run command:

```bash
.venv/bin/python main.py --pipeline mongodb --batch-size 10000
```

Execution flow:

1. A new run is created in PostgreSQL table `etl_runs`.
2. Raw log records are parsed batch by batch.
3. Parsed records are inserted into MongoDB database `logetl`, collection `web_logs`.
4. Each inserted document includes `run_id`, `batch_id`, `batch_uuid`, source line metadata, parsed log fields, and a `valid` flag.
5. For each batch, MongoDB aggregation queries are executed on `web_logs`.
6. Batch query results are written to MongoDB collection `web_logs_results`.
7. Final query results are computed by aggregating the stored batch results from `web_logs_results`.
8. Results are loaded into PostgreSQL reporting tables.

MongoDB objects:

- Database: `logetl`
- Raw log collection: `web_logs`
- Query result collection: `web_logs_results`

PostgreSQL tables:

- `etl_runs`
- `etl_batches`
- `daily_traffic_summary`
- `top_requested_resources`
- `hourly_error_analysis`

The implemented queries are:

- Daily traffic summary by `log_date` and `status_code`
- Top requested resources with request count, total bytes, and distinct hosts
- Hourly error analysis with error counts, total requests, error rate, and distinct error hosts

## Pig Pipeline

The Pig backend is under development. The intended execution mode is Pig local mode.

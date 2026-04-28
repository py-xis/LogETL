from __future__ import annotations

from datetime import datetime
from uuid import UUID


def insert_run_start(
    conn,
    *,
    run_id: UUID,
    pipeline_name: str,
    started_at: datetime,
    batch_size: int,
) -> None:
    with conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO etl_runs (
                run_id, pipeline_name, started_at, batch_size, status
            )
            VALUES (%s, %s, %s, %s, 'started')
            """,
            (run_id, pipeline_name, started_at, batch_size),
        )
    conn.commit()


def insert_batch_metadata(
    conn,
    *,
    run_id: UUID,
    batch_id: int,
    started_at: datetime,
    completed_at: datetime,
    record_count: int,
    malformed_record_count: int,
) -> None:
    with conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO etl_batches (
                run_id, batch_id, started_at, completed_at,
                record_count, malformed_record_count
            )
            VALUES (%s, %s, %s, %s, %s, %s)
            ON CONFLICT (run_id, batch_id) DO UPDATE SET
                started_at = EXCLUDED.started_at,
                completed_at = EXCLUDED.completed_at,
                record_count = EXCLUDED.record_count,
                malformed_record_count = EXCLUDED.malformed_record_count
            """,
            (
                run_id,
                batch_id,
                started_at,
                completed_at,
                record_count,
                malformed_record_count,
            ),
        )
    conn.commit()


def complete_run(
    conn,
    *,
    run_id: UUID,
    completed_at: datetime,
    runtime_seconds: float,
    batch_size: int,
    non_empty_batches: int,
    total_records_processed: int,
    malformed_record_count: int,
) -> None:
    average_batch_size = (
        total_records_processed / non_empty_batches if non_empty_batches else 0
    )
    with conn.cursor() as cur:
        cur.execute(
            """
            UPDATE etl_runs
            SET completed_at = %s,
                runtime_seconds = %s,
                batch_size = %s,
                non_empty_batches = %s,
                total_records_processed = %s,
                average_batch_size = %s,
                malformed_record_count = %s,
                status = 'completed'
            WHERE run_id = %s
            """,
            (
                completed_at,
                runtime_seconds,
                batch_size,
                non_empty_batches,
                total_records_processed,
                average_batch_size,
                malformed_record_count,
                run_id,
            ),
        )
    conn.commit()


def fail_run(conn, *, run_id: UUID, completed_at: datetime, runtime_seconds: float) -> None:
    with conn.cursor() as cur:
        cur.execute(
            """
            UPDATE etl_runs
            SET completed_at = %s,
                runtime_seconds = %s,
                status = 'failed'
            WHERE run_id = %s
            """,
            (completed_at, runtime_seconds, run_id),
        )
    conn.commit()


def insert_daily_traffic_summary(conn, rows: list[tuple]) -> None:
    if not rows:
        return
    with conn.cursor() as cur:
        cur.executemany(
            """
            INSERT INTO daily_traffic_summary (
                run_id, pipeline_name, result_scope, batch_id, executed_at,
                log_date, status_code, request_count, total_bytes
            )
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (run_id, result_scope, batch_id, log_date, status_code)
            DO UPDATE SET
                executed_at = EXCLUDED.executed_at,
                request_count = EXCLUDED.request_count,
                total_bytes = EXCLUDED.total_bytes
            """,
            rows,
        )
    conn.commit()


def insert_top_requested_resources(conn, rows: list[tuple]) -> None:
    if not rows:
        return
    with conn.cursor() as cur:
        cur.executemany(
            """
            INSERT INTO top_requested_resources (
                run_id, pipeline_name, result_scope, batch_id, executed_at,
                resource_path, request_rank, request_count, total_bytes,
                distinct_host_count
            )
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (run_id, result_scope, batch_id, request_rank)
            DO UPDATE SET
                executed_at = EXCLUDED.executed_at,
                resource_path = EXCLUDED.resource_path,
                request_count = EXCLUDED.request_count,
                total_bytes = EXCLUDED.total_bytes,
                distinct_host_count = EXCLUDED.distinct_host_count
            """,
            rows,
        )
    conn.commit()


def insert_hourly_error_analysis(conn, rows: list[tuple]) -> None:
    if not rows:
        return
    with conn.cursor() as cur:
        cur.executemany(
            """
            INSERT INTO hourly_error_analysis (
                run_id, pipeline_name, result_scope, batch_id, executed_at,
                log_date, log_hour, error_request_count, total_request_count,
                error_rate, distinct_error_hosts
            )
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (run_id, result_scope, batch_id, log_date, log_hour)
            DO UPDATE SET
                executed_at = EXCLUDED.executed_at,
                error_request_count = EXCLUDED.error_request_count,
                total_request_count = EXCLUDED.total_request_count,
                error_rate = EXCLUDED.error_rate,
                distinct_error_hosts = EXCLUDED.distinct_error_hosts
            """,
            rows,
        )
    conn.commit()

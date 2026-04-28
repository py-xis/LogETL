from __future__ import annotations

import logging
from typing import TYPE_CHECKING

if __package__:
    from .pg_connect import PGConnect
else:
    from pg_connect import PGConnect

if TYPE_CHECKING:
    import psycopg

logger = logging.getLogger(__name__)


SCHEMA_STATEMENTS = (
    """
    CREATE TABLE IF NOT EXISTS etl_runs (
        run_id UUID PRIMARY KEY,
        pipeline_name TEXT NOT NULL,
        started_at TIMESTAMPTZ NOT NULL,
        completed_at TIMESTAMPTZ,
        runtime_seconds NUMERIC(12, 3),
        batch_size INTEGER NOT NULL CHECK (batch_size > 0),
        non_empty_batches INTEGER NOT NULL DEFAULT 0,
        total_records_processed BIGINT NOT NULL DEFAULT 0,
        average_batch_size NUMERIC(14, 3) NOT NULL DEFAULT 0,
        malformed_record_count BIGINT NOT NULL DEFAULT 0,
        status TEXT NOT NULL DEFAULT 'started',
        created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
    );
    """,
    """
    CREATE TABLE IF NOT EXISTS etl_batches (
        run_id UUID NOT NULL REFERENCES etl_runs(run_id) ON DELETE CASCADE,
        batch_id INTEGER NOT NULL CHECK (batch_id > 0),
        started_at TIMESTAMPTZ NOT NULL,
        completed_at TIMESTAMPTZ NOT NULL,
        record_count BIGINT NOT NULL,
        malformed_record_count BIGINT NOT NULL,
        PRIMARY KEY (run_id, batch_id)
    );
    """,
    """
    CREATE TABLE IF NOT EXISTS daily_traffic_summary (
        run_id UUID NOT NULL REFERENCES etl_runs(run_id) ON DELETE CASCADE,
        pipeline_name TEXT NOT NULL,
        result_scope TEXT NOT NULL CHECK (result_scope IN ('batch', 'final')),
        batch_id INTEGER NOT NULL CHECK (batch_id > 0),
        executed_at TIMESTAMPTZ NOT NULL,
        log_date DATE NOT NULL,
        status_code INTEGER NOT NULL,
        request_count BIGINT NOT NULL,
        total_bytes BIGINT NOT NULL,
        PRIMARY KEY (run_id, result_scope, batch_id, log_date, status_code)
    );
    """,
    """
    CREATE TABLE IF NOT EXISTS top_requested_resources (
        run_id UUID NOT NULL REFERENCES etl_runs(run_id) ON DELETE CASCADE,
        pipeline_name TEXT NOT NULL,
        result_scope TEXT NOT NULL CHECK (result_scope IN ('batch', 'final')),
        batch_id INTEGER NOT NULL CHECK (batch_id > 0),
        executed_at TIMESTAMPTZ NOT NULL,
        resource_path TEXT NOT NULL,
        request_rank INTEGER NOT NULL CHECK (request_rank BETWEEN 1 AND 20),
        request_count BIGINT NOT NULL,
        total_bytes BIGINT NOT NULL,
        distinct_host_count BIGINT NOT NULL,
        PRIMARY KEY (run_id, result_scope, batch_id, request_rank)
    );
    """,
    """
    CREATE TABLE IF NOT EXISTS hourly_error_analysis (
        run_id UUID NOT NULL REFERENCES etl_runs(run_id) ON DELETE CASCADE,
        pipeline_name TEXT NOT NULL,
        result_scope TEXT NOT NULL CHECK (result_scope IN ('batch', 'final')),
        batch_id INTEGER NOT NULL CHECK (batch_id > 0),
        executed_at TIMESTAMPTZ NOT NULL,
        log_date DATE NOT NULL,
        log_hour INTEGER NOT NULL CHECK (log_hour BETWEEN 0 AND 23),
        error_request_count BIGINT NOT NULL,
        total_request_count BIGINT NOT NULL,
        error_rate NUMERIC(12, 8) NOT NULL,
        distinct_error_hosts BIGINT NOT NULL,
        PRIMARY KEY (run_id, result_scope, batch_id, log_date, log_hour)
    );
    """,
)

SCHEMA_MIGRATION_STATEMENTS = (
    """
    ALTER TABLE daily_traffic_summary
    ADD COLUMN IF NOT EXISTS result_scope TEXT NOT NULL DEFAULT 'batch';
    """,
    """
    ALTER TABLE top_requested_resources
    ADD COLUMN IF NOT EXISTS result_scope TEXT NOT NULL DEFAULT 'batch';
    """,
    """
    ALTER TABLE hourly_error_analysis
    ADD COLUMN IF NOT EXISTS result_scope TEXT NOT NULL DEFAULT 'batch';
    """,
    """
    ALTER TABLE daily_traffic_summary
    DROP CONSTRAINT IF EXISTS daily_traffic_summary_pkey;
    """,
    """
    ALTER TABLE top_requested_resources
    DROP CONSTRAINT IF EXISTS top_requested_resources_pkey;
    """,
    """
    ALTER TABLE hourly_error_analysis
    DROP CONSTRAINT IF EXISTS hourly_error_analysis_pkey;
    """,
    """
    ALTER TABLE daily_traffic_summary
    ADD PRIMARY KEY (run_id, result_scope, batch_id, log_date, status_code);
    """,
    """
    ALTER TABLE top_requested_resources
    ADD PRIMARY KEY (run_id, result_scope, batch_id, request_rank);
    """,
    """
    ALTER TABLE hourly_error_analysis
    ADD PRIMARY KEY (run_id, result_scope, batch_id, log_date, log_hour);
    """,
    """
    ALTER TABLE daily_traffic_summary
    ALTER COLUMN result_scope DROP DEFAULT;
    """,
    """
    ALTER TABLE top_requested_resources
    ALTER COLUMN result_scope DROP DEFAULT;
    """,
    """
    ALTER TABLE hourly_error_analysis
    ALTER COLUMN result_scope DROP DEFAULT;
    """,
)


def create_reporting_tables(conn: "psycopg.Connection | None" = None) -> None:
    connector = None
    if conn is None:
        connector = PGConnect()
        conn = connector.get_connection()

    try:
        with conn.cursor() as cur:
            for statement in SCHEMA_STATEMENTS:
                cur.execute(statement)
            for statement in SCHEMA_MIGRATION_STATEMENTS:
                cur.execute(statement)
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        if connector is not None:
            connector.close()


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(levelname)s:%(name)s:%(message)s")
    create_reporting_tables()
    logger.info("PostgreSQL reporting tables are ready.")


if __name__ == "__main__":
    main()

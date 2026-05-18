from __future__ import annotations

from decimal import Decimal
from uuid import UUID

REPORT_TOP_N = 20
TABLE_WIDTH = 88


def print_run_report(
    conn,
    run_id: UUID,
    *,
    top_n: int = REPORT_TOP_N,
    queries: frozenset[str] | None = None,
) -> None:
    queries = queries or frozenset(("daily", "resources", "hourly"))
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT
                pipeline_name,
                started_at,
                completed_at,
                runtime_seconds,
                batch_size,
                non_empty_batches,
                total_records_processed,
                average_batch_size,
                malformed_record_count,
                status
            FROM etl_runs
            WHERE run_id = %s
            """,
            (run_id,),
        )
        run = cur.fetchone()
        if run is None:
            print(f"No run found for run_id={run_id}")
            return

        batch_row_counts = _get_batch_result_row_counts(cur, run_id, queries)

        batch_result_summary = ", ".join(
            f"{key}={batch_row_counts[key]}"
            for key in ("daily", "resources", "hourly")
            if key in queries
        )
        _print_kv_section(
            "Run Summary",
            [
                ("run_id", run_id),
                ("pipeline", run[0]),
                ("status", run[9]),
                ("started_at", _format_timestamp(run[1])),
                ("completed_at", _format_timestamp(run[2])),
                ("runtime_s", _format_decimal(run[3], 3)),
                ("batch_size", _format_int(run[4])),
                ("non_empty_batches", _format_int(run[5])),
                ("total_records", _format_int(run[6])),
                ("average_batch_size", _format_decimal(run[7], 3)),
                ("malformed_records", _format_int(run[8])),
                ("batch_result_rows", batch_result_summary),
            ],
        )

        _print_batch_results(cur, run_id)
        if "daily" in queries:
            _print_daily_traffic_summary(cur, run_id, top_n)
        if "resources" in queries:
            _print_top_requested_resources(cur, run_id, top_n)
        if "hourly" in queries:
            _print_hourly_error_analysis(cur, run_id, top_n)


def _get_batch_result_row_counts(cur, run_id: UUID, queries: frozenset[str]) -> dict[str, int]:
    counts = {}
    for key, table in (
        ("daily", "daily_traffic_summary"),
        ("resources", "top_requested_resources"),
        ("hourly", "hourly_error_analysis"),
    ):
        if key not in queries:
            continue
        cur.execute(
            f"""
            SELECT COUNT(*)
            FROM {table}
            WHERE run_id = %s AND result_scope = 'batch'
            """,
            (run_id,),
        )
        counts[key] = cur.fetchone()[0]
    return counts


def _print_batch_results(cur, run_id: UUID) -> None:
    cur.execute(
        """
        SELECT
            batch_id,
            record_count,
            ROUND(EXTRACT(EPOCH FROM completed_at - started_at)::numeric, 3)
        FROM etl_batches
        WHERE run_id = %s
        ORDER BY batch_id
        """,
        (run_id,),
    )
    rows = [
        (
            _format_int(row[0]),
            _format_int(row[1]),
            _format_decimal(row[2], 3),
        )
        for row in cur.fetchall()
    ]
    _print_table(
        "Full Batch Results",
        ("batch", "records", "duration_s"),
        rows,
        right_align={0, 1, 2},
    )


def _print_daily_traffic_summary(cur, run_id: UUID, top_n: int) -> None:
    cur.execute(
        """
        SELECT log_date, status_code, request_count, total_bytes
        FROM daily_traffic_summary
        WHERE run_id = %s AND result_scope = 'final'
        ORDER BY request_count DESC, log_date, status_code
        LIMIT %s
        """,
        (run_id, top_n),
    )
    rows = [
        (
            str(row[0]),
            _format_int(row[1]),
            _format_int(row[2]),
            _format_int(row[3]),
        )
        for row in cur.fetchall()
    ]
    _print_table(
        f"Final Query 1: Top {top_n} Daily Traffic Buckets",
        ("date", "status", "requests", "bytes"),
        rows,
        right_align={1, 2, 3},
    )


def _print_top_requested_resources(cur, run_id: UUID, top_n: int) -> None:
    cur.execute(
        """
        SELECT resource_path, request_count, total_bytes, distinct_host_count
        FROM top_requested_resources
        WHERE run_id = %s AND result_scope = 'final'
        ORDER BY request_rank
        LIMIT %s
        """,
        (run_id, top_n),
    )
    rows = [
        (
            _clip(str(row[0]), 42),
            _format_int(row[1]),
            _format_int(row[2]),
            _format_int(row[3]),
        )
        for row in cur.fetchall()
    ]
    _print_table(
        f"Final Query 2: Top {top_n} Requested Resources",
        ("resource", "requests", "bytes", "hosts"),
        rows,
        right_align={1, 2, 3},
    )


def _print_hourly_error_analysis(cur, run_id: UUID, top_n: int) -> None:
    cur.execute(
        """
        SELECT
            log_date,
            log_hour,
            error_request_count,
            total_request_count,
            error_rate,
            distinct_error_hosts
        FROM hourly_error_analysis
        WHERE run_id = %s AND result_scope = 'final'
        ORDER BY error_request_count DESC, error_rate DESC, log_date, log_hour
        LIMIT %s
        """,
        (run_id, top_n),
    )
    rows = [
        (
            str(row[0]),
            _format_int(row[1]),
            _format_int(row[2]),
            _format_int(row[3]),
            _format_decimal(row[4], 6),
            _format_int(row[5]),
        )
        for row in cur.fetchall()
    ]
    _print_table(
        f"Final Query 3: Top {top_n} Error Hours",
        ("date", "hour", "errors", "requests", "error_rate", "hosts"),
        rows,
        right_align={1, 2, 3, 4, 5},
    )


def _print_kv_section(title: str, rows: list[tuple[str, object]]) -> None:
    _print_section_title(title)
    key_width = max(len(key) for key, _ in rows)
    for key, value in rows:
        print(f"{key:<{key_width}} : {value}")


def _print_table(
    title: str,
    headers: tuple[str, ...],
    rows: list[tuple[str, ...]],
    *,
    right_align: set[int] | None = None,
) -> None:
    right_align = right_align or set()
    _print_section_title(title)
    if not rows:
        print("(no rows)")
        return

    widths = [
        max(len(header), *(len(str(row[index])) for row in rows))
        for index, header in enumerate(headers)
    ]
    header_line = _format_row(headers, widths, right_align=set())
    separator = "-+-".join("-" * width for width in widths)
    print(header_line)
    print(separator)
    for row in rows:
        print(_format_row(row, widths, right_align=right_align))


def _format_row(
    row: tuple[object, ...],
    widths: list[int],
    *,
    right_align: set[int],
) -> str:
    cells = []
    for index, value in enumerate(row):
        text = str(value)
        if index in right_align:
            cells.append(f"{text:>{widths[index]}}")
        else:
            cells.append(f"{text:<{widths[index]}}")
    return " | ".join(cells)


def _print_section_title(title: str) -> None:
    print(f"\n{title}")
    print("=" * min(TABLE_WIDTH, max(len(title), 72)))


def _format_int(value: object) -> str:
    return f"{int(value):,}"


def _format_decimal(value: object, places: int) -> str:
    decimal_value = value if isinstance(value, Decimal) else Decimal(str(value))
    return f"{decimal_value:,.{places}f}"


def _format_timestamp(value: object) -> str:
    if value is None:
        return ""
    return value.strftime("%Y-%m-%d %H:%M:%S %Z")


def _clip(value: str, max_width: int) -> str:
    if len(value) <= max_width:
        return value
    return value[: max_width - 3] + "..."

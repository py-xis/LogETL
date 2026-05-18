import logging
import os
import select
import sys
import termios
import tty
from argparse import ArgumentParser
from pathlib import Path
from uuid import UUID

from database.pg_connect import PGConnect
from database.pg_report import print_run_report
from pipelines.hive.hive_pipeline import HivePipeline, load_hive_config
from pipelines.mapreduce.mapreduce_pipeline import (
    MapReducePipeline,
    load_mapreduce_config,
)
from pipelines.mongodb.mongo_ingest import (
    MongoDBPipeline,
    load_pipeline_config,
)
from pipelines.pig.pig_pipeline import PigPipeline, load_pig_config

logger = logging.getLogger(__name__)

PIPELINES = ("mongodb", "pig", "mapreduce", "hive")
PIPELINE_LABELS = {
    "mongodb": "MongoDB",
    "pig": "Apache Pig",
    "mapreduce": "MapReduce",
    "hive": "Hive",
}
IMPLEMENTED_PIPELINES = {"mongodb", "pig", "mapreduce", "hive"}

QUERIES = ("daily", "resources", "hourly")
QUERY_LABELS = {
    "daily": "Daily Traffic Summary",
    "resources": "Top Requested Resources",
    "hourly": "Hourly Error Analysis",
}


BANNER = r"""
 __                            ________  ________  __
/  |                          /        |/        |/  |
$$ |        ______    ______  $$$$$$$$/ $$$$$$$$/ $$ |
$$ |       /      \  /      \ $$ |__       $$ |   $$ |
$$ |      /$$$$$$  |/$$$$$$  |$$    |      $$ |   $$ |
$$ |      $$ |  $$ |$$ |  $$ |$$$$$/       $$ |   $$ |
$$ |_____ $$ \__$$ |$$ \__$$ |$$ |_____    $$ |   $$ |_____
$$       |$$    $$/ $$    $$ |$$       |   $$ |   $$       |
$$$$$$$$/  $$$$$$/   $$$$$$$ |$$$$$$$$/    $$/    $$$$$$$$/
                    /  \__$$ |
                    $$    $$/
                     $$$$$$/
"""


def main():
    logging.basicConfig(level=logging.INFO, format="%(levelname)s:%(name)s:%(message)s")
    print(BANNER)
    parser = ArgumentParser(description="Run the LogETL analytics pipeline.")
    parser.add_argument(
        "--pipeline",
        choices=PIPELINES,
        help="Execution backend to use. If omitted, an arrow-key selector is shown.",
    )
    parser.add_argument(
        "--query",
        choices=QUERIES,
        action="append",
        dest="queries",
        metavar="QUERY",
        help="Query to run: daily, resources, hourly (repeatable). If omitted, a selector is shown.",
    )
    parser.add_argument(
        "--batch-size",
        type=int,
        help=(
            "Internal streaming chunk size. Logical batches are fixed as "
            "Batch 1 = July logs and Batch 2 = August logs."
        ),
    )
    parser.add_argument(
        "--config",
        type=Path,
        default=Path(".config"),
        help="Path to the pipeline config file.",
    )
    parser.add_argument(
        "--skip-report",
        action="store_true",
        help="Run the ETL flow without printing the final report.",
    )
    parser.add_argument(
        "--report-run-id",
        type=UUID,
        help="Print the report for an existing run without executing ETL.",
    )
    args = parser.parse_args()

    if args.report_run_id:
        connector = PGConnect()
        try:
            print_run_report(connector.get_connection(), args.report_run_id)
        finally:
            connector.close()
        return

    selected_pipeline = args.pipeline or _select_interactively(
        "Select ETL pipeline", PIPELINES, PIPELINE_LABELS, multi=False
    )
    if selected_pipeline is None:
        raise SystemExit("Pipeline selection cancelled.")

    if selected_pipeline not in IMPLEMENTED_PIPELINES:
        print(f"{PIPELINE_LABELS[selected_pipeline]} pipeline: Not implemented yet.")
        return

    if args.queries:
        selected_queries = frozenset(args.queries)
    else:
        result = _select_interactively(
            "Select queries to run", QUERIES, QUERY_LABELS, multi=True
        )
        if result is None:
            raise SystemExit("Query selection cancelled.")
        selected_queries = frozenset(result)

    if selected_pipeline == "mongodb":
        config = load_pipeline_config(args.config, batch_size=args.batch_size)
        pipeline = MongoDBPipeline(config)
        try:
            result = pipeline.execute(queries=selected_queries)
            logger.info(
                "Completed MongoDB run %s: %s records, %s batches, %s malformed, %.3fs",
                result.run_id,
                result.total_records_processed,
                result.non_empty_batches,
                result.malformed_record_count,
                result.runtime_seconds,
            )
            if not args.skip_report:
                print_run_report(
                    pipeline.pg_connector.get_connection(),
                    result.run_id,
                    queries=selected_queries,
                )
        finally:
            pipeline.close()

    elif selected_pipeline == "pig":
        config = load_pig_config(args.config, batch_size=args.batch_size)
        pipeline = PigPipeline(config)
        try:
            result = pipeline.execute(queries=selected_queries)
            logger.info(
                "Completed Pig run %s: %s records, %s batches, %s malformed, %.3fs",
                result.run_id,
                result.total_records_processed,
                result.non_empty_batches,
                result.malformed_record_count,
                result.runtime_seconds,
            )
            if not args.skip_report:
                print_run_report(
                    pipeline.pg_connector.get_connection(),
                    result.run_id,
                    queries=selected_queries,
                )
        finally:
            pipeline.close()

    elif selected_pipeline == "mapreduce":
        config = load_mapreduce_config(args.config, batch_size=args.batch_size)
        pipeline = MapReducePipeline(config)
        try:
            result = pipeline.execute(queries=selected_queries)
            logger.info(
                "Completed MapReduce run %s: %s records, %s batches, %s malformed, %.3fs",
                result.run_id,
                result.total_records_processed,
                result.non_empty_batches,
                result.malformed_record_count,
                result.runtime_seconds,
            )
            if not args.skip_report:
                print_run_report(
                    pipeline.pg_connector.get_connection(),
                    result.run_id,
                    queries=selected_queries,
                )
        finally:
            pipeline.close()

    elif selected_pipeline == "hive":
        config = load_hive_config(args.config, batch_size=args.batch_size)
        pipeline = HivePipeline(config)
        try:
            result = pipeline.execute(queries=selected_queries)
            logger.info(
                "Completed Hive run %s: %s records, %s batches, %s malformed, %.3fs",
                result.run_id,
                result.total_records_processed,
                result.non_empty_batches,
                result.malformed_record_count,
                result.runtime_seconds,
            )
            if not args.skip_report:
                print_run_report(
                    pipeline.pg_connector.get_connection(),
                    result.run_id,
                    queries=selected_queries,
                )
        finally:
            pipeline.close()


def _select_interactively(
    title: str,
    options: tuple[str, ...],
    labels: dict[str, str],
    *,
    multi: bool,
) -> str | frozenset[str] | None:
    if not sys.stdin.isatty() or not sys.stdout.isatty():
        raise SystemExit(
            "Interactive selection requires a terminal. "
            "Use --pipeline and --query flags to run non-interactively."
        )
    return _run_inline_menu(title, options, labels, multi=multi)


def _run_inline_menu(
    title: str,
    options: tuple[str, ...],
    labels: dict[str, str],
    *,
    multi: bool,
) -> str | frozenset[str] | None:
    selected_index = 0
    checked: set[str] = set()

    hint = (
        "↑↓ move   Space toggle   a all/none   Enter confirm   q quit"
        if multi
        else "↑↓ move   Enter confirm   q quit"
    )

    line_count = 0
    while True:
        lines = _build_menu_lines(title, hint, options, labels, selected_index, checked, multi)

        if line_count > 0:
            sys.stdout.write(f"\033[{line_count}A\r")
        for line in lines:
            sys.stdout.write(f"\033[2K{line}\n")
        sys.stdout.flush()
        line_count = len(lines)

        key = _read_raw_key()

        if key == "UP":
            selected_index = (selected_index - 1) % len(options)
        elif key == "DOWN":
            selected_index = (selected_index + 1) % len(options)
        elif key == "ENTER":
            if multi:
                if not checked:
                    continue
                return frozenset(checked)
            return options[selected_index]
        elif key == "SPACE" and multi:
            opt = options[selected_index]
            checked.discard(opt) if opt in checked else checked.add(opt)
        elif key == "a" and multi:
            checked = set(options) if checked != set(options) else set()
        elif key in ("q", "ESC", "CTRL_C"):
            return None


def _build_menu_lines(
    title: str,
    hint: str,
    options: tuple[str, ...],
    labels: dict[str, str],
    selected_index: int,
    checked: set[str],
    multi: bool,
) -> list[str]:
    lines = [title, f"  {hint}"]
    for i, opt in enumerate(options):
        marker = ">" if i == selected_index else " "
        if multi:
            check = "x" if opt in checked else " "
            lines.append(f"  {marker} [{check}]  {labels[opt]}")
        else:
            lines.append(f"  {marker}    {labels[opt]}")
    return lines


def _read_raw_key() -> str:
    fd = sys.stdin.fileno()
    old_settings = termios.tcgetattr(fd)
    try:
        tty.setraw(fd)
        ch = os.read(fd, 1)
        if ch == b"\x1b":
            ready, _, _ = select.select([fd], [], [], 0.05)
            if ready:
                ch2 = os.read(fd, 1)
                if ch2 == b"[":
                    ready2, _, _ = select.select([fd], [], [], 0.05)
                    if ready2:
                        ch3 = os.read(fd, 1)
                        if ch3 == b"A":
                            return "UP"
                        if ch3 == b"B":
                            return "DOWN"
            return "ESC"
        if ch in (b"\r", b"\n"):
            return "ENTER"
        if ch == b" ":
            return "SPACE"
        if ch == b"\x03":
            return "CTRL_C"
        return ch.decode("utf-8", errors="replace")
    finally:
        termios.tcsetattr(fd, termios.TCSADRAIN, old_settings)


if __name__ == "__main__":
    main()

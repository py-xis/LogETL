import curses
import logging
import sys
from argparse import ArgumentParser
from pathlib import Path
from uuid import UUID

from database.pg_connect import PGConnect
from database.pg_report import print_run_report
from pipelines.mongodb.mongo_ingest import (
    DEFAULT_BATCH_SIZE,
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
IMPLEMENTED_PIPELINES = {"mongodb", "pig"}


def main():
    logging.basicConfig(level=logging.INFO, format="%(levelname)s:%(name)s:%(message)s")
    parser = ArgumentParser(description="Run the LogETL analytics pipeline.")
    parser.add_argument(
        "--pipeline",
        choices=PIPELINES,
        help="Execution backend to use. If omitted, an arrow-key selector is shown.",
    )
    parser.add_argument(
        "--batch-size",
        type=int,
        help="Number of raw log records to process per batch.",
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

    selected_pipeline = args.pipeline or select_pipeline_interactively()

    if selected_pipeline not in IMPLEMENTED_PIPELINES:
        print(f"{PIPELINE_LABELS[selected_pipeline]} pipeline: Not implemented yet.")
        return

    if selected_pipeline == "mongodb":
        batch_size = args.batch_size or prompt_batch_size(DEFAULT_BATCH_SIZE)
        config = load_pipeline_config(args.config, batch_size=batch_size)
        pipeline = MongoDBPipeline(config)
        try:
            result = pipeline.execute()
            logger.info(
                "Completed MongoDB run %s: %s records, %s batches, %s malformed, %.3fs",
                result.run_id,
                result.total_records_processed,
                result.non_empty_batches,
                result.malformed_record_count,
                result.runtime_seconds,
            )
            if not args.skip_report:
                print_run_report(pipeline.pg_connector.get_connection(), result.run_id)
        finally:
            pipeline.close()

    if selected_pipeline == "pig":
        batch_size = args.batch_size or prompt_batch_size(DEFAULT_BATCH_SIZE)
        config = load_pig_config(args.config, batch_size=batch_size)
        pipeline = PigPipeline(config)
        try:
            result = pipeline.execute()
            logger.info(
                "Completed Pig run %s: %s records, %s batches, %s malformed, %.3fs",
                result.run_id,
                result.total_records_processed,
                result.non_empty_batches,
                result.malformed_record_count,
                result.runtime_seconds,
            )
            if not args.skip_report:
                print_run_report(pipeline.pg_connector.get_connection(), result.run_id)
        finally:
            pipeline.close()


def select_pipeline_interactively() -> str:
    if not sys.stdin.isatty() or not sys.stdout.isatty():
        raise SystemExit(
            "Interactive pipeline selection requires a terminal. "
            "Use --pipeline mongodb, --pipeline pig, --pipeline mapreduce, or --pipeline hive."
        )

    selected_pipeline = curses.wrapper(_pipeline_menu)
    if selected_pipeline is None:
        raise SystemExit("Pipeline selection cancelled.")
    return selected_pipeline


def prompt_batch_size(default: int = DEFAULT_BATCH_SIZE) -> int:
    if not sys.stdin.isatty() or not sys.stdout.isatty():
        return default

    while True:
        raw_value = input(f"Batch size [{default:,}]: ").strip().replace(",", "")
        if raw_value == "":
            return default
        try:
            batch_size = int(raw_value)
        except ValueError:
            print("Please enter a positive integer batch size.")
            continue
        if batch_size <= 0:
            print("Batch size must be greater than 0.")
            continue
        return batch_size


def _pipeline_menu(stdscr) -> str | None:
    try:
        curses.curs_set(0)
    except curses.error:
        pass

    stdscr.keypad(True)
    selected_index = 0

    while True:
        stdscr.erase()
        _safe_addstr(stdscr, 1, 2, "Select ETL pipeline")
        _safe_addstr(stdscr, 2, 2, "Use Up/Down arrows and Enter. Press q to quit.")

        for index, pipeline_name in enumerate(PIPELINES):
            status = "implemented" if pipeline_name in IMPLEMENTED_PIPELINES else "not implemented yet"
            label = f"{PIPELINE_LABELS[pipeline_name]:<12} ({status})"
            marker = "> " if index == selected_index else "  "
            attr = curses.A_REVERSE if index == selected_index else curses.A_NORMAL
            _safe_addstr(stdscr, 4 + index, 4, marker + label, attr)

        stdscr.refresh()
        key = stdscr.getch()

        if key in (curses.KEY_UP, ord("k")):
            selected_index = (selected_index - 1) % len(PIPELINES)
        elif key in (curses.KEY_DOWN, ord("j")):
            selected_index = (selected_index + 1) % len(PIPELINES)
        elif key in (curses.KEY_ENTER, 10, 13):
            return PIPELINES[selected_index]
        elif key in (ord("q"), 27):
            return None


def _safe_addstr(stdscr, row: int, col: int, text: str, attr: int = curses.A_NORMAL) -> None:
    height, width = stdscr.getmaxyx()
    if row >= height or col >= width:
        return
    stdscr.addstr(row, col, text[: max(0, width - col - 1)], attr)


if __name__ == "__main__":
    main()

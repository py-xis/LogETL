from __future__ import annotations

import logging
import os
import shutil
import subprocess
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from uuid import UUID, uuid4

from dotenv import dotenv_values

from database.pg_connect import PGConnect
from database.pg_create_tables import create_reporting_tables
from database.pg_results import (
    complete_run,
    fail_run,
    insert_batch_metadata,
    insert_daily_traffic_summary,
    insert_hourly_error_analysis,
    insert_run_start,
    insert_top_requested_resources,
)
from pipelines.Pipeline import Pipeline

PROJECT_ROOT = Path(__file__).resolve().parents[2]
DEFAULT_CONFIG_FILE = PROJECT_ROOT / ".config"
PIPELINE_NAME = "mapreduce"
MAPREDUCE_RUN_ROOT = Path("/tmp/logetl/mapreduce_runs")
DEFAULT_JAR_PATH = PROJECT_ROOT / "pipelines" / "mapreduce" / "logetl-mapreduce.jar"
DEFAULT_MAIN_CLASS = "LogETL"

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class MapReducePipelineConfig:
    input_paths: tuple[Path, ...]
    jar_path: Path
    hadoop_bin: str = "hadoop"
    main_class: str = DEFAULT_MAIN_CLASS


@dataclass(frozen=True)
class MapReducePipelineResult:
    run_id: UUID
    batch_size: int
    non_empty_batches: int
    total_records_processed: int
    malformed_record_count: int
    runtime_seconds: float


def load_mapreduce_config(
    config_file: Path = DEFAULT_CONFIG_FILE,
    *,
    batch_size: int | None = None,
) -> MapReducePipelineConfig:
    settings = dotenv_values(config_file) if config_file.exists() else {}
    if batch_size is not None and batch_size <= 0:
        raise ValueError("Batch size must be greater than 0.")

    paths = tuple(
        (PROJECT_ROOT / path).resolve()
        for path in (
            settings.get("JULY_LOG", "data/raw/access_log_Jul95.txt"),
            settings.get("AUG_LOG", "data/raw/access_log_Aug95.txt"),
        )
        if path
    )
    if len(paths) != 2:
        raise ValueError("MapReduce pipeline requires both JULY_LOG and AUG_LOG in .config.")
    missing_paths = [str(path) for path in paths if not path.exists()]
    if missing_paths:
        raise FileNotFoundError(f"Input log file(s) not found: {', '.join(missing_paths)}")

    jar_setting = os.getenv("MAPREDUCE_JAR") or settings.get("MAPREDUCE_JAR")
    jar_path = (PROJECT_ROOT / jar_setting).resolve() if jar_setting else DEFAULT_JAR_PATH

    return MapReducePipelineConfig(
        input_paths=paths,
        jar_path=jar_path,
        hadoop_bin=os.getenv("HADOOP_BIN") or settings.get("HADOOP_BIN") or "hadoop",
        main_class=os.getenv("MAPREDUCE_MAIN_CLASS")
        or settings.get("MAPREDUCE_MAIN_CLASS")
        or DEFAULT_MAIN_CLASS,
    )


class MapReducePipeline(Pipeline):
    def __init__(
        self,
        config: MapReducePipelineConfig | None = None,
        *,
        pg_connector: PGConnect | None = None,
    ) -> None:
        self.config = config or load_mapreduce_config()
        self.pg_connector = pg_connector or PGConnect()

    def execute(self, *, queries: frozenset[str] | None = None) -> MapReducePipelineResult:
        queries = queries or frozenset(("daily", "resources", "hourly"))
        if not self.config.jar_path.exists():
            raise FileNotFoundError(
                f"MapReduce jar not found: {self.config.jar_path}. "
                "Compile pipelines/mapreduce/java/LogETL.java first."
            )

        pg_conn = self.pg_connector.get_connection()
        create_reporting_tables(pg_conn)

        run_id = uuid4()
        run_dir = MAPREDUCE_RUN_ROOT / str(run_id)
        output_dir = run_dir / "outputs"

        started_at = datetime.now(UTC)
        insert_run_start(
            pg_conn,
            run_id=run_id,
            pipeline_name=PIPELINE_NAME,
            started_at=started_at,
            batch_size=batch_size_from_totals(0, 0),
        )

        try:
            run_dir.mkdir(parents=True, exist_ok=False)
            self._run_all_jobs(output_dir, queries)

            completed_at = datetime.now(UTC)
            batch_rows = self._load_batches(output_dir, run_id, started_at, completed_at)
            non_empty_batches = len(batch_rows)
            total_records_processed = sum(row[4] for row in batch_rows)
            malformed_record_count = sum(row[5] for row in batch_rows)
            last_batch_id = max((row[1] for row in batch_rows), default=0)

            for row in batch_rows:
                insert_batch_metadata(
                    pg_conn,
                    run_id=row[0],
                    batch_id=row[1],
                    started_at=row[2],
                    completed_at=row[3],
                    record_count=row[4],
                    malformed_record_count=row[5],
                )

            executed_at = completed_at
            if "daily" in queries:
                insert_daily_traffic_summary(
                    pg_conn,
                    self._load_daily(output_dir, run_id, "batch", executed_at),
                )
                insert_daily_traffic_summary(
                    pg_conn,
                    self._load_daily(
                        output_dir, run_id, "final", executed_at, final_batch_id=last_batch_id
                    ),
                )
            if "resources" in queries:
                insert_top_requested_resources(
                    pg_conn,
                    self._load_resources(output_dir, run_id, "batch", executed_at),
                )
                insert_top_requested_resources(
                    pg_conn,
                    self._load_resources(
                        output_dir, run_id, "final", executed_at, final_batch_id=last_batch_id
                    ),
                )
            if "hourly" in queries:
                insert_hourly_error_analysis(
                    pg_conn,
                    self._load_hourly(output_dir, run_id, "batch", executed_at),
                )
                insert_hourly_error_analysis(
                    pg_conn,
                    self._load_hourly(
                        output_dir, run_id, "final", executed_at, final_batch_id=last_batch_id
                    ),
                )

            completed_after_load = datetime.now(UTC)
            runtime_seconds = (completed_after_load - started_at).total_seconds()
            batch_size = batch_size_from_totals(total_records_processed, non_empty_batches)
            complete_run(
                pg_conn,
                run_id=run_id,
                completed_at=completed_after_load,
                runtime_seconds=runtime_seconds,
                batch_size=batch_size,
                non_empty_batches=non_empty_batches,
                total_records_processed=total_records_processed,
                malformed_record_count=malformed_record_count,
            )

            return MapReducePipelineResult(
                run_id=run_id,
                batch_size=batch_size,
                non_empty_batches=non_empty_batches,
                total_records_processed=total_records_processed,
                malformed_record_count=malformed_record_count,
                runtime_seconds=runtime_seconds,
            )
        except Exception:
            failed_at = datetime.now(UTC)
            fail_run(
                pg_conn,
                run_id=run_id,
                completed_at=failed_at,
                runtime_seconds=(failed_at - started_at).total_seconds(),
            )
            raise

    def close(self) -> None:
        self.pg_connector.close()

    def _run_all_jobs(self, output_dir: Path, queries: frozenset[str]) -> None:
        if output_dir.exists():
            shutil.rmtree(output_dir)
        output_dir.mkdir(parents=True, exist_ok=True)

        self._run_job("batches", "batch", output_dir / "batches")
        if "daily" in queries:
            self._run_job("daily", "batch", output_dir / "daily_batch")
            self._run_job("daily", "final", output_dir / "daily_final")
        if "resources" in queries:
            self._run_job("resources", "batch", output_dir / "resources_batch")
            self._run_job("resources", "final", output_dir / "resources_final")
        if "hourly" in queries:
            self._run_job("hourly", "batch", output_dir / "hourly_batch")
            self._run_job("hourly", "final", output_dir / "hourly_final")

    def _run_job(self, query: str, scope: str, output_path: Path) -> None:
        if output_path.exists():
            shutil.rmtree(output_path)

        log_path = output_path.parent / f"{query}_{scope}.log"
        logger.info("Running MapReduce job %s/%s; log: %s", query, scope, log_path)
        command = [
            self.config.hadoop_bin,
            "jar",
            str(self.config.jar_path),
            self.config.main_class,
            query,
            scope,
            self.config.input_paths[0].as_uri(),
            self.config.input_paths[1].as_uri(),
            output_path.as_uri(),
        ]
        with log_path.open("w", encoding="utf-8") as log_file:
            subprocess.run(
                command,
                check=True,
                stdout=log_file,
                stderr=subprocess.STDOUT,
            )

    def _load_batches(
        self,
        output_dir: Path,
        run_id: UUID,
        started_at: datetime,
        completed_at: datetime,
    ) -> list[tuple]:
        rows = []
        for fields in _read_tsv_output(output_dir / "batches"):
            rows.append(
                (
                    run_id,
                    int(fields[0]),
                    started_at,
                    completed_at,
                    int(fields[1]),
                    int(fields[2]),
                )
            )
        return rows

    def _load_daily(
        self,
        output_dir: Path,
        run_id: UUID,
        scope: str,
        executed_at: datetime,
        *,
        final_batch_id: int | None = None,
    ) -> list[tuple]:
        rows = []
        path = output_dir / ("daily_batch" if scope == "batch" else "daily_final")
        for fields in _read_tsv_output(path):
            if scope == "batch":
                batch_id, log_date, status_code, request_count, total_bytes = fields
            else:
                log_date, status_code, request_count, total_bytes = fields
                batch_id = final_batch_id
            rows.append(
                (
                    run_id,
                    PIPELINE_NAME,
                    scope,
                    int(batch_id),
                    executed_at,
                    _parse_log_date(log_date),
                    int(status_code),
                    int(request_count),
                    int(total_bytes),
                )
            )
        return rows

    def _load_resources(
        self,
        output_dir: Path,
        run_id: UUID,
        scope: str,
        executed_at: datetime,
        *,
        final_batch_id: int | None = None,
    ) -> list[tuple]:
        rows = []
        ranks_by_batch: dict[int, int] = {}
        path = output_dir / ("resources_batch" if scope == "batch" else "resources_final")

        for fields in _read_tsv_output(path):
            if scope == "batch":
                batch_id, resource_path, request_count, total_bytes, host_count = fields
                batch_id = int(batch_id)
            else:
                resource_path, request_count, total_bytes, host_count = fields
                batch_id = int(final_batch_id)

            ranks_by_batch[batch_id] = ranks_by_batch.get(batch_id, 0) + 1
            rows.append(
                (
                    run_id,
                    PIPELINE_NAME,
                    scope,
                    batch_id,
                    executed_at,
                    resource_path,
                    ranks_by_batch[batch_id],
                    int(request_count),
                    int(total_bytes),
                    int(host_count),
                )
            )
        return rows

    def _load_hourly(
        self,
        output_dir: Path,
        run_id: UUID,
        scope: str,
        executed_at: datetime,
        *,
        final_batch_id: int | None = None,
    ) -> list[tuple]:
        rows = []
        path = output_dir / ("hourly_batch" if scope == "batch" else "hourly_final")
        for fields in _read_tsv_output(path):
            if scope == "batch":
                (
                    batch_id,
                    log_date,
                    log_hour,
                    error_count,
                    total_count,
                    error_rate,
                    host_count,
                ) = fields
            else:
                log_date, log_hour, error_count, total_count, error_rate, host_count = fields
                batch_id = final_batch_id
            rows.append(
                (
                    run_id,
                    PIPELINE_NAME,
                    scope,
                    int(batch_id),
                    executed_at,
                    _parse_log_date(log_date),
                    int(log_hour),
                    int(error_count),
                    int(total_count),
                    float(error_rate),
                    int(host_count),
                )
            )
        return rows


def _read_tsv_output(path: Path) -> list[list[str]]:
    rows = []
    if not path.exists():
        return rows
    for output_file in sorted(path.iterdir()):
        if not output_file.is_file() or output_file.name.startswith(("_", ".")):
            continue
        with output_file.open("r", encoding="utf-8") as file:
            for line in file:
                rows.append(line.rstrip("\n").split("\t"))
    return rows


def _parse_log_date(value: str):
    return datetime.strptime(value, "%d/%b/%Y").date()


def batch_size_from_totals(total_records: int, batch_count: int) -> int:
    if batch_count == 0:
        return 1
    return max(1, round(total_records / batch_count))

from __future__ import annotations

import getpass
import logging
import os
import shutil
import socket
import subprocess
import time
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from uuid import UUID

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

try:
    from uuid import uuid7 as builtin_uuid7
except ImportError:
    builtin_uuid7 = None

PROJECT_ROOT = Path(__file__).resolve().parents[2]
DEFAULT_CONFIG_FILE = PROJECT_ROOT / ".config"
PIPELINE_NAME = "hive"
HIVE_SCRIPT = PROJECT_ROOT / "pipelines" / "hive" / "scripts" / "logetl.hql"
HIVE_RUN_ROOT = Path("/tmp/logetl/hive_runs")

logger = logging.getLogger(__name__)


def new_uuid7() -> UUID:
    if builtin_uuid7 is not None:
        return builtin_uuid7()
    import secrets
    timestamp_ms = time.time_ns() // 1_000_000
    random_a = secrets.randbits(12)
    random_b = secrets.randbits(62)
    value = (timestamp_ms & ((1 << 48) - 1)) << 80
    value |= 0x7 << 76
    value |= random_a << 64
    value |= 0b10 << 62
    value |= random_b
    return UUID(int=value)


def _default_hive_bin() -> str:
    candidate = Path.home() / "apache-hive-4.1.0-bin" / "bin" / "beeline"
    if candidate.exists():
        return str(candidate)
    return "beeline"


def _default_hiveserver2_bin() -> str:
    candidate = Path.home() / "apache-hive-4.1.0-bin" / "bin" / "hiveserver2"
    if candidate.exists():
        return str(candidate)
    return "hiveserver2"



def _port_open(port: int) -> bool:
    try:
        with socket.create_connection(("127.0.0.1", port), timeout=2):
            return True
    except OSError:
        return False


def _wait_for_port(port: int, timeout: int = 180) -> None:
    deadline = time.time() + timeout
    while time.time() < deadline:
        if _port_open(port):
            return
        time.sleep(3)
    raise RuntimeError(f"HiveServer2 did not become ready on port {port} within {timeout}s")


@dataclass(frozen=True)
class HivePipelineConfig:
    input_paths: tuple[Path, ...]
    hive_bin: str = "beeline"
    hiveserver2_bin: str = "hiveserver2"


@dataclass(frozen=True)
class HivePipelineResult:
    run_id: UUID
    batch_size: int
    non_empty_batches: int
    total_records_processed: int
    malformed_record_count: int
    runtime_seconds: float


def load_hive_config(
    config_file: Path = DEFAULT_CONFIG_FILE,
    *,
    batch_size: int | None = None,
) -> HivePipelineConfig:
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
        raise ValueError("Hive pipeline requires both JULY_LOG and AUG_LOG in .config.")
    missing = [str(p) for p in paths if not p.exists()]
    if missing:
        raise FileNotFoundError(f"Input log file(s) not found: {', '.join(missing)}")

    return HivePipelineConfig(
        input_paths=paths,
        hive_bin=os.getenv("HIVE_BIN") or settings.get("HIVE_BIN") or _default_hive_bin(),
        hiveserver2_bin=os.getenv("HIVESERVER2_BIN") or settings.get("HIVESERVER2_BIN") or _default_hiveserver2_bin(),
    )


class HivePipeline(Pipeline):
    def __init__(
        self,
        config: HivePipelineConfig | None = None,
        *,
        pg_connector: PGConnect | None = None,
    ) -> None:
        self.config = config or load_hive_config()
        self.pg_connector = pg_connector or PGConnect()

    def execute(self, *, queries: frozenset[str] | None = None) -> HivePipelineResult:
        queries = queries or frozenset(("daily", "resources", "hourly"))
        pg_conn = self.pg_connector.get_connection()
        create_reporting_tables(pg_conn)

        run_id = new_uuid7()
        run_dir = HIVE_RUN_ROOT / str(run_id)
        output_dir = run_dir / "outputs"
        # Table name suffix: must be a valid Hive identifier (no hyphens)
        run_token = "r" + run_id.hex[:12]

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
            output_dir.mkdir(parents=True, exist_ok=True)
            self._run_hive(run_dir, output_dir, run_token)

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

            return HivePipelineResult(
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

    def _ensure_hdfs_inputs(self, hdfs_base: str = "/logetl/input") -> tuple[str, str]:
        jul_hdfs = f"{hdfs_base}/jul"
        aug_hdfs = f"{hdfs_base}/aug"
        for local_path, hdfs_dir in [
            (self.config.input_paths[0], jul_hdfs),
            (self.config.input_paths[1], aug_hdfs),
        ]:
            hdfs_file = f"{hdfs_dir}/{local_path.name}"
            exists = subprocess.run(
                ["hdfs", "dfs", "-test", "-e", hdfs_file],
                capture_output=True,
            )
            if exists.returncode != 0:
                logger.info("Uploading %s to HDFS %s", local_path.name, hdfs_dir)
                subprocess.run(["hdfs", "dfs", "-mkdir", "-p", hdfs_dir], check=True, capture_output=True)
                subprocess.run(["hdfs", "dfs", "-put", str(local_path), hdfs_dir], check=True, capture_output=True)
            else:
                logger.info("HDFS input already present: %s", hdfs_file)
        return jul_hdfs, aug_hdfs

    def _run_hive(self, run_dir: Path, output_dir: Path, run_token: str) -> None:
        jul_hdfs, aug_hdfs = self._ensure_hdfs_inputs()

        template = HIVE_SCRIPT.read_text(encoding="utf-8")
        hql = (
            template
            .replace("${run_token}", run_token)
            .replace("${jul_stage}", jul_hdfs)
            .replace("${aug_stage}", aug_hdfs)
            .replace("${output_dir}", str(output_dir))
        )

        hql_file = run_dir / "run.hql"
        hql_file.write_text(hql, encoding="utf-8")

        hs2_log = run_dir / "hiveserver2.log"
        beeline_log = run_dir / "hive.log"

        default_port = 10000
        hs2_proc = None

        if _port_open(default_port):
            port = default_port
            logger.info("Reusing HiveServer2 already running on port %d", port)
        else:
            port = default_port
            logger.info("Starting HiveServer2 on port %d; log: %s", port, hs2_log)
            with hs2_log.open("w", encoding="utf-8") as hs2_out:
                hs2_proc = subprocess.Popen(
                    [
                        self.config.hiveserver2_bin,
                        "--hiveconf", "hive.server2.thrift.bind.host=127.0.0.1",
                        "--hiveconf", f"hive.server2.thrift.port={port}",
                    ],
                    cwd=str(PROJECT_ROOT),
                    stdout=hs2_out,
                    stderr=subprocess.STDOUT,
                )
            _wait_for_port(port)

        try:
            logger.info("HiveServer2 ready; running HQL; log: %s", beeline_log)
            with beeline_log.open("w", encoding="utf-8") as beeline_out:
                subprocess.run(
                    [
                        self.config.hive_bin,
                        "-u", f"jdbc:hive2://127.0.0.1:{port}",
                        "-n", getpass.getuser(),
                        "--silent=true",
                        "-f", str(hql_file),
                    ],
                    check=True,
                    cwd=str(PROJECT_ROOT),
                    stdout=beeline_out,
                    stderr=subprocess.STDOUT,
                )
        finally:
            if hs2_proc is not None:
                hs2_proc.terminate()
                try:
                    hs2_proc.wait(timeout=30)
                except subprocess.TimeoutExpired:
                    hs2_proc.kill()

    def _load_batches(
        self,
        output_dir: Path,
        run_id: UUID,
        started_at: datetime,
        completed_at: datetime,
    ) -> list[tuple]:
        rows = []
        for fields in _read_tsv_output(output_dir / "batches"):
            rows.append((
                run_id,
                int(fields[0]),
                started_at,
                completed_at,
                int(fields[1]),
                int(fields[2]),
            ))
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
            rows.append((
                run_id,
                PIPELINE_NAME,
                scope,
                int(batch_id),
                executed_at,
                _parse_log_date(log_date),
                int(status_code),
                int(request_count),
                int(total_bytes),
            ))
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
            rows.append((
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
            ))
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
                batch_id, log_date, log_hour, error_count, total_count, error_rate, host_count = fields
            else:
                log_date, log_hour, error_count, total_count, error_rate, host_count = fields
                batch_id = final_batch_id
            rows.append((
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
            ))
        return rows


def _read_tsv_output(path: Path) -> list[list[str]]:
    rows = []
    if not path.exists():
        return rows
    for f in sorted(path.iterdir()):
        if not f.is_file() or f.name.startswith(("_", ".")):
            continue
        with f.open("r", encoding="utf-8") as fh:
            for line in fh:
                stripped = line.rstrip("\n")
                if stripped:
                    rows.append(stripped.split("\t"))
    return rows


def _parse_log_date(value: str):
    return datetime.strptime(value, "%d/%b/%Y").date()


def batch_size_from_totals(total_records: int, batch_count: int) -> int:
    if batch_count == 0:
        return 1
    return max(1, round(total_records / batch_count))

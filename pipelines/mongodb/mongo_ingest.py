from __future__ import annotations

import logging
import os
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
from pipelines.log_parser import parse_log_line
from pipelines.mongodb.mongo_connect import MongoConnect
from pipelines.mongodb.query_pipelines import (
    daily_traffic_summary,
    hourly_error_analysis,
    top_requested_resources,
)

try:
    from uuid import uuid7 as make_uuid
except ImportError:  # Python 3.13 does not have uuid7 yet.
    make_uuid = uuid4


PROJECT_ROOT = Path(__file__).resolve().parents[2]
DEFAULT_CONFIG_FILE = PROJECT_ROOT / ".config"
DEFAULT_BATCH_SIZE = 10_000
PIPELINE_NAME = "mongodb"

DEFAULT_MONGO_DATABASE = "logetl"
DEFAULT_MONGO_COLLECTION = "web_logs"
DEFAULT_MONGO_RESULTS_COLLECTION = "web_logs_results"

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class MongoPipelineConfig:
    batch_size: int
    input_paths: tuple[Path, ...]
    mongo_database: str = DEFAULT_MONGO_DATABASE
    mongo_collection: str = DEFAULT_MONGO_COLLECTION
    mongo_results_collection: str = DEFAULT_MONGO_RESULTS_COLLECTION


@dataclass(frozen=True)
class MongoPipelineResult:
    run_id: UUID
    batch_size: int
    non_empty_batches: int
    total_records_processed: int
    malformed_record_count: int
    runtime_seconds: float


def load_pipeline_config(
    config_file: Path = DEFAULT_CONFIG_FILE,
    *,
    batch_size: int | None = None,
    input_paths: tuple[Path, ...] | None = None,
) -> MongoPipelineConfig:
    settings = dotenv_values(config_file) if config_file.exists() else {}
    env_settings = dotenv_values(PROJECT_ROOT / ".env")

    resolved_batch_size = batch_size or int(settings.get("BATCH_SIZE") or DEFAULT_BATCH_SIZE)
    if resolved_batch_size <= 0:
        raise ValueError("Batch size must be greater than 0.")

    if input_paths is None:
        input_paths = (
            Path(settings.get("JULY_LOG", "data/raw/access_log_Jul95.txt")),
            Path(settings.get("AUG_LOG", "data/raw/access_log_Aug95.txt")),
        )
    paths = tuple((PROJECT_ROOT / path).resolve() for path in input_paths)

    missing_paths = [str(path) for path in paths if not path.exists()]
    if missing_paths:
        raise FileNotFoundError(f"Input log file(s) not found: {', '.join(missing_paths)}")

    return MongoPipelineConfig(
        batch_size=resolved_batch_size,
        input_paths=paths,
        mongo_database=_config_value(settings, env_settings, "MONGO_DATABASE", DEFAULT_MONGO_DATABASE),
        mongo_collection=_config_value(settings, env_settings, "MONGO_COLLECTION", DEFAULT_MONGO_COLLECTION),
        mongo_results_collection=_config_value(
            settings,
            env_settings,
            "MONGO_RESULTS_COLLECTION",
            DEFAULT_MONGO_RESULTS_COLLECTION,
        ),
    )


def _config_value(settings: dict, env_settings: dict, key: str, default: str) -> str:
    return os.getenv(key) or settings.get(key) or env_settings.get(key) or default


def iter_log_batches(input_paths: tuple[Path, ...], batch_size: int):
    batch = []
    global_line_number = 0

    for input_path in input_paths:
        with input_path.open("r", encoding="latin-1", errors="replace") as log_file:
            for source_line_number, line in enumerate(log_file, start=1):
                global_line_number += 1
                batch.append(
                    {
                        "source_file": str(input_path),
                        "source_line_number": source_line_number,
                        "global_line_number": global_line_number,
                        "text": line,
                    }
                )
                if len(batch) == batch_size:
                    yield batch
                    batch = []

    if batch:
        yield batch


class MongoDBPipeline:
    def __init__(self, config: MongoPipelineConfig | None = None) -> None:
        self.config = config or load_pipeline_config()
        self.mongo_connector = MongoConnect()
        self.pg_connector = PGConnect()

    def execute(self) -> MongoPipelineResult:
        mongo_client = self.mongo_connector.get_connection()
        pg_conn = self.pg_connector.get_connection()
        create_reporting_tables(pg_conn)

        logs = mongo_client[self.config.mongo_database][self.config.mongo_collection]
        results = mongo_client[self.config.mongo_database][
            self.config.mongo_results_collection
        ]

        run_id = make_uuid()
        run_id_text = str(run_id)
        started_at = datetime.now(UTC)

        insert_run_start(
            pg_conn,
            run_id=run_id,
            pipeline_name=PIPELINE_NAME,
            started_at=started_at,
            batch_size=self.config.batch_size,
        )

        total_records = 0
        total_malformed = 0
        batch_count = 0

        try:
            for batch_id, batch in enumerate(
                iter_log_batches(self.config.input_paths, self.config.batch_size),
                start=1,
            ):
                batch_started_at = datetime.now(UTC)
                batch_uuid = str(make_uuid())
                docs, malformed_count = build_batch_documents(
                    batch,
                    run_id_text=run_id_text,
                    batch_id=batch_id,
                    batch_uuid=batch_uuid,
                    ingested_at=batch_started_at,
                )

                if docs:
                    logs.insert_many(docs, ordered=False)

                batch_completed_at = datetime.now(UTC)
                insert_batch_metadata(
                    pg_conn,
                    run_id=run_id,
                    batch_id=batch_id,
                    started_at=batch_started_at,
                    completed_at=batch_completed_at,
                    record_count=len(batch),
                    malformed_record_count=malformed_count,
                )

                batch_results = run_batch_queries(logs, run_id_text, batch_id)
                save_query_results(
                    results,
                    pg_conn,
                    run_id=run_id,
                    run_id_text=run_id_text,
                    result_scope="batch",
                    batch_id=batch_id,
                    query_results=batch_results,
                )

                batch_count += 1
                total_records += len(batch)
                total_malformed += malformed_count

                logger.info(
                    "Finished MongoDB batch %s: %s records, %s malformed",
                    batch_id,
                    len(batch),
                    malformed_count,
                )

            if batch_count:
                final_results = run_final_queries(results, run_id_text)
                save_query_results(
                    results,
                    pg_conn,
                    run_id=run_id,
                    run_id_text=run_id_text,
                    result_scope="final",
                    batch_id=batch_count,
                    query_results=final_results,
                )

            completed_at = datetime.now(UTC)
            runtime_seconds = (completed_at - started_at).total_seconds()
            complete_run(
                pg_conn,
                run_id=run_id,
                completed_at=completed_at,
                runtime_seconds=runtime_seconds,
                batch_size=self.config.batch_size,
                non_empty_batches=batch_count,
                total_records_processed=total_records,
                malformed_record_count=total_malformed,
            )

            return MongoPipelineResult(
                run_id=run_id,
                batch_size=self.config.batch_size,
                non_empty_batches=batch_count,
                total_records_processed=total_records,
                malformed_record_count=total_malformed,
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
        self.mongo_connector.close()
        self.pg_connector.close()


def build_batch_documents(
    batch: list[dict],
    *,
    run_id_text: str,
    batch_id: int,
    batch_uuid: str,
    ingested_at: datetime,
) -> tuple[list[dict], int]:
    docs = []
    malformed_count = 0

    for raw_record in batch:
        parsed = parse_log_line(raw_record["text"])
        doc = {
            "run_id": run_id_text,
            "batch_id": batch_id,
            "batch_uuid": batch_uuid,
            "source_file": raw_record["source_file"],
            "source_line_number": raw_record["source_line_number"],
            "global_line_number": raw_record["global_line_number"],
            "ingested_at": ingested_at,
            "valid": parsed.valid,
            **parsed.data,
        }
        if not parsed.valid:
            malformed_count += 1
            doc["parse_error"] = parsed.parse_error
        docs.append(doc)

    return docs, malformed_count


def run_batch_queries(logs, run_id_text: str, batch_id: int) -> dict[str, list[dict]]:
    match_filter = {"run_id": run_id_text, "valid": True, "batch_id": batch_id}
    return {
        "daily": list(
            logs.aggregate(
                daily_traffic_summary.build_pipeline(match_filter),
                allowDiskUse=True,
            )
        ),
        "resources": list(
            logs.aggregate(
                top_requested_resources.build_pipeline(
                    match_filter,
                    limit=None,
                    include_distinct_hosts=True,
                ),
                allowDiskUse=True,
            )
        ),
        "hourly": list(
            logs.aggregate(
                hourly_error_analysis.build_pipeline(
                    match_filter,
                    include_error_hosts=True,
                ),
                allowDiskUse=True,
            )
        ),
    }


def run_final_queries(results, run_id_text: str) -> dict[str, list[dict]]:
    daily_filter = {
        "run_id": run_id_text,
        "query_name": daily_traffic_summary.QUERY_NAME,
        "result_scope": "batch",
    }
    resources_filter = {
        "run_id": run_id_text,
        "query_name": top_requested_resources.QUERY_NAME,
        "result_scope": "batch",
    }
    hourly_filter = {
        "run_id": run_id_text,
        "query_name": hourly_error_analysis.QUERY_NAME,
        "result_scope": "batch",
    }

    return {
        "daily": list(
            results.aggregate(
                daily_traffic_summary.build_final_from_batch_results_pipeline(
                    daily_filter
                ),
                allowDiskUse=True,
            )
        ),
        "resources": list(
            results.aggregate(
                top_requested_resources.build_final_from_batch_results_pipeline(
                    resources_filter
                ),
                allowDiskUse=True,
            )
        ),
        "hourly": list(
            results.aggregate(
                hourly_error_analysis.build_final_from_batch_results_pipeline(
                    hourly_filter
                ),
                allowDiskUse=True,
            )
        ),
    }


def save_query_results(
    results,
    pg_conn,
    *,
    run_id: UUID,
    run_id_text: str,
    result_scope: str,
    batch_id: int,
    query_results: dict[str, list[dict]],
) -> None:
    executed_at = datetime.now(UTC)

    daily_docs = store_result_docs(
        results, query_results["daily"], daily_traffic_summary.QUERY_NAME,
        run_id_text, result_scope, batch_id, executed_at
    )
    insert_daily_traffic_summary(
        pg_conn,
        daily_traffic_summary.to_postgres_rows(
            daily_docs,
            run_id=run_id,
            pipeline_name=PIPELINE_NAME,
            result_scope=result_scope,
            batch_id=batch_id,
            executed_at=executed_at,
        ),
    )

    ranked_resources = [
        {**doc, "request_rank": rank}
        for rank, doc in enumerate(query_results["resources"], start=1)
    ]
    resource_docs = store_result_docs(
        results, ranked_resources, top_requested_resources.QUERY_NAME,
        run_id_text, result_scope, batch_id, executed_at
    )
    insert_top_requested_resources(
        pg_conn,
        top_requested_resources.to_postgres_rows(
            resource_docs[:20],
            run_id=run_id,
            pipeline_name=PIPELINE_NAME,
            result_scope=result_scope,
            batch_id=batch_id,
            executed_at=executed_at,
        ),
    )

    hourly_docs = store_result_docs(
        results, query_results["hourly"], hourly_error_analysis.QUERY_NAME,
        run_id_text, result_scope, batch_id, executed_at
    )
    insert_hourly_error_analysis(
        pg_conn,
        hourly_error_analysis.to_postgres_rows(
            hourly_docs,
            run_id=run_id,
            pipeline_name=PIPELINE_NAME,
            result_scope=result_scope,
            batch_id=batch_id,
            executed_at=executed_at,
        ),
    )


def store_result_docs(
    results,
    docs: list[dict],
    query_name: str,
    run_id_text: str,
    result_scope: str,
    batch_id: int,
    executed_at: datetime,
) -> list[dict]:
    docs = add_result_metadata(
        docs,
        query_name=query_name,
        run_id_text=run_id_text,
        result_scope=result_scope,
        batch_id=batch_id,
        executed_at=executed_at,
    )
    replace_results(results, query_name, run_id_text, result_scope, batch_id, docs)
    return docs


def add_result_metadata(
    docs: list[dict],
    *,
    query_name: str,
    run_id_text: str,
    result_scope: str,
    batch_id: int,
    executed_at: datetime,
) -> list[dict]:
    return [
        {
            **doc,
            "run_id": run_id_text,
            "pipeline_name": PIPELINE_NAME,
            "query_name": query_name,
            "result_scope": result_scope,
            "batch_id": batch_id,
            "executed_at": executed_at,
        }
        for doc in docs
    ]


def replace_results(
    results,
    query_name: str,
    run_id_text: str,
    result_scope: str,
    batch_id: int,
    docs: list[dict],
) -> None:
    results.delete_many(
        {
            "run_id": run_id_text,
            "query_name": query_name,
            "result_scope": result_scope,
            "batch_id": batch_id,
        }
    )
    if docs:
        results.insert_many(docs, ordered=False)


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(levelname)s:%(name)s:%(message)s")
    pipeline = MongoDBPipeline()
    try:
        result = pipeline.execute()
    finally:
        pipeline.close()

    logger.info(
        "Completed MongoDB run %s: %s records, %s batches, %s malformed, %.3fs",
        result.run_id,
        result.total_records_processed,
        result.non_empty_batches,
        result.malformed_record_count,
        result.runtime_seconds,
    )


if __name__ == "__main__":
    main()

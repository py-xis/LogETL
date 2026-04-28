from __future__ import annotations

from datetime import date
from uuid import UUID


QUERY_NAME = "daily_traffic_summary"


def build_pipeline(match_filter: dict) -> list[dict]:
    return [
        {"$match": match_filter},
        {
            "$group": {
                "_id": {
                    "log_date": "$log_date",
                    "status_code": "$status_code",
                },
                "request_count": {"$sum": 1},
                "total_bytes": {"$sum": "$bytes_transferred"},
            }
        },
        {
            "$project": {
                "_id": 0,
                "log_date": "$_id.log_date",
                "status_code": "$_id.status_code",
                "request_count": 1,
                "total_bytes": 1,
            }
        },
        {"$sort": {"log_date": 1, "status_code": 1}},
    ]


def build_final_from_batch_results_pipeline(match_filter: dict) -> list[dict]:
    return [
        {"$match": match_filter},
        {
            "$group": {
                "_id": {
                    "log_date": "$log_date",
                    "status_code": "$status_code",
                },
                "request_count": {"$sum": "$request_count"},
                "total_bytes": {"$sum": "$total_bytes"},
            }
        },
        {
            "$project": {
                "_id": 0,
                "log_date": "$_id.log_date",
                "status_code": "$_id.status_code",
                "request_count": 1,
                "total_bytes": 1,
            }
        },
        {"$sort": {"log_date": 1, "status_code": 1}},
    ]


def to_postgres_rows(
    docs: list[dict],
    *,
    run_id: UUID,
    pipeline_name: str,
    result_scope: str,
    batch_id: int,
    executed_at,
) -> list[tuple]:
    return [
        (
            run_id,
            pipeline_name,
            result_scope,
            batch_id,
            doc.get("executed_at", executed_at),
            date.fromisoformat(doc["log_date"]),
            int(doc["status_code"]),
            int(doc["request_count"]),
            int(doc["total_bytes"]),
        )
        for doc in docs
    ]

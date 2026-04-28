from __future__ import annotations

from datetime import date
from uuid import UUID


QUERY_NAME = "hourly_error_analysis"

ERROR_CONDITION = {
    "$and": [
        {"$gte": ["$status_code", 400]},
        {"$lte": ["$status_code", 599]},
    ]
}


def build_pipeline(
    match_filter: dict,
    *,
    include_error_hosts: bool = False,
) -> list[dict]:
    project_fields = {
        "_id": 0,
        "log_date": "$_id.log_date",
        "log_hour": "$_id.log_hour",
        "error_request_count": 1,
        "total_request_count": 1,
        "error_rate": {
            "$cond": [
                {"$eq": ["$total_request_count", 0]},
                0,
                {"$divide": ["$error_request_count", "$total_request_count"]},
            ]
        },
        "distinct_error_hosts": {
            "$size": {"$setDifference": ["$error_hosts", [None]]}
        },
    }
    if include_error_hosts:
        project_fields["error_hosts"] = {"$setDifference": ["$error_hosts", [None]]}

    return [
        {"$match": match_filter},
        {
            "$group": {
                "_id": {
                    "log_date": "$log_date",
                    "log_hour": "$log_hour",
                },
                "error_request_count": {
                    "$sum": {"$cond": [ERROR_CONDITION, 1, 0]}
                },
                "total_request_count": {"$sum": 1},
                "error_hosts": {
                    "$addToSet": {"$cond": [ERROR_CONDITION, "$host", None]}
                },
            }
        },
        {"$project": project_fields},
        {"$sort": {"log_date": 1, "log_hour": 1}},
    ]


def build_final_from_batch_results_pipeline(match_filter: dict) -> list[dict]:
    return [
        {"$match": match_filter},
        {
            "$group": {
                "_id": {
                    "log_date": "$log_date",
                    "log_hour": "$log_hour",
                },
                "error_request_count": {"$sum": "$error_request_count"},
                "total_request_count": {"$sum": "$total_request_count"},
                "host_sets": {"$push": {"$ifNull": ["$error_hosts", []]}},
            }
        },
        {
            "$project": {
                "_id": 0,
                "log_date": "$_id.log_date",
                "log_hour": "$_id.log_hour",
                "error_request_count": 1,
                "total_request_count": 1,
                "error_hosts": {
                    "$reduce": {
                        "input": "$host_sets",
                        "initialValue": [],
                        "in": {"$setUnion": ["$$value", "$$this"]},
                    }
                },
            }
        },
        {
            "$project": {
                "log_date": 1,
                "log_hour": 1,
                "error_request_count": 1,
                "total_request_count": 1,
                "error_rate": {
                    "$cond": [
                        {"$eq": ["$total_request_count", 0]},
                        0,
                        {"$divide": ["$error_request_count", "$total_request_count"]},
                    ]
                },
                "distinct_error_hosts": {"$size": "$error_hosts"},
            }
        },
        {"$sort": {"log_date": 1, "log_hour": 1}},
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
            int(doc["log_hour"]),
            int(doc["error_request_count"]),
            int(doc["total_request_count"]),
            float(doc["error_rate"]),
            int(doc["distinct_error_hosts"]),
        )
        for doc in docs
    ]

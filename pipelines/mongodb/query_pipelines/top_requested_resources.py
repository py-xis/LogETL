from __future__ import annotations

from uuid import UUID


QUERY_NAME = "top_requested_resources"


def build_pipeline(
    match_filter: dict,
    *,
    limit: int | None = 20,
    include_distinct_hosts: bool = False,
) -> list[dict]:
    project_fields = {
        "_id": 0,
        "resource_path": "$_id",
        "request_count": 1,
        "total_bytes": 1,
        "distinct_host_count": {"$size": "$distinct_hosts"},
    }
    if include_distinct_hosts:
        project_fields["distinct_hosts"] = "$distinct_hosts"

    pipeline = [
        {"$match": match_filter},
        {
            "$group": {
                "_id": "$resource_path",
                "request_count": {"$sum": 1},
                "total_bytes": {"$sum": "$bytes_transferred"},
                "distinct_hosts": {"$addToSet": "$host"},
            }
        },
        {"$project": project_fields},
        {"$sort": {"request_count": -1, "resource_path": 1}},
    ]
    if limit is not None:
        pipeline.append({"$limit": limit})
    return pipeline


def build_final_from_batch_results_pipeline(
    match_filter: dict,
    *,
    limit: int = 20,
) -> list[dict]:
    return [
        {"$match": match_filter},
        {
            "$group": {
                "_id": "$resource_path",
                "request_count": {"$sum": "$request_count"},
                "total_bytes": {"$sum": "$total_bytes"},
                "host_sets": {"$push": {"$ifNull": ["$distinct_hosts", []]}},
            }
        },
        {
            "$project": {
                "_id": 0,
                "resource_path": "$_id",
                "request_count": 1,
                "total_bytes": 1,
                "distinct_hosts": {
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
                "resource_path": 1,
                "request_count": 1,
                "total_bytes": 1,
                "distinct_host_count": {"$size": "$distinct_hosts"},
            }
        },
        {"$sort": {"request_count": -1, "resource_path": 1}},
        {"$limit": limit},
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
            doc["resource_path"],
            int(doc.get("request_rank", rank)),
            int(doc["request_count"]),
            int(doc["total_bytes"]),
            int(doc["distinct_host_count"]),
        )
        for rank, doc in enumerate(docs, start=1)
    ]

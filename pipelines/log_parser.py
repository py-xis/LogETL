from __future__ import annotations

import re
from dataclasses import dataclass
from datetime import datetime, timezone


LOG_PATTERN = re.compile(
    r'^(?P<host>\S+) \S+ \S+ \[(?P<timestamp>[^\]]+)\] '
    r'"(?P<request>[^"]*)" (?P<status_code>\d{3})(?: (?P<bytes>\S+))?$'
)

TIMESTAMP_FORMAT = "%d/%b/%Y:%H:%M:%S %z"


@dataclass(frozen=True)
class ParsedLogRecord:
    valid: bool
    data: dict
    parse_error: str | None = None


def parse_log_line(raw_line: str) -> ParsedLogRecord:
    line = raw_line.rstrip("\n")
    match = LOG_PATTERN.match(line)
    if match is None:
        return ParsedLogRecord(
            valid=False,
            data={"raw_line": line},
            parse_error="line did not match NASA HTTP log format",
        )

    parts = match.groupdict()
    timestamp_raw = parts["timestamp"]

    try:
        timestamp = datetime.strptime(timestamp_raw, TIMESTAMP_FORMAT).astimezone(timezone.utc)
    except ValueError:
        return ParsedLogRecord(
            valid=False,
            data={"raw_line": line},
            parse_error="timestamp did not match expected format",
        )

    log_date = timestamp.date().isoformat()
    log_hour = timestamp.hour

    try:
        status_code = int(parts["status_code"])
    except ValueError as exc:
        return ParsedLogRecord(
            valid=False,
            data={"raw_line": line},
            parse_error=f"invalid status code: {exc}",
        )

    raw_bytes = parts.get("bytes")
    try:
        bytes_transferred = 0 if raw_bytes in (None, "-") else int(raw_bytes)
    except ValueError as exc:
        return ParsedLogRecord(
            valid=False,
            data={"raw_line": line},
            parse_error=f"invalid bytes field: {exc}",
        )

    request_parts = parts["request"].split()
    if len(request_parts) < 2 or len(request_parts) > 3:
        return ParsedLogRecord(
            valid=False,
            data={"raw_line": line},
            parse_error="request field did not include method, resource path, and optional protocol",
        )

    method = request_parts[0]
    protocol_version = request_parts[2] if len(request_parts) == 3 else None
    resource_path = request_parts[1]

    return ParsedLogRecord(
        valid=True,
        data={
            "host": parts["host"],
            "timestamp": timestamp,
            "timestamp_raw": timestamp_raw,
            "log_date": log_date,
            "log_hour": log_hour,
            "http_method": method,
            "resource_path": resource_path,
            "protocol_version": protocol_version,
            "status_code": status_code,
            "bytes_transferred": bytes_transferred,
        },
    )

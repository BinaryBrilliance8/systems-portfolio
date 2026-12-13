"""Pure worker function: no queue database or queue lock access."""

import hashlib

from .core import canonical_json


def validate_job(payload: dict) -> dict:
    encoded = canonical_json(payload).encode("utf-8")
    return {"sha256": hashlib.sha256(encoded).hexdigest(),
            "fields": len(payload), "bytes": len(encoded)}


def execute_job(payload: dict) -> dict:
    """Built-in useful jobs; no arbitrary user code, shell commands or file paths."""
    task = payload.get("task", "validate_json")
    if task == "validate_json":
        return validate_job(payload)
    if task != "profile_records":
        raise ValueError("task must be validate_json or profile_records")
    records = payload.get("records")
    if not isinstance(records, list) or not 1 <= len(records) <= 1000:
        raise ValueError("records must contain 1..1000 JSON objects")
    columns = {}
    for row in records:
        if not isinstance(row, dict):
            raise ValueError("every record must be a JSON object")
        for key, value in row.items():
            if key not in columns:
                if len(columns) >= 100:
                    raise ValueError("at most 100 distinct columns are supported")
                columns[key] = {"present": 0, "nulls": 0, "types": {}}
            column = columns[key]
            column["present"] += 1
            if value is None:
                column["nulls"] += 1
            kind = ("null" if value is None else "boolean" if isinstance(value, bool)
                    else "integer" if isinstance(value, int) else "number" if isinstance(value, float)
                    else "string" if isinstance(value, str) else "array" if isinstance(value, list) else "object")
            column["types"][kind] = column["types"].get(kind, 0) + 1
    for column in columns.values():
        column["missing"] = len(records) - column["present"]
    return {"rows": len(records), "columns": columns,
            "sha256": hashlib.sha256(canonical_json(payload).encode()).hexdigest()}

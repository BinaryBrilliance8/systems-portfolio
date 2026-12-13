"""Admission constraints shared by the HTTP client and the broker."""
from __future__ import annotations

import json

from .core import _job_id, canonical_json

MAX_BATCH = 32
MAX_BATCH_BYTES = 65536


def freeze_batch(items: list[tuple[str, dict]], max_payload_bytes: int = 65536) -> list[tuple[str, dict]]:
    """Take a private copy and bound the whole batch before mailbox admission."""
    if not isinstance(items, list) or not 1 <= len(items) <= MAX_BATCH:
        raise ValueError(f"batch requires a list of 1..{MAX_BATCH} jobs")
    remaining = MAX_BATCH_BYTES
    frozen = []
    for pair in items:
        if not isinstance(pair, (tuple, list)) or len(pair) != 2:
            raise ValueError("each item must be a job ID and payload pair")
        job_id = _job_id(pair[0])
        encoded = canonical_json(pair[1], min(max_payload_bytes, remaining))
        remaining -= len(encoded.encode("utf-8"))
        frozen.append((job_id, json.loads(encoded)))
    return frozen

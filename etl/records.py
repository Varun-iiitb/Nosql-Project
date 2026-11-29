"""Plain data records passed between the controller, the pipelines and the store."""
from __future__ import annotations

import datetime as dt
from dataclasses import dataclass
from typing import Any


@dataclass
class BatchRecord:
    batch_id: int
    first_record_no: int
    record_count: int
    parsed_count: int
    malformed_count: int
    started_at: dt.datetime
    finished_at: dt.datetime
    duration_seconds: float


@dataclass
class QueryOutput:
    query_name: str
    scope: str
    rows: list[dict[str, Any]]
    duration_seconds: float
    executed_at: dt.datetime

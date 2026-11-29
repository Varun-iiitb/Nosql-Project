"""
Adapter interface: the same for all pipelines.

The controller (main.py -> etl/runner.py) drives every pipeline through these
steps and does all timing, batching and PostgreSQL loading itself, so the four
pipelines differ ONLY in where parsing / transformation / aggregation run:

    prepare(run_id)            reset the engine-side working data      (not timed)
    -- runtime clock starts: the tool starts reading the input ---------------
    load_batch(batch)          raw lines of one batch -> engine (unchanged)   } x n
    transform(batch)           engine parses / cleans / flags malformed       }
    batch_statistics()         engine's parsed / malformed count per batch
    run_queries(scopes, queries)  engine evaluates the selected queries (default Q1, Q2, Q3)
    -- controller writes everything to PostgreSQL and commits; clock stops ----
    close()

Row format of run_query(): a list of dicts whose keys are exactly
spec.QUERIES[name]["columns"]; for scope BATCH each dict also has "batch_id".
"""
from __future__ import annotations

import datetime as dt
import time
from abc import ABC, abstractmethod
from typing import Any, Iterable, Iterator

from etl import spec
from etl.batching import Batch
from etl.records import QueryOutput


class Pipeline(ABC):
    #: one of spec.PIPELINES
    name: str = ""

    def __init__(self, config: dict[str, Any]):
        self.config = config

    @abstractmethod
    def engine_version(self) -> str:
        """Human-readable engine name + version (stored with the run)."""

    @abstractmethod
    def prepare(self, run_id: str) -> None:
        """Connect and drop/recreate the engine-side working data for a new run."""

    @abstractmethod
    def load_batch(self, batch: Batch) -> None:
        """Raw Load: hand the batch's raw log lines, unchanged, to the engine."""

    @abstractmethod
    def transform(self, batch: Batch) -> None:
        """Transform: parse + clean the loaded batch inside the engine, flag malformed records."""

    @abstractmethod
    def batch_statistics(self) -> dict[int, tuple[int, int]]:
        """{batch_id: (parsed_count, malformed_count)}, counted by the engine."""

    @abstractmethod
    def run_query(self, query_name: str, scope: str) -> list[dict[str, Any]]:
        """Evaluate ONE mandatory query in the engine and return its rows."""

    def run_queries(self, scopes: Iterable[str],
                    queries: Iterable[str] | None = None) -> Iterator[QueryOutput]:
        """Run Queries: the selected queries (default Q1, Q2, Q3) for every scope, each one timed."""
        scopes = list(scopes)
        for query_name in spec.query_selection(None if queries is None else list(queries)):
            for scope in scopes:
                executed_at, t0 = dt.datetime.now(dt.timezone.utc), time.perf_counter()
                rows = self.run_query(query_name, scope)
                yield QueryOutput(query_name, scope, rows, time.perf_counter() - t0, executed_at)

    def close(self) -> None:  # pragma: no cover - optional
        pass

"""PostgreSQL result store: schema, run metadata and result loading."""
from __future__ import annotations

import datetime as dt
from typing import Any, Iterable

import psycopg

from etl import spec
from etl.config import PROJECT_DIR
from etl.records import BatchRecord, QueryOutput

SCHEMA_FILE = PROJECT_DIR / "sql" / "schema.sql"


def _as_date(value: Any) -> dt.date:
    return value if isinstance(value, dt.date) else dt.date.fromisoformat(str(value))


# column order of each result table after the common metadata columns
_RESULT_COLUMNS = {
    "q1_daily_traffic": ("log_date", "status_code", "request_count", "total_bytes"),
    "q2_top_resources": ("rank", "resource_path", "request_count", "total_bytes", "distinct_host_count"),
    "q3_hourly_errors": ("log_date", "log_hour", "error_request_count", "total_request_count",
                         "error_rate", "distinct_error_hosts"),
}
_CONVERT = {
    "log_date": _as_date, "status_code": int, "request_count": int, "total_bytes": int,
    "rank": int, "resource_path": str, "distinct_host_count": int, "log_hour": int,
    "error_request_count": int, "total_request_count": int, "error_rate": float,
    "distinct_error_hosts": int,
}


class ResultStore:
    def __init__(self, dsn: str):
        self.dsn = dsn
        # autocommit: every `with conn.transaction()` block is its own BEGIN ... COMMIT
        self.conn = psycopg.connect(dsn, autocommit=True)

    def close(self) -> None:
        self.conn.close()

    def ensure_schema(self) -> None:
        with self.conn.transaction():
            self.conn.execute(SCHEMA_FILE.read_text(encoding="utf-8"))

    # -- run lifecycle -----------------------------------------------------
    def start_run(self, run_id: str, pipeline: str, batch_size: int, input_files: Iterable[str],
                  engine_version: str, host_name: str,
                  queries: Iterable[str] = spec.QUERY_NAMES) -> None:
        with self.conn.transaction():
            self.conn.execute(
                """INSERT INTO runs (run_id, pipeline, status, batch_size, input_files,
                                        engine_version, host_name, queries, started_at)
                   VALUES (%s, %s, 'RUNNING', %s, %s, %s, %s, %s, now())""",
                (run_id, pipeline, batch_size, "\n".join(input_files), engine_version, host_name,
                 ",".join(queries)))

    def write_results(self, run_id: str, pipeline: str, batches: list[BatchRecord],
                      outputs: list[QueryOutput]) -> None:
        """Loads batches, query statistics and all result rows in ONE transaction."""
        with self.conn.transaction(), self.conn.cursor() as cur:
            cur.executemany(
                """INSERT INTO batches (run_id, batch_id, pipeline, first_record_no, record_count,
                                          parsed_count, malformed_count, started_at, finished_at,
                                          duration_seconds)
                   VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)""",
                [(run_id, b.batch_id, pipeline, b.first_record_no, b.record_count, b.parsed_count,
                  b.malformed_count, b.started_at, b.finished_at, b.duration_seconds) for b in batches])
            for out in outputs:
                cur.execute(
                    """INSERT INTO query_meta (run_id, pipeline, query_name, result_scope,
                                                   row_count, duration_seconds, executed_at)
                       VALUES (%s, %s, %s, %s, %s, %s, %s)""",
                    (run_id, pipeline, out.query_name, out.scope, len(out.rows),
                     out.duration_seconds, out.executed_at))
                cols = _RESULT_COLUMNS[out.query_name]
                sql = (f"INSERT INTO {out.query_name} (run_id, pipeline, result_scope, batch_id, "
                       f"executed_at, {', '.join(cols)}) VALUES ({', '.join(['%s'] * (5 + len(cols)))})")
                params = []
                for row in out.rows:
                    batch_id = int(row["batch_id"]) if out.scope == spec.SCOPE_BATCH else None
                    params.append((run_id, pipeline, out.scope, batch_id, out.executed_at,
                                   *(_CONVERT[c](row[c]) for c in cols)))
                if params:
                    cur.executemany(sql, params)

    def finish_run(self, run_id: str, *, started_at: dt.datetime, finished_at: dt.datetime,
                   runtime: float, ingest: float, query: float, load: float, total: int,
                   parsed: int, malformed: int, num_batches: int) -> None:
        with self.conn.transaction():
            self.conn.execute(
                """UPDATE runs SET status = 'SUCCESS', started_at = %s, finished_at = %s,
                          runtime_seconds = %s, ingest_seconds = %s, query_seconds = %s,
                          load_seconds = %s, total_records = %s, parsed_records = %s,
                          malformed_records = %s, num_batches = %s, avg_batch_size = %s
                   WHERE run_id = %s""",
                (started_at, finished_at, runtime, ingest, query, load, total, parsed, malformed,
                 num_batches, (total / num_batches) if num_batches else 0.0, run_id))

    def fail_run(self, run_id: str, message: str) -> None:
        with self.conn.transaction():
            self.conn.execute(
                "UPDATE runs SET status = 'FAILED', finished_at = now(), error_message = %s "
                "WHERE run_id = %s", (message[:4000], run_id))

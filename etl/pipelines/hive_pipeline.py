"""
Apache Hive execution pipeline.

All parsing, transformation and aggregation run INSIDE Hive (HiveQL executed
by HiveServer2 with the MapReduce engine).  The HiveQL lives in hive/hql/*.hql;
this module only fills in placeholders, sends statements over Thrift (PyHive)
and reads results back.

Per batch:
  1. load_batch(): the batch's raw lines are written, unchanged, to
     <staging_dir>/batch_<id>/batch.log and hive/hql/10_load_batch.hql makes
     that directory partition batch_id=<id> of the external RegexSerDe table
     `raw_logs` (line regex applied by the SerDe)
  2. transform(): hive/hql/20_transform_batch.hql, an INSERT ... SELECT that
     parses the request, maps the month,
     casts types, turns '-' bytes into 0 and flags malformed rows into the
     ORC table `parsed_logs` partition batch_id=<id>.

Queries: hive/hql/q{1,2,3}_*.{RUN,BATCH}.hql over `parsed_logs`.
"""
from __future__ import annotations

import os
import re
import shutil
from pathlib import Path
from typing import Any

from etl import spec
from etl.batching import Batch
from etl.config import PROJECT_DIR
from etl.pipelines.base import Pipeline

HQL_DIR = PROJECT_DIR / "hive" / "hql"

# RegexSerDe needs one capture group per column: the 11 LINE_REGEX groups,
# plus a fallback alternative that captures the whole line when it does not
# match (so malformed lines are kept instead of becoming all-NULL rows).
RAW_SERDE_REGEX = f"(?:{spec.LINE_REGEX})|((?s:.*))"


def hive_string(value: str) -> str:
    """Quote a Python string as a HiveQL string literal."""
    return "'" + value.replace("\\", "\\\\").replace("'", "\\'") + "'"


def render_hql(file_name: str, **params: Any) -> list[str]:
    """Load hive/hql/<file_name>, substitute {{NAME}} placeholders and split
    it into individual statements (one per ';' at end of line)."""
    text = (HQL_DIR / file_name).read_text(encoding="utf-8")

    def sub(m: re.Match) -> str:
        key = m.group(1)
        if key not in params:
            raise KeyError(f"{file_name}: no value for placeholder {{{{{key}}}}}")
        return str(params[key])

    text = re.sub(r"\{\{(\w+)\}\}", sub, text)
    body = "\n".join(line for line in text.splitlines() if not line.lstrip().startswith("--"))
    return [stmt.strip() for stmt in re.split(r";\s*(?:\n|$)", body) if stmt.strip()]


class HivePipeline(Pipeline):
    name = "hive"

    def __init__(self, config: dict[str, Any]):
        super().__init__(config)
        from pyhive import hive  # lazy: only needed for this pipeline

        hcfg = config["hive"]
        self.database = hcfg["database"]
        self.staging = Path(hcfg["staging_dir"])
        self.conn = hive.connect(host=hcfg["host"], port=int(hcfg["port"]),
                                 username=os.environ.get("USER", "hive"), auth="NOSASL")
        self.cur = self.conn.cursor()
        self.common = {
            "DB": self.database,
            "REQUEST_REGEX": hive_string(spec.REQUEST_REGEX),
            "RAW_SERDE_REGEX": hive_string(RAW_SERDE_REGEX),
            "STAGING_URI": hive_string(self.staging.as_uri()),
            "TOP_N": spec.TOP_N_RESOURCES,
            "ERR_MIN": spec.ERROR_STATUS_MIN,
            "ERR_MAX": spec.ERROR_STATUS_MAX,
        }

    # -- helpers ---------------------------------------------------------
    def _execute(self, file_name: str, **params: Any) -> list[tuple]:
        rows: list[tuple] = []
        for stmt in render_hql(file_name, **(self.common | params)):
            self.cur.execute(stmt)
            if self.cur.description:          # statement produced a result set
                rows = self.cur.fetchall()
        return rows

    # -- Pipeline API ----------------------------------------------------
    def engine_version(self) -> str:
        self.cur.execute("SELECT version()")
        return "Apache Hive " + str(self.cur.fetchall()[0][0]).split()[0] + " (MapReduce engine, local mode)"

    def prepare(self, run_id: str) -> None:
        shutil.rmtree(self.staging, ignore_errors=True)
        self.staging.mkdir(parents=True, exist_ok=True)
        self._execute("00_create_tables.hql")

    def load_batch(self, batch: Batch) -> None:
        """Raw Load: stage the lines unchanged, register them as partition batch_id=k."""
        batch_dir = self.staging / f"batch_{batch.batch_id:05d}"
        batch_dir.mkdir(parents=True, exist_ok=True)
        with open(batch_dir / "batch.log", "w", encoding="utf-8", newline="\n") as fh:
            fh.write("\n".join(batch.lines))
            fh.write("\n")
        self._execute("10_load_batch.hql", BATCH_ID=batch.batch_id,
                      BATCH_URI=hive_string(batch_dir.as_uri()))

    def transform(self, batch: Batch) -> None:
        """Transform: INSERT ... SELECT parses the partition into parsed_logs (one MR job)."""
        self._execute("20_transform_batch.hql", BATCH_ID=batch.batch_id)

    def batch_statistics(self) -> dict[int, tuple[int, int]]:
        return {int(b): (int(p), int(m)) for b, p, m in self._execute("30_batch_stats.hql")}

    def run_query(self, query_name: str, scope: str) -> list[dict[str, Any]]:
        columns = list(spec.QUERIES[query_name]["columns"])
        if scope == spec.SCOPE_BATCH:
            columns = ["batch_id"] + columns
        rows = self._execute(f"{query_name}.{scope}.hql")
        return [dict(zip(columns, row)) for row in rows]

    def close(self) -> None:
        try:
            self.cur.close()
        finally:
            self.conn.close()

"""
Reporting module: reads ONLY from PostgreSQL and renders
  * the execution metadata of a run (pipeline, runtime, batch statistics),
  * per-query execution statistics,
  * the stored results of Q1, Q2 and Q3,
and can list runs and check two runs for identical results.
"""
from __future__ import annotations

import math
from typing import Any

import psycopg
from psycopg.rows import dict_row

from etl import spec
from etl.pipelines import DISPLAY_NAMES
from etl.textfmt import fmt_value, heading, table

RESULT_ORDER = {
    "q1_daily_traffic": "log_date, status_code",
    "q2_top_resources": "rank",
    "q3_hourly_errors": "log_date, log_hour",
}
RESULT_KEYS = {
    "q1_daily_traffic": ("log_date", "status_code"),
    "q2_top_resources": ("rank",),
    "q3_hourly_errors": ("log_date", "log_hour"),
}


class Reporter:
    def __init__(self, dsn: str):
        self.conn = psycopg.connect(dsn, autocommit=True, row_factory=dict_row)

    def close(self) -> None:
        self.conn.close()

    def _all(self, sql: str, params: tuple = ()) -> list[dict[str, Any]]:
        return self.conn.execute(sql, params).fetchall()

    # -- run selection ---------------------------------------------------
    def resolve_run(self, run_id: str | None = None, pipeline: str | None = None) -> dict[str, Any]:
        if run_id:
            rows = self._all("SELECT * FROM runs WHERE run_id = %s", (run_id,))
        else:
            sql = "SELECT * FROM runs WHERE status = 'SUCCESS'"
            params: tuple = ()
            if pipeline:
                sql += " AND pipeline = %s"
                params = (pipeline,)
            rows = self._all(sql + " ORDER BY started_at DESC LIMIT 1", params)
        if not rows:
            raise SystemExit("No matching run found in PostgreSQL (run the ETL tool first).")
        return rows[0]

    # -- listing -----------------------------------------------------------
    def list_runs(self, limit: int = 30) -> str:
        rows = self._all(
            """SELECT run_id, pipeline, status, batch_size, num_batches, avg_batch_size,
                      total_records, malformed_records, runtime_seconds, queries, started_at
               FROM runs ORDER BY started_at DESC LIMIT %s""", (limit,))
        return heading("Runs stored in PostgreSQL") + "\n" + table(
            ["run_id", "pipeline", "status", "batch size", "batches", "avg batch size",
             "records", "malformed", "runtime (s)", "queries", "started"],
            [[r["run_id"], r["pipeline"], r["status"], r["batch_size"], r["num_batches"],
              r["avg_batch_size"], r["total_records"], r["malformed_records"],
              r["runtime_seconds"], _query_label(r["queries"]).split("  ")[0], r["started_at"]]
             for r in rows])

    # -- full report -------------------------------------------------------
    def run_report(self, run: dict[str, Any], *, batch_id: int | None = None,
                   max_rows: int | None = None, show_batches: bool = True) -> str:
        rid = run["run_id"]
        out = [heading(f"ETL run report - {DISPLAY_NAMES[run['pipeline']]} pipeline", "#")]
        meta = [
            ("Run ID", rid),
            ("Selected pipeline", f"{run['pipeline']}  ({run['engine_version'] or '?'})"),
            ("Status", run["status"] + (f"  - {run['error_message']}" if run["error_message"] else "")),
            ("Started (input read begins)", run["started_at"]),
            ("Finished (results committed)", run["finished_at"]),
            ("Runtime (s)", run["runtime_seconds"]),
            ("  batched extract+transform (s)", run["ingest_seconds"]),
            ("  queries (s)", run["query_seconds"]),
            ("  load into PostgreSQL (s)", run["load_seconds"]),
            ("Queries run", _query_label(run.get("queries"))),
            ("Input files", run["input_files"].replace("\n", ", ")),
            ("Total records processed", run["total_records"]),
            ("Parsed records", run["parsed_records"]),
            ("Malformed records", run["malformed_records"]),
            ("Batch size", run["batch_size"]),
            ("Number of batches (batch IDs)",
             f"{run['num_batches']}  (1 .. {run['num_batches']})" if run["num_batches"] else None),
            ("Average batch size", run["avg_batch_size"]),
        ]
        out.append(table(["metadata", "value"], meta, max_width=120))

        qs = self._all("""SELECT query_name, result_scope, row_count, duration_seconds, executed_at
                          FROM query_meta WHERE run_id = %s
                          ORDER BY query_name, result_scope DESC""", (rid,))
        if qs:
            out.append(heading("Query execution", "-"))
            out.append(table(["query name", "scope", "rows", "runtime (s)", "executed at"],
                             [[q["query_name"], q["result_scope"], q["row_count"],
                               q["duration_seconds"], q["executed_at"]] for q in qs]))

        if show_batches:
            bs = self._all("""SELECT batch_id, first_record_no, record_count, parsed_count,
                                     malformed_count, duration_seconds
                              FROM batches WHERE run_id = %s ORDER BY batch_id""", (rid,))
            if bs:
                out.append(heading("Batches", "-"))
                out.append(table(["batch ID", "first record #", "batch size", "parsed", "malformed",
                                  "time (s)"],
                                 [list(b.values()) for b in bs]))

        scope = spec.SCOPE_BATCH if batch_id is not None else spec.SCOPE_RUN
        selected = spec.stored_query_selection(run.get("queries"))
        for qname, qdef in spec.QUERIES.items():
            if qname not in selected:
                out.append(heading(qdef["title"], "-"))
                out.append("not selected for this run")
                continue
            cols = qdef["columns"]
            where = "run_id = %s AND result_scope = %s" + (" AND batch_id = %s" if batch_id else "")
            params = (rid, scope) + ((batch_id,) if batch_id else ())
            rows = self._all(f"SELECT pipeline, executed_at, {', '.join(cols)} FROM {qname} "
                             f"WHERE {where} ORDER BY {RESULT_ORDER[qname]}", params)
            label = f"batch_id = {batch_id}" if batch_id else \
                f"batch_id = ALL (1..{run['num_batches']}, scope RUN)"
            out.append(heading(qdef["title"], "-"))
            executed = rows[0]["executed_at"] if rows else None
            out.append(f"pipeline = {run['pipeline']} | run_id = {rid} | {label} | "
                       f"executed at = {fmt_value(executed)} | {len(rows)} rows")
            shown = rows if not max_rows else rows[:max_rows]
            out.append(table(cols, [[r[c] for c in cols] for r in shown]))
            if len(shown) < len(rows):
                out.append(f"... {len(rows) - len(shown)} more rows (use --rows 0 to show all)")
        return "\n".join(out)

    # -- equivalence check ---------------------------------------------------
    def compare_runs(self, run_a: str, run_b: str) -> tuple[str, bool]:
        """Text form of compare_data() for compare.py."""
        lines = [heading(f"Result comparison: {run_a}  vs  {run_b}")]
        data = self.compare_data(run_a, run_b)
        if data["error"]:
            lines.append(data["error"])
            return "\n".join(lines), False
        rows_out = [[r["query"], r["scope"] or "-", _dash(r["rows_a"]), _dash(r["rows_b"]),
                     _dash(r["mismatched"]), r["result"]] for r in data["rows"]]
        lines.append(table(["query", "scope", f"rows A", f"rows B", "mismatched keys", "result"], rows_out))
        compared = ", ".join(q.split("_")[0].upper() for q in data["compared"])
        lines.append(f"\nALL RESULTS IDENTICAL ({compared})" if data["identical"] else "\nRESULTS DIFFER")
        return "\n".join(lines), data["identical"]

    def compare_data(self, run_a: str, run_b: str) -> dict[str, Any]:
        """Key-by-key comparison of the stored results of two runs (both scopes).

        Returns {"identical": bool, "compared": [query names], "error": str | None,
                 "rows": [{query, scope, rows_a, rows_b, mismatched, result}, ...]}."""
        all_ok = True
        rows_out: list[dict[str, Any]] = []
        sel = {}
        for rid in (run_a, run_b):
            r = self._all("SELECT queries FROM runs WHERE run_id = %s", (rid,))
            if not r:
                return {"identical": False, "compared": [], "rows": [], "error": f"run {rid} not found"}
            sel[rid] = set(spec.stored_query_selection(r[0]["queries"]))
        common = sel[run_a] & sel[run_b]
        if not common:
            return {"identical": False, "compared": [], "rows": [],
                    "error": "The two runs have no query in common - nothing to compare."}
        for scope in (spec.SCOPE_RUN, spec.SCOPE_BATCH):
            for qname, qdef in spec.QUERIES.items():
                if qname not in common:
                    if scope == spec.SCOPE_RUN:
                        rows_out.append({"query": qname, "scope": None, "rows_a": None, "rows_b": None,
                                         "mismatched": None, "result": "not run in both runs (skipped)"})
                    continue
                cols = qdef["columns"]
                key_cols = ("batch_id",) + RESULT_KEYS[qname]
                val_cols = [c for c in cols if c not in key_cols]

                def load(rid: str) -> dict[tuple, dict[str, Any]]:
                    rows = self._all(f"SELECT batch_id, {', '.join(cols)} FROM {qname} "
                                     f"WHERE run_id = %s AND result_scope = %s", (rid, scope))
                    return {tuple(r[k] for k in key_cols): r for r in rows}

                a, b = load(run_a), load(run_b)
                if not a and not b:
                    continue
                mismatched = 0
                for key in a.keys() | b.keys():
                    ra, rb = a.get(key), b.get(key)
                    if ra is None or rb is None or not all(_same(ra[c], rb[c]) for c in val_cols):
                        mismatched += 1
                ok = mismatched == 0
                all_ok &= ok
                rows_out.append({"query": qname, "scope": scope, "rows_a": len(a), "rows_b": len(b),
                                 "mismatched": mismatched, "result": "IDENTICAL" if ok else "DIFFERENT"})
        return {"identical": all_ok, "compared": [q for q in spec.QUERY_NAMES if q in common],
                "rows": rows_out, "error": None}


def _dash(v: Any) -> Any:
    return "-" if v is None else v


def _query_label(stored: str | None) -> str:
    sel = spec.stored_query_selection(stored)
    short = ", ".join(q.split("_")[0].upper() for q in sel)
    return short + ("  (all)" if len(sel) == len(spec.QUERY_NAMES) else "  (selected by the user)")


def _same(x: Any, y: Any) -> bool:
    if isinstance(x, float) or isinstance(y, float):
        return x is not None and y is not None and math.isclose(x, y, rel_tol=1e-12, abs_tol=1e-15)
    return x == y

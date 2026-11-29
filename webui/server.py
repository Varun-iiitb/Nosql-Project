#!/usr/bin/env python3
"""
Web interface of the multi-pipeline ETL tool  (./nasa-web, then open http://localhost:8000)

A browser front end for the same tool the terminal menu drives:
  * choose ONE pipeline, the batch size and the queries, start the run and
    watch it live (batches, queries, load into PostgreSQL)
  * view the stored results + execution metadata of any run (PostgreSQL only)
  * compare runs of different pipelines, run the independent reference check
  * see / start / stop the MongoDB and HiveServer2 servers

A run is executed exactly like on the terminal: the server starts
`main.py --pipeline P --batch-size N --queries ...` as a child process and
streams its output, so the runtime measurement and the stored results do not
depend on the interface.  Only one job (run / verify / engine start-stop) at a
time, because the engines share their working directories.

Standard library only (http.server); psycopg for PostgreSQL, like the rest of
the tool.  Listens on 127.0.0.1 - WSL2 forwards it to the Windows browser.
"""
from __future__ import annotations

import argparse
import datetime as dt
import decimal
import json
import math
import mimetypes
import os
import re
import signal
import socket
import subprocess
import sys
import threading
import time
import uuid
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, urlparse

PROJECT_DIR = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(PROJECT_DIR))

import psycopg                                         # noqa: E402
from psycopg.rows import dict_row                      # noqa: E402

from etl import spec                                   # noqa: E402
from etl.config import load_config                     # noqa: E402
from etl.pipelines import DISPLAY_NAMES, is_implemented  # noqa: E402
from etl.report import RESULT_ORDER, Reporter          # noqa: E402

STATIC_DIR = Path(__file__).resolve().parent / "static"
MENU_ORDER = ("pig", "mapreduce", "mongodb", "hive")
ENGINE_INFO = {
    "pig":       "Pig Latin scripts executed by Apache Pig 0.18 on Hadoop MapReduce (local mode)",
    "mapreduce": "Hand-written Java MapReduce jobs on Hadoop 3.4 (local mode)",
    "mongodb":   "Aggregation pipelines inside MongoDB 8.0",
    "hive":      "HiveQL on HiveServer2 4.0, MapReduce engine (local mode)",
}
SERVER_ENGINES = {"mongodb": ("MongoDB", 27017), "hive": ("HiveServer2", 10000)}

CONFIG: dict[str, Any] = {}


# ---------------------------------------------------------------------------
# helpers
# ---------------------------------------------------------------------------
def to_json(obj: Any) -> bytes:
    def default(o: Any) -> Any:
        if isinstance(o, (dt.datetime, dt.date)):
            return o.isoformat()
        if isinstance(o, decimal.Decimal):
            return float(o)
        if isinstance(o, float) and not math.isfinite(o):
            return None
        raise TypeError(f"not JSON serializable: {type(o).__name__}")
    return json.dumps(obj, default=default).encode("utf-8")


def db() -> psycopg.Connection:
    return psycopg.connect(CONFIG["postgres"]["dsn"], autocommit=True, row_factory=dict_row)


def port_open(port: int) -> bool:
    try:
        with socket.create_connection(("127.0.0.1", port), timeout=0.5):
            return True
    except OSError:
        return False


def memory_info() -> dict[str, int]:
    info: dict[str, int] = {}
    try:
        for line in Path("/proc/meminfo").read_text().splitlines():
            key, value = line.split(":", 1)
            if key in ("MemTotal", "MemAvailable", "SwapTotal", "SwapFree"):
                info[key] = int(value.split()[0]) // 1024        # MiB
    except OSError:
        pass
    return info


class InputStats:
    """Number of records in the configured input (counted once in the background),
    so the interface can show how many batches a batch size gives."""

    def __init__(self, files: list[str]):
        self.files = files
        self.total: int | None = None
        self.error: str | None = None
        threading.Thread(target=self._count, daemon=True).start()

    def _count(self) -> None:
        try:
            n = 0
            for path in self.files:      # same line rules as etl/batching.py
                with open(os.path.expanduser(path), encoding="utf-8", errors="replace", newline=None) as fh:
                    n += sum(1 for _ in fh)
            self.total = n
        except OSError as exc:
            self.error = str(exc)


INPUT: InputStats | None = None


# ---------------------------------------------------------------------------
# background jobs (one at a time): ETL run, reference check, engine start / stop
# ---------------------------------------------------------------------------
RE_RUN_ID = re.compile(r"^run (\S+)\s+\|")
RE_BATCH = re.compile(r"^\s+batch\s+(\d+)\s+([\d,]+) records\s+([\d.]+)s")
RE_QUERY = re.compile(r"^\s+(q\d_\w+)\s+(RUN|BATCH)\s+([\d,]+) rows\s+([\d.]+)s")
RE_SUCCESS = re.compile(r"^SUCCESS\s+run_id=(\S+)")


class Job:
    def __init__(self, kind: str, title: str, argv: list[str], meta: dict[str, Any]):
        self.id = uuid.uuid4().hex[:12]
        self.kind, self.title, self.meta = kind, title, meta
        self.lines: list[str] = []
        self.status = "running"            # running | success | failed | cancelled
        self.run_id: str | None = None
        self.phase = "starting"            # run jobs: starting, prepare, ingest, queries, load, done
        self.batches: list[dict[str, Any]] = []
        self.queries: list[dict[str, Any]] = []
        self.started = time.time()
        self.finished: float | None = None
        self.cancel_requested = False
        self.proc = subprocess.Popen(argv, cwd=str(PROJECT_DIR), stdout=subprocess.PIPE,
                                     stderr=subprocess.STDOUT, stdin=subprocess.DEVNULL,
                                     start_new_session=True,      # own process group (see cancel)
                                     env=dict(os.environ, PYTHONUNBUFFERED="1"))
        threading.Thread(target=self._read, daemon=True).start()

    def _read(self) -> None:
        assert self.proc.stdout is not None
        for raw in self.proc.stdout:
            line = raw.decode("utf-8", "replace").rstrip("\n")
            self.lines.append(line)
            if self.kind == "run":
                self._track(line)
        code = self.proc.wait()
        self.finished = time.time()
        if self.cancel_requested:
            self.status = "cancelled"
        else:
            self.status = "success" if code == 0 else "failed"
        if self.kind == "run" and self.status == "success":
            self.phase = "done"

    def _track(self, line: str) -> None:
        if m := RE_RUN_ID.match(line):
            self.run_id = m.group(1)
        elif line.startswith("preparing engine"):
            self.phase = "prepare"
        elif m := RE_BATCH.match(line):
            self.phase = "ingest"
            self.batches.append({"batch_id": int(m.group(1)), "records": int(m.group(2).replace(",", "")),
                                 "seconds": float(m.group(3))})
        elif line.startswith("ingest done"):
            self.phase = "queries"
        elif m := RE_QUERY.match(line):
            self.queries.append({"query": m.group(1), "scope": m.group(2),
                                 "rows": int(m.group(3).replace(",", "")), "seconds": float(m.group(4))})
            if len(self.queries) == self.meta.get("query_steps"):
                self.phase = "load"
        elif m := RE_SUCCESS.match(line):
            self.run_id = m.group(1)
            self.phase = "done"

    def cancel(self) -> None:
        """Like Ctrl-C in the terminal: SIGINT to the run and the engine JVM it started.
        The controller then marks the run FAILED in PostgreSQL and closes the engine."""
        if self.status == "running":
            self.cancel_requested = True
            try:
                os.killpg(self.proc.pid, signal.SIGINT)
            except ProcessLookupError:
                pass

    def view(self, since: int = 0) -> dict[str, Any]:
        end = self.finished or time.time()
        return {"id": self.id, "kind": self.kind, "title": self.title, "meta": self.meta,
                "status": self.status, "run_id": self.run_id, "phase": self.phase,
                "batches": self.batches, "queries": self.queries,
                "elapsed": round(end - self.started, 1),
                "line_count": len(self.lines), "lines": self.lines[since:]}


JOBS: dict[str, Job] = {}
JOB_LOCK = threading.Lock()


def current_job() -> Job | None:
    for job in reversed(list(JOBS.values())):
        if job.status == "running":
            return job
    return None


def start_job(kind: str, title: str, argv: list[str], meta: dict[str, Any]) -> Job:
    with JOB_LOCK:
        busy = current_job()
        if busy:
            raise Conflict(f"'{busy.title}' is still running - wait for it or cancel it first.")
        job = Job(kind, title, argv, meta)
        JOBS[job.id] = job
        return job


class Conflict(Exception):
    pass


class BadRequest(Exception):
    pass


def python_cmd(*args: str) -> list[str]:
    return [sys.executable, "-u", str(PROJECT_DIR / "main.py"), *args]


# ---------------------------------------------------------------------------
# API
# ---------------------------------------------------------------------------
def api_info() -> dict[str, Any]:
    files = CONFIG["input"]["files"]
    return {
        "pipelines": [{"name": p, "display": DISPLAY_NAMES[p], "implemented": is_implemented(p),
                       "engine": ENGINE_INFO[p], "needs_server": p in SERVER_ENGINES} for p in MENU_ORDER],
        "queries": [{"name": q, "short": q.split("_")[0].upper(), "title": d["title"].split(": ", 1)[1],
                     "columns": d["columns"]} for q, d in spec.QUERIES.items()],
        "default_batch_size": int(CONFIG["run"]["batch_size"]),
        "per_batch_results": bool(CONFIG["run"]["per_batch_results"]),
        "input_files": files,
        "total_records": INPUT.total if INPUT else None,
        "error_status": [spec.ERROR_STATUS_MIN, spec.ERROR_STATUS_MAX],
        "top_n": spec.TOP_N_RESOURCES,
    }


def api_engines() -> dict[str, Any]:
    engines = [{"name": "postgres", "display": "PostgreSQL", "port": 5432, "up": port_open(5432),
                "managed": False, "note": "reporting database (managed by the system)"}]
    for name, (display, port) in SERVER_ENGINES.items():
        engines.append({"name": name, "display": display, "port": port, "up": port_open(port),
                        "managed": True, "note": f"needed by the {DISPLAY_NAMES[name]} pipeline"})
    for name in ("pig", "mapreduce"):
        engines.append({"name": name, "display": DISPLAY_NAMES[name], "port": None, "up": None,
                        "managed": False, "note": "no server - the tool starts its JVM for each run"})
    return {"engines": engines, "memory": memory_info()}


def api_runs(limit: int = 200) -> list[dict[str, Any]]:
    with db() as conn:
        return conn.execute(
            """SELECT run_id, pipeline, status, batch_size, num_batches, avg_batch_size, total_records,
                      malformed_records, runtime_seconds, ingest_seconds, query_seconds, load_seconds,
                      queries, input_files, started_at, error_message
               FROM runs ORDER BY started_at DESC LIMIT %s""", (limit,)).fetchall()


def api_run(run_id: str) -> dict[str, Any]:
    with db() as conn:
        run = conn.execute("SELECT * FROM runs WHERE run_id = %s", (run_id,)).fetchone()
        if not run:
            raise BadRequest(f"run {run_id} not found")
        run["queries_selected"] = list(spec.stored_query_selection(run.get("queries")))
        run["display"] = DISPLAY_NAMES[run["pipeline"]]
        qm = conn.execute("""SELECT query_name, result_scope, row_count, duration_seconds, executed_at
                             FROM query_meta WHERE run_id = %s
                             ORDER BY query_name, result_scope DESC""", (run_id,)).fetchall()
        batches = conn.execute("""SELECT batch_id, first_record_no, record_count, parsed_count,
                                         malformed_count, duration_seconds
                                  FROM batches WHERE run_id = %s ORDER BY batch_id""", (run_id,)).fetchall()
    return {"run": run, "query_meta": qm, "batches": batches}


def api_results(run_id: str, scope: str, batch: int | None) -> dict[str, Any]:
    if scope not in (spec.SCOPE_RUN, spec.SCOPE_BATCH):
        raise BadRequest("scope must be RUN or BATCH")
    out: dict[str, Any] = {}
    with db() as conn:
        run = conn.execute("SELECT queries FROM runs WHERE run_id = %s", (run_id,)).fetchone()
        if not run:
            raise BadRequest(f"run {run_id} not found")
        selected = spec.stored_query_selection(run["queries"])
        for qname, qdef in spec.QUERIES.items():
            if qname not in selected:
                out[qname] = None
                continue
            cols = ["batch_id", "pipeline", "executed_at"] + qdef["columns"]
            where = "run_id = %s AND result_scope = %s"
            params: tuple = (run_id, scope)
            if scope == spec.SCOPE_BATCH and batch is not None:
                where += " AND batch_id = %s"
                params += (batch,)
            out[qname] = conn.execute(
                f"SELECT {', '.join(cols)} FROM {qname} WHERE {where} "
                f"ORDER BY batch_id NULLS FIRST, {RESULT_ORDER[qname]}", params).fetchall()
    return {"scope": scope, "batch": batch, "results": out}


def api_compare(a: str, b: str) -> dict[str, Any]:
    rep = Reporter(CONFIG["postgres"]["dsn"])
    try:
        data = rep.compare_data(a, b)
    finally:
        rep.close()
    return data


def api_latest(batch_size: int | None) -> list[dict[str, Any]]:
    """Newest successful full-input run of every pipeline (optionally with this batch size)."""
    sql = """SELECT DISTINCT ON (pipeline) run_id, pipeline, batch_size, num_batches, avg_batch_size,
                    total_records, malformed_records, runtime_seconds, ingest_seconds, query_seconds,
                    load_seconds, queries, input_files, started_at
             FROM runs WHERE status = 'SUCCESS' AND input_files = %s"""
    params: list[Any] = ["\n".join(os.path.expanduser(f) for f in CONFIG["input"]["files"])]
    if batch_size:
        sql += " AND batch_size = %s"
        params.append(batch_size)
    with db() as conn:
        rows = conn.execute(sql + " ORDER BY pipeline, started_at DESC", tuple(params)).fetchall()
    order = {p: i for i, p in enumerate(MENU_ORDER)}
    return sorted(rows, key=lambda r: order.get(r["pipeline"], 99))


def api_start_run(body: dict[str, Any]) -> Job:
    pipeline = body.get("pipeline")
    if pipeline not in MENU_ORDER or not is_implemented(pipeline):
        raise BadRequest("choose one of the four pipelines")
    try:
        batch_size = int(body.get("batch_size"))
    except (TypeError, ValueError):
        raise BadRequest("the batch size must be a whole number") from None
    if batch_size <= 0:
        raise BadRequest("the batch size must be positive")
    try:
        queries = spec.query_selection(body.get("queries") or [])
    except ValueError as exc:
        raise BadRequest(str(exc)) from None
    if not body.get("queries"):
        raise BadRequest("select at least one query")
    per_batch = bool(body.get("per_batch", CONFIG["run"]["per_batch_results"]))
    argv = python_cmd("--pipeline", pipeline, "--batch-size", str(batch_size), "--queries", *queries)
    if not per_batch:
        argv.append("--no-batch-results")
    total = INPUT.total if INPUT else None
    meta = {"pipeline": pipeline, "display": DISPLAY_NAMES[pipeline], "batch_size": batch_size,
            "queries": list(queries), "per_batch": per_batch,
            "expected_batches": math.ceil(total / batch_size) if total else None,
            "query_steps": len(queries) * (2 if per_batch else 1)}
    return start_job("run", f"{DISPLAY_NAMES[pipeline]} run (batch size {batch_size:,})", argv, meta)


def api_start_verify(body: dict[str, Any]) -> Job:
    run_id = str(body.get("run_id", ""))
    if not re.fullmatch(r"[\w.-]{1,64}", run_id):
        raise BadRequest("invalid run id")
    argv = python_cmd("--verify", run_id, "--batches")
    return start_job("verify", f"Reference check of {run_id}", argv, {"run_id": run_id})


def api_engine_action(body: dict[str, Any]) -> Job:
    action, target = body.get("action"), body.get("target")
    if action not in ("start", "stop") or target not in ("mongodb", "hive", "all"):
        raise BadRequest("action must be start / stop, target mongodb / hive / all")
    names = {"mongodb": "MongoDB", "hive": "HiveServer2", "all": "MongoDB + HiveServer2"}
    argv = ["bash", str(PROJECT_DIR / "scripts" / "services.sh"), action, target]
    return start_job("engine", f"{action.capitalize()} {names[target]}", argv,
                     {"action": action, "target": target})


# ---------------------------------------------------------------------------
# HTTP
# ---------------------------------------------------------------------------
class Handler(BaseHTTPRequestHandler):
    server_version = "nasa-etl-web/1.0"

    def log_message(self, fmt: str, *args: Any) -> None:     # quieter console
        if not self.path.startswith("/api/jobs/"):
            sys.stderr.write("%s  %s\n" % (self.log_date_time_string(), fmt % args))

    def _send(self, code: int, body: bytes, ctype: str = "application/json") -> None:
        self.send_response(code)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(body)

    def _json(self, obj: Any, code: int = 200) -> None:
        self._send(code, to_json(obj))

    def _error(self, code: int, msg: str) -> None:
        self._json({"error": msg}, code)

    def _static(self, rel: str) -> None:
        path = (STATIC_DIR / (rel or "index.html")).resolve()
        if STATIC_DIR not in path.parents and path != STATIC_DIR / "index.html" or not path.is_file():
            return self._error(404, "not found")
        ctype = mimetypes.guess_type(path.name)[0] or "application/octet-stream"
        if ctype.startswith("text/") or ctype.endswith("javascript"):
            ctype += "; charset=utf-8"
        self._send(200, path.read_bytes(), ctype)

    def _dispatch(self, method: str) -> None:
        url = urlparse(self.path)
        qs = {k: v[-1] for k, v in parse_qs(url.query).items()}
        parts = [p for p in url.path.split("/") if p]
        try:
            if not parts or parts[0] != "api":
                if method != "GET":
                    return self._error(405, "method not allowed")
                return self._static("/".join(parts[1:]) if parts[:1] == ["static"] else "")
            body: dict[str, Any] = {}
            if method == "POST":
                # custom header => browsers block cross-site POSTs (no CORS preflight answer)
                if self.headers.get("X-Requested-With") != "nasa-web":
                    return self._error(403, "missing X-Requested-With header")
                length = int(self.headers.get("Content-Length") or 0)
                body = json.loads(self.rfile.read(length) or b"{}") if length else {}
            route = parts[1:]
            if method == "GET" and route == ["info"]:
                return self._json(api_info())
            if method == "GET" and route == ["engines"]:
                return self._json(api_engines())
            if method == "GET" and route == ["runs"]:
                return self._json(api_runs())
            if method == "GET" and route == ["latest"]:
                return self._json(api_latest(int(qs["batch_size"]) if qs.get("batch_size") else None))
            if method == "GET" and len(route) == 2 and route[0] == "runs":
                return self._json(api_run(route[1]))
            if method == "GET" and len(route) == 3 and route[0] == "runs" and route[2] == "results":
                batch = int(qs["batch"]) if qs.get("batch") else None
                return self._json(api_results(route[1], qs.get("scope", "RUN"), batch))
            if method == "GET" and route == ["compare"]:
                return self._json(api_compare(qs.get("a", ""), qs.get("b", "")))
            if method == "GET" and route == ["jobs", "current"]:
                job = current_job() or (list(JOBS.values())[-1] if JOBS else None)
                return self._json(job.view() if job else None)
            if method == "GET" and len(route) == 2 and route[0] == "jobs":
                job = JOBS.get(route[1])
                if not job:
                    return self._error(404, "unknown job")
                return self._json(job.view(int(qs.get("since", 0))))
            if method == "POST" and route == ["run"]:
                return self._json(api_start_run(body).view(), 201)
            if method == "POST" and route == ["verify"]:
                return self._json(api_start_verify(body).view(), 201)
            if method == "POST" and route == ["engines"]:
                return self._json(api_engine_action(body).view(), 201)
            if method == "POST" and len(route) == 3 and route[0] == "jobs" and route[2] == "cancel":
                job = JOBS.get(route[1])
                if not job:
                    return self._error(404, "unknown job")
                job.cancel()
                return self._json(job.view())
            return self._error(404, f"unknown endpoint {url.path}")
        except BadRequest as exc:
            return self._error(400, str(exc))
        except Conflict as exc:
            return self._error(409, str(exc))
        except (ValueError, KeyError) as exc:
            return self._error(400, f"bad request: {exc}")
        except psycopg.OperationalError as exc:
            return self._error(503, f"PostgreSQL is not reachable: {exc}")
        except Exception as exc:   # pragma: no cover - surfaced to the page
            return self._error(500, f"{type(exc).__name__}: {exc}")

    def do_GET(self) -> None:      # noqa: N802
        self._dispatch("GET")

    def do_POST(self) -> None:     # noqa: N802
        self._dispatch("POST")


def main() -> int:
    global INPUT
    ap = argparse.ArgumentParser(description="Web interface of the NASA log ETL tool")
    ap.add_argument("--host", default="127.0.0.1")
    ap.add_argument("--port", type=int, default=8000)
    ap.add_argument("--config")
    args = ap.parse_args()
    CONFIG.update(load_config(args.config))
    INPUT = InputStats(CONFIG["input"]["files"])
    httpd = ThreadingHTTPServer((args.host, args.port), Handler)
    httpd.daemon_threads = True
    print(f"NASA log ETL web interface: http://localhost:{args.port}   (Ctrl-C to stop)", flush=True)
    try:
        httpd.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        for job in JOBS.values():
            job.cancel()
        httpd.server_close()
    return 0


if __name__ == "__main__":
    sys.exit(main())

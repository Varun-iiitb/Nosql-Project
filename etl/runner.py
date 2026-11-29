"""
Run controller: identical for every pipeline.

Runtime = from the moment the tool starts reading the input files until the
final aggregated results are committed in PostgreSQL.  Engine start-up,
dropping the previous run's working data and rendering the report are
outside the measured interval.
"""
from __future__ import annotations

import datetime as dt
import secrets
import socket
import time
import traceback
from dataclasses import dataclass
from typing import Any, Callable, Sequence

from etl import spec
from etl.batching import check_inputs, iter_batches
from etl.pipelines import DISPLAY_NAMES, get_pipeline_class, is_implemented
from etl.records import BatchRecord, QueryOutput
from etl.store import ResultStore


class DataIntegrityError(RuntimeError):
    pass


@dataclass
class RunSummary:
    run_id: str
    pipeline: str
    runtime_seconds: float
    total_records: int
    parsed_records: int
    malformed_records: int
    num_batches: int
    avg_batch_size: float


def _now() -> dt.datetime:
    return dt.datetime.now(dt.timezone.utc)


def new_run_id(pipeline: str) -> str:
    return f"{pipeline}-{dt.datetime.now():%Y%m%d-%H%M%S}-{secrets.token_hex(2)}"


def execute_run(pipeline_name: str, config: dict[str, Any], *, batch_size: int,
                input_files: list[str], per_batch_results: bool,
                queries: Sequence[str] | None = None,
                log: Callable[[str], None] = print) -> RunSummary:
    paths = check_inputs(input_files)
    queries = spec.query_selection(None if queries is None else list(queries))
    if not is_implemented(pipeline_name):
        raise NotImplementedError(f"The {DISPLAY_NAMES[pipeline_name]} pipeline is not implemented yet.")

    store = ResultStore(config["postgres"]["dsn"])
    store.ensure_schema()
    run_id = new_run_id(pipeline_name)
    run_registered = False
    pipeline = None
    try:
        pipeline = get_pipeline_class(pipeline_name)(config)
        version = pipeline.engine_version()
        store.start_run(run_id, pipeline_name, batch_size, paths, version, socket.gethostname(), queries)
        run_registered = True
        log(f"run {run_id}  |  {version}  |  batch size {batch_size:,}")
        log("queries: " + ", ".join(spec.QUERIES[q]["title"] for q in queries))
        log("preparing engine (not timed) ...")
        pipeline.prepare(run_id)

        # ================= runtime clock starts: reading the input ==========
        started_at, t0 = _now(), time.perf_counter()
        batches: list[BatchRecord] = []
        records_so_far = 0
        for batch in iter_batches(paths, batch_size):
            b_start, tb = _now(), time.perf_counter()
            pipeline.load_batch(batch)      # Raw Load (per batch)
            pipeline.transform(batch)       # Transform: parse, clean, flag malformed
            duration = time.perf_counter() - tb
            batches.append(BatchRecord(batch.batch_id, batch.first_record_no, batch.size, 0, 0,
                                       b_start, _now(), duration))
            records_so_far += batch.size
            log(f"  batch {batch.batch_id:>4}  {batch.size:>9,} records  {duration:7.2f}s"
                f"   (total {records_so_far:,} records, {time.perf_counter() - t0:7.1f}s)")

        # engine-side counts must account for every record of every batch
        stats = pipeline.batch_statistics()
        for b in batches:
            parsed, malformed = stats.get(b.batch_id, (0, 0))
            if parsed + malformed != b.record_count:
                raise DataIntegrityError(
                    f"batch {b.batch_id}: engine saw {parsed + malformed} records, "
                    f"{b.record_count} were sent")
            b.parsed_count, b.malformed_count = parsed, malformed
        t_ingest = time.perf_counter() - t0
        total = sum(b.record_count for b in batches)
        parsed_total = sum(b.parsed_count for b in batches)
        malformed_total = sum(b.malformed_count for b in batches)
        log(f"ingest done: {total:,} records, {parsed_total:,} parsed, "
            f"{malformed_total:,} malformed, {t_ingest:.1f}s")

        scopes = [spec.SCOPE_RUN] + ([spec.SCOPE_BATCH] if per_batch_results else [])
        outputs: list[QueryOutput] = []
        tq0 = time.perf_counter()
        for out in pipeline.run_queries(scopes, queries):    # Run Queries (selected of Q1, Q2, Q3)
            outputs.append(out)
            log(f"  {out.query_name:<18} {out.scope:<5} {len(out.rows):>6} rows  {out.duration_seconds:7.2f}s")
        t_query = time.perf_counter() - tq0

        tl = time.perf_counter()
        store.write_results(run_id, pipeline_name, batches, outputs)   # single commit
        t_load = time.perf_counter() - tl
        runtime = time.perf_counter() - t0
        finished_at = _now()
        # ================= runtime clock stops: results committed ============

        store.finish_run(run_id, started_at=started_at, finished_at=finished_at, runtime=runtime,
                         ingest=t_ingest, query=t_query, load=t_load, total=total,
                         parsed=parsed_total, malformed=malformed_total, num_batches=len(batches))
        return RunSummary(run_id, pipeline_name, runtime, total, parsed_total, malformed_total,
                          len(batches), total / len(batches) if batches else 0.0)
    except BaseException as exc:
        if run_registered:
            msg = "interrupted by user" if isinstance(exc, KeyboardInterrupt) else \
                "".join(traceback.format_exception_only(type(exc), exc)).strip()
            try:
                store.fail_run(run_id, msg)
            except Exception:  # pragma: no cover - best effort
                pass
        raise
    finally:
        try:
            if pipeline is not None:
                pipeline.close()
        finally:
            store.close()

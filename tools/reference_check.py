#!/usr/bin/env python3
"""
Independent reference implementation (plain Python, NOT a pipeline) of the
spec in etl/spec.py.  It recomputes Q1-Q3 directly from the raw log files and
compares them with the results a run stored in PostgreSQL.  Use it to verify
any pipeline (MongoDB, Hive, Pig, MapReduce):

    ./nasa-etl-python tools/reference_check.py --run-id <run_id> [--batches]
or  python tools/reference_check.py --pipeline hive

Exit code 0 = every stored result matches the reference.
"""
from __future__ import annotations

import argparse
import math
import re
import sys
from collections import defaultdict
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from etl import spec                                    # noqa: E402
from etl.batching import iter_batches                   # noqa: E402
from etl.config import load_config                      # noqa: E402

LINE = re.compile(spec.LINE_REGEX, re.ASCII)
REQ = re.compile(spec.REQUEST_REGEX, re.ASCII)
MONTH = {m: f"{i:02d}" for i, m in enumerate(spec.MONTHS, 1)}


def parse(line: str):
    m = LINE.search(line)
    if not m or m.group(3) not in MONTH:
        return None
    host, day, mon, year, hour, _mi, _ss, _tz, request, status, size = m.groups()
    r = REQ.search(request)
    path = r.group(2) if r else None
    return (host, f"{year}-{MONTH[mon]}-{day}", int(hour), path, int(status),
            0 if size == "-" else int(size))


class Acc:
    def __init__(self):
        self.q1 = defaultdict(lambda: [0, 0])                 # (date,status) -> [count, bytes]
        self.q2 = defaultdict(lambda: [0, 0, set()])          # path -> [count, bytes, hosts]
        self.q3 = defaultdict(lambda: [0, 0, set()])          # (date,hour) -> [err, total, err hosts]

    def add(self, rec):
        host, date, hour, path, status, size = rec
        a = self.q1[(date, status)]; a[0] += 1; a[1] += size
        if path is not None:
            b = self.q2[path]; b[0] += 1; b[1] += size; b[2].add(host)
        c = self.q3[(date, hour)]; c[1] += 1
        if spec.ERROR_STATUS_MIN <= status <= spec.ERROR_STATUS_MAX:
            c[0] += 1; c[2].add(host)

    def results(self):
        q1 = {(d, s): (n, b) for (d, s), (n, b) in self.q1.items()}
        top = sorted(self.q2.items(), key=lambda kv: (-kv[1][0], kv[0].encode("utf-8")))
        q2 = {(i,): (p, v[0], v[1], len(v[2])) for i, (p, v) in enumerate(top[:spec.TOP_N_RESOURCES], 1)}
        q3 = {(d, h): (e, t, e / t, len(hs)) for (d, h), (e, t, hs) in self.q3.items()}
        return {"q1_daily_traffic": q1, "q2_top_resources": q2, "q3_hourly_errors": q3}


def compute(files, batch_size, with_batches):
    run_acc, batch_accs, malformed, total = Acc(), {}, 0, 0
    for batch in iter_batches(files, batch_size):
        bacc = Acc() if with_batches else None
        for line in batch.lines:
            total += 1
            rec = parse(line)
            if rec is None:
                malformed += 1
                continue
            run_acc.add(rec)
            if bacc:
                bacc.add(rec)
        if bacc:
            batch_accs[batch.batch_id] = bacc.results()
    return total, malformed, run_acc.results(), batch_accs


STORED_SQL = {
    "q1_daily_traffic": ("SELECT batch_id, log_date::text, status_code, request_count, total_bytes", 2),
    "q2_top_resources": ("SELECT batch_id, rank, resource_path, request_count, total_bytes, distinct_host_count", 1),
    "q3_hourly_errors": ("SELECT batch_id, log_date::text, log_hour, error_request_count, total_request_count, "
                         "error_rate, distinct_error_hosts", 2),
}


def same(a, b):
    return len(a) == len(b) and all(
        math.isclose(x, y, rel_tol=1e-12) if isinstance(x, float) or isinstance(y, float) else x == y
        for x, y in zip(a, b))


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--run-id")
    ap.add_argument("--pipeline", choices=spec.PIPELINES)
    ap.add_argument("--batches", action="store_true", help="also verify the BATCH-scope results")
    ap.add_argument("--config")
    args = ap.parse_args()

    import psycopg
    cfg = load_config(args.config)
    conn = psycopg.connect(cfg["postgres"]["dsn"])
    if args.run_id:
        run = conn.execute("SELECT run_id, batch_size, input_files, total_records, malformed_records, "
                           "queries FROM runs WHERE run_id = %s", (args.run_id,)).fetchone()
    else:
        q = "SELECT run_id, batch_size, input_files, total_records, malformed_records, queries FROM runs " \
            "WHERE status = 'SUCCESS'" + (" AND pipeline = %s" if args.pipeline else "") + \
            " ORDER BY started_at DESC LIMIT 1"
        run = conn.execute(q, (args.pipeline,) if args.pipeline else ()).fetchone()
    if not run:
        print("run not found"); return 1
    run_id, batch_size, input_files, stored_total, stored_malformed, stored_queries = run
    selected = spec.stored_query_selection(stored_queries)
    print(f"reference check of run {run_id} (batch size {batch_size}, queries "
          f"{', '.join(q.split('_')[0].upper() for q in selected)})")

    total, malformed, ref_run, ref_batches = compute(input_files.split("\n"), batch_size, args.batches)
    ok = (total, malformed) == (stored_total, stored_malformed)
    print(f"  records    reference {total:,} / stored {stored_total:,};  malformed reference "
          f"{malformed:,} / stored {stored_malformed:,}  -> {'OK' if ok else 'MISMATCH'}")

    scopes = [("RUN", None)] + ([("BATCH", b) for b in sorted(ref_batches)] if args.batches else [])
    for qname, (select, nkey) in STORED_SQL.items():
        if qname not in selected:
            print(f"  {qname:<18} not selected for this run -> skipped")
            continue
        bad = 0
        for scope, bid in scopes:
            ref = ref_run[qname] if scope == "RUN" else ref_batches[bid][qname]
            where = "run_id = %s AND result_scope = %s" + ("" if bid is None else " AND batch_id = %s")
            params = (run_id, scope) + (() if bid is None else (bid,))
            stored = {tuple(r[1:1 + nkey]): tuple(r[1 + nkey:])
                      for r in conn.execute(f"{select} FROM {qname} WHERE {where}", params)}
            if stored.keys() != ref.keys() or any(not same(stored[k], ref[k]) for k in ref):
                bad += 1
                if bad <= 3:
                    diff = [k for k in ref.keys() | stored.keys() if not same(stored.get(k, ()), ref.get(k, ()))]
                    print(f"    {qname} {scope} {bid or ''}: {len(diff)} differing rows, e.g. {diff[:3]}")
        ok &= bad == 0
        print(f"  {qname:<18} {len(scopes)} result set(s) checked -> {'OK' if bad == 0 else f'{bad} MISMATCH'}")
    print("REFERENCE CHECK PASSED" if ok else "REFERENCE CHECK FAILED")
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())

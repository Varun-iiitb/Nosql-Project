#!/usr/bin/env python3
"""
compare.py: check that Q1, Q2 and Q3 are equivalent across pipelines.
Reads the stored results from PostgreSQL only.

    ./nasa-compare                        latest run of every pipeline (same batch size + input)
    ./nasa-compare --pipelines mongo hive latest run of these pipelines
    ./nasa-compare --batch-size 500000    ... restricted to this batch size
    ./nasa-compare RUN_A RUN_B            two specific runs

Exit code 0 = all compared results identical.
"""
from __future__ import annotations

import argparse
import sys

from etl.config import load_config
from etl.report import Reporter

ALIASES = {"mongo": "mongodb", "mongodb": "mongodb", "hive": "hive",
           "pig": "pig", "mr": "mapreduce", "mapreduce": "mapreduce"}


def latest_runs(rep: Reporter, pipelines: list[str] | None, batch_size: int | None) -> list[dict]:
    """Newest successful run of the reference pipeline, then the newest run of every other
    pipeline with the same batch size and input files (needed for a like-for-like comparison)."""
    sql = "SELECT * FROM runs WHERE status = 'SUCCESS'"
    params: list = []
    if batch_size:
        sql += " AND batch_size = %s"
        params.append(batch_size)
    if pipelines:
        sql += " AND pipeline = ANY(%s)"
        params.append(pipelines)
    candidates = rep._all(sql + " ORDER BY started_at DESC", tuple(params))
    if not candidates:
        return []
    ref = candidates[0]
    chosen = {ref["pipeline"]: ref}
    for r in candidates:
        if r["pipeline"] not in chosen and r["batch_size"] == ref["batch_size"] \
                and r["input_files"] == ref["input_files"]:
            chosen[r["pipeline"]] = r
    return list(chosen.values())


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description="Check Q1-Q3 equivalence across pipelines (PostgreSQL)")
    ap.add_argument("runs", nargs="*", metavar="RUN_ID", help="two run IDs to compare")
    ap.add_argument("--pipelines", nargs="+", choices=sorted(ALIASES), help="e.g. mongo hive")
    ap.add_argument("--batch-size", type=int)
    ap.add_argument("--config")
    args = ap.parse_args(argv)

    rep = Reporter(load_config(args.config)["postgres"]["dsn"])
    try:
        if args.runs:
            if len(args.runs) != 2:
                ap.error("give exactly two run IDs")
            run_ids = args.runs
        else:
            pipes = sorted({ALIASES[p] for p in args.pipelines}) if args.pipelines else None
            runs = latest_runs(rep, pipes, args.batch_size)
            if len(runs) < 2:
                print("Need successful runs of at least two pipelines with the same batch size "
                      "and input. Run e.g.:\n  ./nasa-etl --pipeline mongo -b 100000\n"
                      "  ./nasa-etl --pipeline hive  -b 100000")
                return 1
            print("Comparing the latest run of each pipeline "
                  f"(batch size {runs[0]['batch_size']:,}):")
            for r in runs:
                print(f"  {r['pipeline']:<10} {r['run_id']}  ({r['started_at']:%Y-%m-%d %H:%M})")
            run_ids = [r["run_id"] for r in runs]

        all_ok = True
        base = run_ids[0]
        for other in run_ids[1:]:
            text, ok = rep.compare_runs(base, other)
            print(text)
            all_ok &= ok
        return 0 if all_ok else 2
    finally:
        rep.close()


if __name__ == "__main__":
    sys.exit(main())

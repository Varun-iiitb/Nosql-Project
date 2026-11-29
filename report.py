#!/usr/bin/env python3
"""
report.py: view the results of a run.  Reads the stored results + execution
metadata from PostgreSQL (never from the engines) and prints them.

    ./nasa-report                         latest successful run
    ./nasa-report --pipeline mongo        latest successful run of a pipeline (mongo|hive|pig|mr)
    ./nasa-report --run-id <id>           a specific run
    ./nasa-report --batch 3               per-batch results (batch_id = 3) instead of run results
    ./nasa-report --rows 0                show every result row (default: 40 per query)
    ./nasa-report --list                  list all runs

Cross-pipeline equivalence is checked by compare.py (./nasa-compare).
"""
from __future__ import annotations

import argparse
import sys

from etl.config import load_config
from etl.report import Reporter

ALIASES = {"mongo": "mongodb", "mongodb": "mongodb", "hive": "hive",
           "pig": "pig", "mr": "mapreduce", "mapreduce": "mapreduce"}


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description="View the stored results of a run (PostgreSQL)")
    ap.add_argument("--config")
    ap.add_argument("--run-id")
    ap.add_argument("--pipeline", choices=sorted(ALIASES))
    ap.add_argument("--batch", type=int, help="show the BATCH-scope results of this batch id")
    ap.add_argument("--rows", type=int, default=40, help="max rows per result table (0 = all)")
    ap.add_argument("--no-batches", action="store_true", help="hide the per-batch statistics table")
    ap.add_argument("--list", action="store_true", help="list runs")
    args = ap.parse_args(argv)

    rep = Reporter(load_config(args.config)["postgres"]["dsn"])
    try:
        if args.list:
            print(rep.list_runs())
            return 0
        run = rep.resolve_run(args.run_id, ALIASES.get(args.pipeline) if args.pipeline else None)
        print(rep.run_report(run, batch_id=args.batch, max_rows=args.rows or None,
                             show_batches=not args.no_batches))
        return 0
    finally:
        rep.close()


if __name__ == "__main__":
    sys.exit(main())

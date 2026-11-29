#!/usr/bin/env python3
"""
Multi-Pipeline ETL and Reporting Framework for Web Server Log Analytics
=======================================================================

Controller / CLI  (./nasa-etl = python main.py inside the project venv)

    python main.py                                      interactive menu (pipeline, batch size, queries)
    python main.py --pipeline mongo --batch-size N      run with one pipeline: mongo | hive | pig | mr
    python main.py --pipeline hive -b 100000 --report   run, then print the report
    python main.py --pipeline pig -b 100000 -q 1 3      run only Query 1 and Query 3 (default: all)
    python main.py --status                             are PostgreSQL and the four engines usable?
    python main.py --verify RUN_ID [--batches]          independent reference check of a stored run

Separate utilities (read PostgreSQL only):
    python report.py    view the results + execution metadata of a run
    python compare.py   check Q1-Q3 equivalence across pipelines
"""
from __future__ import annotations

import argparse
import sys
from pathlib import Path

from etl import spec
from etl.config import load_config
from etl.pipelines import DISPLAY_NAMES, is_implemented
from etl.runner import execute_run

MENU_ORDER = ("pig", "mapreduce", "mongodb", "hive")


def _ask(prompt: str, default: str = "") -> str:
    try:
        ans = input(prompt).strip()
    except EOFError:
        raise SystemExit(0)
    return ans or default


def _ask_until(prompt: str, default: str, parse):
    """Ask again until parse(answer) succeeds (parse raises ValueError on bad input)."""
    while True:
        try:
            return parse(_ask(prompt, default))
        except ValueError as exc:
            print(f"  invalid input: {exc}" if str(exc) else "  invalid input, try again")


def _pipeline_choice(answer: str) -> str:
    answer = answer.lower()
    if answer in ("q", "r"):
        return answer
    if answer not in [str(i) for i in range(1, len(MENU_ORDER) + 1)]:
        raise ValueError(f"enter 1-{len(MENU_ORDER)}, r or q")
    name = MENU_ORDER[int(answer) - 1]
    if not is_implemented(name):
        raise ValueError(f"the {DISPLAY_NAMES[name]} pipeline is not implemented yet")
    return name


def _batch_size(answer: str) -> int:
    if not answer.isdigit() or int(answer) <= 0:
        raise ValueError("the batch size must be a positive whole number of records")
    return int(answer)


def interactive(config: dict) -> int:
    print("\n=====================================================")
    print("  NASA HTTP Log ETL & Reporting Tool")
    print("=====================================================")
    print("Select ONE execution pipeline:")
    for i, name in enumerate(MENU_ORDER, 1):
        note = "" if is_implemented(name) else "   (not available yet)"
        print(f"  {i}) {DISPLAY_NAMES[name]}{note}")
    print("  r) show report of the latest run")
    print("  q) quit")
    pipeline = _ask_until("Choice: ", "", _pipeline_choice)
    if pipeline == "q":
        return 0
    if pipeline == "r":
        return show_report(config)
    default_bs = int(config["run"]["batch_size"])
    batch_size = _ask_until(f"Batch size (records per batch) [{default_bs}]: ", str(default_bs), _batch_size)
    print("\nQueries to run:")
    for i, name in enumerate(spec.QUERY_NAMES, 1):
        print(f"  {i}) {spec.QUERIES[name]['title'].split(': ', 1)[1]}")
    queries = _ask_until("Enter the query numbers, e.g. 1,3 (Enter = all three): ", "all",
                         spec.query_selection)
    files = config["input"]["files"]
    print(f"\nPipeline   : {DISPLAY_NAMES[pipeline]}\nBatch size : {batch_size:,}\n"
          f"Queries    : {', '.join(spec.QUERIES[q]['title'] for q in queries)}\nInput      : "
          + "\n             ".join(files))
    if _ask("Start the run? [Y/n]: ", "y").lower() not in ("y", "yes"):
        return 0
    rc = run(config, pipeline, batch_size, files, bool(config["run"]["per_batch_results"]), queries)
    if rc == 0 and _ask("\nShow the report now? [Y/n]: ", "y").lower() in ("y", "yes"):
        show_report(config, pipeline=pipeline)
    return rc


def run(config: dict, pipeline: str, batch_size: int, files: list[str], per_batch: bool,
        queries: tuple[str, ...] = spec.QUERY_NAMES) -> int:
    print(f"\n>>> Running the {DISPLAY_NAMES[pipeline]} pipeline\n")
    try:
        s = execute_run(pipeline, config, batch_size=batch_size, input_files=files,
                        per_batch_results=per_batch, queries=queries,
                        log=lambda m: print(m, flush=True))
    except KeyboardInterrupt:
        print("\nRun interrupted (marked FAILED in runs).")
        return 130
    except Exception as exc:  # show a short message; full detail is in runs.error_message
        print(f"\nRUN FAILED: {type(exc).__name__}: {exc}", file=sys.stderr)
        return 1
    print("\n-----------------------------------------------------")
    print(f"SUCCESS  run_id={s.run_id}")
    print(f"runtime {s.runtime_seconds:.2f}s | records {s.total_records:,} | malformed "
          f"{s.malformed_records:,} | batches {s.num_batches} | avg batch size {s.avg_batch_size:,.2f}")
    print("-----------------------------------------------------")
    return 0


def show_report(config: dict, pipeline: str | None = None) -> int:
    from etl.report import Reporter
    rep = Reporter(config["postgres"]["dsn"])
    try:
        print(rep.run_report(rep.resolve_run(pipeline=pipeline), max_rows=40, show_batches=True))
    finally:
        rep.close()
    return 0


def status(config: dict) -> int:
    ok = True
    try:
        import psycopg
        psycopg.connect(config["postgres"]["dsn"]).close()
        print(f"[ok]   PostgreSQL     {config['postgres']['dsn']}")
    except Exception as exc:
        ok = False
        print(f"[FAIL] PostgreSQL     {exc}")
    from etl.pipelines import get_pipeline_class
    for name in MENU_ORDER:
        if not is_implemented(name):
            print(f"[--]   {DISPLAY_NAMES[name]:<16} not implemented")
            continue
        try:
            p = get_pipeline_class(name)(config)
            try:
                print(f"[ok]   {DISPLAY_NAMES[name]:<16} {p.engine_version()}")
            finally:
                p.close()
        except Exception as exc:
            ok = False
            print(f"[FAIL] {DISPLAY_NAMES[name]:<16} {type(exc).__name__}: {str(exc).splitlines()[0][:150]}")
    return 0 if ok else 1


PIPELINE_ALIASES = {"mongo": "mongodb", "mongodb": "mongodb", "hive": "hive",
                    "pig": "pig", "mr": "mapreduce", "mapreduce": "mapreduce"}


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(
        description="Multi-pipeline ETL tool for the NASA HTTP logs. "
                    "Without --pipeline an interactive menu is shown.")
    ap.add_argument("--pipeline", "-p", choices=sorted(PIPELINE_ALIASES),
                    help="mongo | hive | pig | mr  (runs the ETL + queries with this pipeline)")
    ap.add_argument("--batch-size", "-b", type=int, metavar="N",
                    help="records per batch (default from config.toml)")
    ap.add_argument("--queries", "-q", nargs="+", metavar="Q",
                    help="queries to run: 1 2 3 / q1 q2 q3 / 1,3 / all  (default: all three)")
    ap.add_argument("--input", "-i", nargs="+", help="input log files (default from config.toml)")
    ap.add_argument("--no-batch-results", action="store_true",
                    help="only evaluate the queries over the whole run (skip per-batch results)")
    ap.add_argument("--report", action="store_true", help="print the report after the run")
    ap.add_argument("--status", action="store_true",
                    help="check that PostgreSQL / MongoDB / HiveServer2 are reachable")
    ap.add_argument("--verify", metavar="RUN_ID",
                    help="check a stored run against the independent Python reference")
    ap.add_argument("--batches", action="store_true", help="with --verify: also check per-batch results")
    ap.add_argument("--config", help="path to config.toml")
    args = ap.parse_args(argv)
    config = load_config(args.config)

    if args.verify:
        import runpy
        sys.argv = ["reference_check.py", "--run-id", args.verify] + (["--batches"] if args.batches else [])             + (["--config", args.config] if args.config else [])
        try:
            runpy.run_path(str(Path(__file__).parent / "tools" / "reference_check.py"), run_name="__main__")
        except SystemExit as exc:
            return int(exc.code or 0)
        return 0
    if args.status:
        return status(config)
    if args.pipeline:
        pipeline = PIPELINE_ALIASES[args.pipeline]
        try:
            queries = spec.query_selection(args.queries)
        except ValueError as exc:
            ap.error(str(exc))
        batch_size = args.batch_size or int(config["run"]["batch_size"])
        if batch_size <= 0:
            ap.error("--batch-size must be a positive integer")
        rc = run(config, pipeline, batch_size, args.input or config["input"]["files"],
                 bool(config["run"]["per_batch_results"]) and not args.no_batch_results, queries)
        if rc == 0 and args.report:
            show_report(config, pipeline=pipeline)
        return rc
    return interactive(config)


if __name__ == "__main__":
    sys.exit(main())

# Multi-Pipeline ETL and Reporting Framework for Web Server Log Analytics

DAS 839 NoSQL Systems, end-semester project.  One tool runs the same ETL and
analytics workload on the NASA HTTP logs (Jul + Aug 1995) with a pipeline the
user selects: **Apache Pig, MapReduce, MongoDB or Hive**.  Each run loads its
aggregated results and run metadata into **PostgreSQL**, and a separate
reporting script prints them.

> Status: all four pipelines (**Pig, MapReduce, MongoDB, Hive**), the shared
> controller, batching, query selection, PostgreSQL schema / loader, reporting and
> verification tools are complete and tested on the full dataset.  All four
> produce identical results (see [docs/DESIGN.md](docs/DESIGN.md)).

## Architecture

```
                         +---------------------------------------------+
  user ──► main.py ────► |  controller  (etl/runner.py)                |
  (menu / CLI:           |   - starts the runtime clock                |
   pipeline, batch size, |   - common batch reader (etl/batching.py)   |
   queries)              |       raw lines, batch_id = 1..n            |
                         |   - integrity check, query timing           |
                         +-------┬-------------------------------------+
            one pipeline         │  prepare / load_batch / transform / run_queries
        ┌──────────────┬─────────┴────┬──────────────────┐
        ▼              ▼              ▼                  ▼
   MongoDB 8.0     Hive 4.0.1      Pig 0.18.0       Hadoop 3.4 MapReduce
   aggregation     HiveQL on MR    Pig Latin on MR  Java MR jobs
   pipelines       (local mode)    (local mode)     (local mode)
        └──────────────┴──────┬───────┴──────────────────┘
                              ▼  rows of the selected queries (+ batch & query stats)
                   PostgreSQL  nasa_logs_etl   (one transaction; clock stops)
                              ▲
  user ──► report.py / compare.py ─┘  read ONLY PostgreSQL: results + metadata of a run,
                                       equivalence across pipelines
```

The controller, batching, loading and reporting are shared, so the pipelines
differ **only** in where parsing, transformation and aggregation run.  All
pipelines use the same regexes and rules from [etl/spec.py](etl/spec.py)
(explained in [docs/SPEC.md](docs/SPEC.md)).

### Repository layout

| path | content |
|---|---|
| `main.py`, `nasa-etl`, `nasa-etl.cmd` | controller / CLI: interactive menu, `--pipeline mongo\|hive\|pig\|mr --batch-size N --queries 1 2 3`, `--status`, `--verify` |
| `report.py`, `nasa-report`, `nasa-report.cmd` | view the results of a run (PostgreSQL only) |
| `webui/`, `nasa-web`, `nasa-web.cmd` | web interface: pipeline / batch size / query selection, live run view, results, comparison, engines |
| `compare.py`, `nasa-compare`, `nasa-compare.cmd` | check Q1-Q3 equivalence across pipelines (PostgreSQL only) |
| `etl/spec.py` | **shared semantics**: regexes, month table, queries, scopes |
| `etl/batching.py` | common batch reader |
| `etl/runner.py` | run controller (timing, batches, integrity check, load) |
| `etl/pipelines/base.py` | adapter interface: `prepare / load_batch / transform / batch_statistics / run_queries` |
| `etl/store.py`, `sql/schema.sql` | PostgreSQL schema and loader |
| `etl/report.py` | report rendering and run comparison used by report.py / compare.py |
| `etl/pipelines/mongodb_pipeline.py` | MongoDB pipeline (aggregation pipelines) |
| `etl/pipelines/hive_pipeline.py`, `hive/hql/*.hql` | Hive pipeline (HiveQL scripts) |
| `etl/pipelines/pig_pipeline.py`, `pig/scripts/*.pig`, `pig/java/` | Pig pipeline (Pig Latin scripts + the Java runner that executes them) |
| `etl/pipelines/mapreduce_pipeline.py`, `mapreduce/java/` | MapReduce pipeline (Java Mapper / Combiner / Reducer jobs + job submitter) |
| `etl/pipelines/jvm_engine.py` | shared plumbing of the Pig and MapReduce pipelines (engine JVM, staging, results) |
| `tools/reference_check.py` | independent pure-Python oracle for verifying any run |
| `scripts/setup_wsl.sh`, `scripts/services.sh`, `scripts/build_java.sh`, `hive/conf/` | environment setup / engine start-stop / Java build |
| `docs/SPEC.md`, `docs/DESIGN.md` | the cross-pipeline contract; design notes and experiment results |

## Setup (WSL Ubuntu / Linux, no sudo needed)

Prerequisites: JDK 8 + Hadoop 3.x (`JAVA_HOME`, `HADOOP_HOME`), a running
PostgreSQL that the current user can reach through peer authentication, Python 3.11+.

```bash
cd "/mnt/c/Users/<you>/Desktop/sem 5/nosql/project"
bash scripts/setup_wsl.sh        # dataset, MongoDB 8.0.12, Hive 4.0.1, Pig 0.18.0, Java build, venv, PostgreSQL
bash scripts/services.sh start   # mongod (27017) + HiveServer2 (10000); Pig / MapReduce need no server
./nasa-etl --status              # checks PostgreSQL and all four engines
```

Pig and MapReduce start their own JVM for each run.  The WSL VM has about
7 GB of memory, so for timing runs keep only the engine under test running
(`scripts/services.sh stop all` before a Pig or MapReduce run;
`scripts/run_experiments.sh` does this automatically).

Everything that is not code (the decompressed logs, engine installs, data
directories, the venv) lives in `~/nasa-etl` (`$NASA_ETL_HOME`), outside the repo.
The dataset is only downloaded and decompressed.  No other preprocessing is
done to it.

## Usage

```bash
./nasa-etl                                  # interactive: pick 1 of 4 pipelines, batch size, queries, run, report
./nasa-etl --pipeline mongo --batch-size 100000          # non-interactive (mongo | hive | pig | mr)
./nasa-etl --pipeline hive  --batch-size 100000 --report
./nasa-etl --pipeline pig   --batch-size 100000 --queries 1 3   # only Query 1 and Query 3 (default: all)
./nasa-report                               # report of the latest run
./nasa-report --pipeline hive --rows 0      # latest Hive run, all result rows
./nasa-report --batch 7                     # BATCH-scope results of batch 7
./nasa-report --list                        # all runs
./nasa-compare                              # latest run of each pipeline: are the results identical?
./nasa-compare <runA> <runB>                # two specific runs
./nasa-etl --verify <run_id> --batches      # check a run against the independent reference
./nasa-mongo                                # look inside MongoDB: collections, a parsed + the malformed document
./nasa-mongo --line '<raw log line>'        # parse one line live inside MongoDB
```

From Windows, use `nasa-etl.cmd` / `nasa-report.cmd` / `nasa-compare.cmd` with the same arguments.

### Web interface

```bash
./nasa-web                 # inside WSL, then open http://localhost:8000 in the Windows browser
```

From Windows, double-click `nasa-web.cmd`: it starts the server in WSL and
opens the browser.  Close the window to stop it.  The page offers:

| tab | what it does |
|---|---|
| New run | choose one of the four pipelines, the batch size (shows the number of batches) and the queries, start the run and follow it live: steps, batch progress, time per batch, queries, console output, Cancel |
| Results | metadata and stored results of any run (whole run or one batch), with charts and full tables, plus a button for the reference check |
| Compare | latest run of every pipeline for a batch size: runtime split, key-by-key equivalence check; or any two runs |
| Run history | every row of the `runs` table |
| Engines | status of PostgreSQL, MongoDB and HiveServer2 with Start / Stop buttons, memory of the VM |

The web server ([webui/server.py](webui/server.py), standard library only) starts
a run exactly like the terminal does (`main.py --pipeline … --batch-size … --queries …`),
so runtimes and stored results do not depend on the interface.  Only one job
runs at a time.  It listens on `127.0.0.1` only.

## PostgreSQL schema ([sql/schema.sql](sql/schema.sql))

| table | one row per | key columns |
|---|---|---|
| `runs` | run | run_id, pipeline, status, batch_size, queries (selected queries), runtime_seconds (+ ingest / query / load split), total / parsed / malformed records, num_batches, avg_batch_size, started_at, finished_at |
| `batches` | batch of a run | run_id, batch_id, first_record_no, record_count, parsed_count, malformed_count, duration_seconds |
| `query_meta` | query × scope of a run | run_id, query_name, result_scope, row_count, duration_seconds, executed_at |
| `q1_daily_traffic` | result row | run_id, pipeline, result_scope, batch_id, executed_at, log_date, status_code, request_count, total_bytes |
| `q2_top_resources` | result row | … rank, resource_path, request_count, total_bytes, distinct_host_count |
| `q3_hourly_errors` | result row | … log_date, log_hour, error_request_count, total_request_count, error_rate, distinct_error_hosts |

Every result row carries the **pipeline name, run ID, batch ID and execution
time**.  `result_scope = 'RUN'` rows answer the query over the whole input
(`batch_id` NULL).  `'BATCH'` rows answer it for one batch (`batch_id` = 1..n).
CHECK constraints enforce that pairing.

## Batching and runtime

* Batch size = number of input records per batch.  IDs start at 1, the last
  partial batch counts, and average batch size = records / batches.
* For each batch, the controller hands the raw lines to the selected engine,
  which parses and stores them there.  After the last batch the engine's own
  per-batch parsed / malformed counts must add up to what was sent, or the run fails.
* Runtime = first input byte read → results committed in PostgreSQL.  Engine
  start-up and resetting the previous run's working data are not included.

## Query selection

By default every run evaluates all three mandatory queries.  The menu (and
`--queries` on the command line) lets the user pick a subset, e.g. only
Query 2.  Every batch is still loaded and parsed, because each query needs the
whole input; only the query step is shorter.  The selection is stored in
`runs.queries`; the report marks the other queries as "not selected for this
run", and `compare.py` / `--verify` check only the queries the runs have in
common.

See [docs/DESIGN.md](docs/DESIGN.md) for the pipeline internals and the measured results.

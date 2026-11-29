# Design notes: the four pipelines

These notes are the input for the compact report.  The cross-pipeline rules
are in [SPEC.md](SPEC.md).  Sections 2–3 cover MongoDB and Hive, sections 4–5
Pig and MapReduce, section 6 query selection, and section 7 the experiments.

## 1. Shared design decisions

| decision | choice | why |
|---|---|---|
| Where batching happens | one shared reader (`etl/batching.py`) for every pipeline | identical batch boundaries in all engines, so even per-batch results are comparable |
| What the controller may do with data | read lines, decode UTF-8, hand them to the engine **unchanged** | parsing, cleaning, transformation and aggregation must happen in the selected technology |
| Parsing rules | one regex pair in `etl/spec.py`, restricted to the common subset of Java regex / PCRE2 / Python `re` | the same text gives the same match in Hive, Pig, MapReduce, MongoDB and the reference |
| Malformed records | kept with an `is_malformed` flag, counted per batch, excluded from queries | the assignment forbids silently dropping them |
| Result scopes | `RUN` (whole input, `batch_id` NULL) and `BATCH` (per batch, `batch_id` 1..n) | RUN gives the assignment's answer; BATCH gives result rows that carry a real batch identifier and makes batching visible |
| Load | all batches, query stats and result rows in **one** PostgreSQL transaction | a run is either fully stored or marked FAILED; the clock stops at commit |
| Verification | `compare.py` (run vs run) and `tools/reference_check.py` (run vs independent Python) | shows that switching the backend preserves the outputs |
| Engine processes | MongoDB and HiveServer2 run as servers; Pig and MapReduce get one JVM per run, started before the clock | every engine is already up when the clock starts, so the runtime measures data processing, not start-up |
| Hadoop setup | Hive, Pig and MapReduce all use the same Hadoop 3.4.3 in local mode (LocalJobRunner, local file system, 4 parallel map / reduce tasks) | the three Hadoop-based pipelines run on identical infrastructure |

## 2. MongoDB pipeline ([etl/pipelines/mongodb_pipeline.py](../etl/pipelines/mongodb_pipeline.py))

ELT inside the database:

1. **Extract / stage.** Each batch is inserted unchanged with `insert_many` into
   `raw_staging` as `{batch_id, line}`.
2. **Transform.** One aggregation pipeline runs on `raw_staging`:
   * `$regexFind` with `LINE_REGEX` → the capture array
   * `$indexOfArray` on the month table → month number, where -1 means malformed
   * `$let` + `$regexFind` with `REQUEST_REGEX` → method / path / protocol
   * `$toInt`, `$toLong`, `'-'` → 0, `$dateFromString` for the timestamp (wall clock, no shift)
   * `$replaceWith` builds either the structured document or a malformed stub
     (`is_malformed: true`, raw line)
   * `$merge` appends the documents to `parsed_logs`, then `raw_staging` is dropped.
3. **Queries** are aggregation pipelines over `parsed_logs`, with
   `allowDiskUse: true`:
   * Q1: `$group` by (date, status), `$sum`.
   * Q2: a two-level `$group`, first (path, host) and then path, gives an exact
     distinct-host count without large `$addToSet` arrays.  Then `$topN`
     (n = 20, sort by `request_count` -1 and path 1) and `$unwind` with
     `includeArrayIndex` produce the rank.  `$setWindowFields`/`$documentNumber`
     was rejected because it only allows a single sort key, and the tie-break
     needs two.
   * Q3: a two-level `$group`, first (date, hour, host) and then (date, hour).
     Distinct error hosts = number of hosts with errors > 0.  `error_rate` uses
     `$divide`.
   * BATCH scope: the same pipelines with `batch_id` added to every group key.

Observations: setting up a batch is cheap (no job start-up), so the per-batch
cost is dominated by the insert plus the `$regexFind` pass, at about 4 s per
100k records.  The expensive part is Q2's exact distinct count, because the
(path, host) groups exceed the 100 MB in-memory `$group` limit and spill to disk.

## 3. Hive pipeline ([etl/pipelines/hive_pipeline.py](../etl/pipelines/hive_pipeline.py), [hive/hql/](../hive/hql))

Hive 4.0.1, HiveServer2 with an embedded Derby metastore, MapReduce engine in
Hadoop local mode, on the local file system.  Python sends the `.hql` scripts
over Thrift (PyHive) one statement at a time, so every step is timed.

1. **Extract / stage.** The controller writes the batch's lines, unchanged, to
   `staging/batch_<k>/batch.log`.
2. **Schema-on-read.** `raw_logs` is an external, partitioned table using
   **RegexSerDe**, whose `input.regex` is `LINE_REGEX` plus a fallback
   alternative `|((?s:.*))`.  Matching lines fill the 11 field columns.  A
   non-matching line fills only `c_unparsed`, so it is still a row and is never
   lost.  `ALTER TABLE ... ADD PARTITION (batch_id=k)` (`10_load_batch.hql`, the
   `load_batch()` step) registers the batch.
3. **Transform** (`20_transform_batch.hql`, the `transform()` step): one `INSERT INTO parsed_logs PARTITION
   (batch_id=k) SELECT ...` that maps the month with `CASE`, builds `log_date`,
   casts types, turns `'-'` into 0, splits the request with
   `regexp_extract(REQUEST_REGEX)` (with `nullif('')` mapping absent groups to
   NULL) and sets `is_malformed`.  `parsed_logs` is a partitioned **ORC** table.
   One MapReduce job runs per batch.
4. **Queries**: `q*.RUN.hql` / `q*.BATCH.hql` use `GROUP BY` and
   `count(DISTINCT …)`.  Q2 uses `row_number() OVER (ORDER BY request_count DESC,
   resource_path ASC)`, partitioned by `batch_id` for BATCH scope.

Observations: every batch costs a full MapReduce job, with job set-up and
local job runner start-up adding seconds on top of the actual work.  So Hive
favours large batches.  The first batch is slower because of JVM warm-up and
class loading.  Queries are multi-stage MR jobs, and `count(DISTINCT)` plus the
window function add stages.

### Issue found and fixed

Under WSL's POSIX locale, the JVMs default to an ASCII charset.  The local-mode
MapReduce child then wrote non-ASCII characters as `?` (found by a row-level
comparison of `parsed_logs` in MongoDB against Hive on a sample containing the
18 junk-byte requests).  The fix is `LANG/LC_ALL=C.UTF-8` in `scripts/env.sh` and
`hive/conf/hive-env.sh`.  After the fix, all 30,002 parsed sample rows are
identical in both engines.

## 4. Pig pipeline ([etl/pipelines/pig_pipeline.py](../etl/pipelines/pig_pipeline.py), [pig/scripts/](../pig/scripts))

Apache Pig 0.18.0 (the Hadoop 3 build), MapReduce execution engine, Hadoop local
mode.  The Pig Latin scripts are templates: Python fills in the shared regexes,
month table, N and error range from `etl/spec.py` (`{{...}}` placeholders, as
for Hive) and saves the rendered script under `$NASA_ETL_HOME/pig/scripts/`.  A
small Java runner ([pig/java/nasa/pig/PigEngineServer.java](../pig/java/nasa/pig/PigEngineServer.java))
executes each script with Pig's `PigServer` API, the same way the `pig` command
does, but in one JVM per run (like HiveServer2 for Hive).

1. **Extract / stage.** The controller writes the batch's lines, unchanged, to
   `staging/batch_<k>/batch.log`.
2. **Transform** (`10_transform_batch.pig`): `LOAD … USING TextLoader()`,
   `REGEX_EXTRACT_ALL(line, LINE_REGEX)`, a `CASE` on the month, an `ok` flag,
   `REGEX_EXTRACT_ALL(request, REQUEST_REGEX)`, casts, `'-'` → 0, all in a
   chain of `FOREACH` steps, then `STORE … USING BinStorage()` into
   `parsed/batch_<k>`.  Each field is set only when `ok` (like Hive's
   `IF(ok, …)`); malformed records keep their raw line and `is_malformed = 1`.
   One map-only MapReduce job per batch.  (A first version used
   `SPLIT … UNION`, which Pig compiled into two jobs per batch with a temporary
   file in between.)
3. **Queries** (`q*.RUN.pig` / `q*.BATCH.pig`) `LOAD parsed/batch_*`:
   * Q1: `GROUP BY (log_date, status_code)`, `COUNT_STAR`, `SUM`.
   * Q2: two-level `GROUP`, first (path, host) and then path, for an exact
     distinct-host count.  Then `RANK … BY request_count DESC, resource_path ASC`
     and `FILTER rank <= 20`.  For BATCH scope a single `RANK` over
     (batch_id, count, path) is turned into a per-batch rank by subtracting
     each batch's first rank (a replicated `JOIN`).
   * Q3: per (date, hour, host) first, then per (date, hour); distinct error
     hosts = hosts with at least one error.
   * Results are written with `JsonStorage` and read back by Python.

Observations: Pig compiles every script into a plan of MapReduce jobs (from
its log): Q1 1 job, Q3 2 jobs, but Q2 6 jobs (7 for BATCH scope), against 2
hand-written jobs in the MapReduce pipeline.  The extra jobs come from
`RANK … BY`, which sorts the whole relation (sampling + sort) and then
numbers it.  The Pig Latin itself is short and close to the logical plan.  Two set-up issues: Hadoop 3.4 no longer ships
`commons-collections` 3.x, which Pig needs (Pig bundles it, see `PIG_CLASSPATH`
in `scripts/env.sh`); and backslashes in Pig string literals must be doubled
(`pig_string()` does this).

## 5. MapReduce pipeline ([etl/pipelines/mapreduce_pipeline.py](../etl/pipelines/mapreduce_pipeline.py), [mapreduce/java/](../mapreduce/java/nasa/mr))

Hand-written Java MapReduce jobs (Hadoop 3.4.3 API, LocalJobRunner).  A small
job submitter ([MrEngineServer.java](../mapreduce/java/nasa/mr/MrEngineServer.java))
runs in one JVM per run and submits each job when Python asks for it.  All jobs
are in [Jobs.java](../mapreduce/java/nasa/mr/Jobs.java):

| step | job(s) | key → value |
|---|---|---|
| transform (per batch) | `ParseMapper`, map-only, `TextInputFormat` → `SequenceFile<LogRecord>` | — |
| batch statistics | `StatsMapper` / `SumCombiner` / `StatsReducer` | batch_id → (parsed, malformed) |
| Q1 | `Q1Mapper` / `SumCombiner` / `Q1Reducer` | (date, status) → (count, bytes) |
| Q2 | job 1: `Q2PairMapper` / `SumCombiner` / `Q2PairReducer` | (path, host) → (count, bytes) ⇒ path → (count, bytes, 1) |
|    | job 2: identity / `SumCombiner` / `Q2TopReducer` (1 reducer) | path → (count, bytes, hosts); top N kept in a `TreeSet` |
| Q3 | job 1: `Q3HostMapper` / `SumCombiner` / `Q3HostReducer` | (date, hour, host) → (total, errors) ⇒ (date, hour) → (total, errors, 1 if errors) |
|    | job 2: identity / `SumCombiner` / `Q3Reducer` | (date, hour) → sums, error_rate |

BATCH scope adds `batch_id` as the first key part.  Keys are a length-prefixed
string tuple (`TextTuple`), because resource paths can contain tabs.  The
top-N ordering compares paths in UTF-8 byte order, like Hive.  The parse job
uses `java.util.regex` with the spec's regexes, passed in through the job
configuration.  Malformed records are written with their raw line and counted
by a job counter.  The batch statistics job counts the stored records again.

Observations: everything (types, serialization, combiners, the two-job chains,
the top-N reducer) has to be written by hand, so this is the longest
implementation.  In return there is no query compiler and no extra job.  One
practical point: by default `Job.waitForCompletion()` checks every 5 s whether
the job has finished, which added up to 5 s to every job.  The pipeline sets
`mapreduce.client.completion.pollinterval` to 200 ms (Pig: the same).

## 6. Query selection

Suggested by our mentor during the Phase-1 demo: the user can choose which of the
three queries to run (menu step after the batch size, or `--queries`).
`runner.execute_run(queries=…)` passes the selection to `run_queries()` of the
pipeline, and it is stored in `runs.queries`.  `report.py` prints "not selected for
this run" for the other queries.  `compare.py` and `--verify` check only the
queries the runs have in common.  Ingest is unchanged, because every query needs
all records.

### Web interface

Suggested by our TA in the viva: the same choices (pipeline, batch size,
queries) in a browser page instead of the terminal menu
([webui/](../webui)).  The page is a thin layer.  It starts the unchanged
command-line run as a child process and follows its output (batches, queries,
commit).  All result pages read from PostgreSQL, like `report.py`, and the
comparison uses the same `Reporter.compare_data()` as `compare.py`.  Cancel
sends SIGINT to the run's process group, exactly like Ctrl-C: the run is marked
FAILED and the engine JVM stops.

## 7. Experiments

Full dataset (3,461,613 records, 1 malformed), batch size 100,000 → 35 batches,
average batch size 98,903.23.  Single laptop (Ryzen AI 7 350, WSL2 with
6.7 GiB RAM).

### 7.1 All four pipelines (final check, 2026-11-22)

Batch size 100,000, one run per pipeline, only the engine under test running
(`scripts/run_experiments.sh`, `EXCLUSIVE=1`).

**Correctness.** All four pipelines give identical results (`compare.py`:
Q1 295 rows, Q2 20, Q3 1,369 in RUN scope, plus 436 / 700 / 1,403 BATCH rows,
0 mismatched keys).  Each run also passes `main.py --verify <run_id> --batches`
(the independent Python reference) on all 36 result sets per query.  Each engine
finds the same single malformed record.  On the 30,002-line sample, every parsed
record of Pig and MapReduce (all fields, including non-ASCII text) also equals
the reference parse.

| pipeline | runtime (s) | ingest | queries | load | median s / batch | batch 1 |
|---|---:|---:|---:|---:|---:|---:|
| MapReduce | **211.9** | 66.1 | 143.9 | 1.87 | 1.36 | 3.6 |
| MongoDB | 231.5 | 141.8 | 89.1 | 0.61 | 3.29 | 4.0 |
| Hive | 301.7 | 167.9 | 131.2 | 2.65 | 4.01 | 8.9 |
| Pig | 321.2 | 139.3 | 180.9 | 0.95 | 2.94 | 9.4 |

Time per query (seconds):

| query | scope | Pig | MapReduce | MongoDB | Hive |
|---|---|---:|---:|---:|---:|
| Q1 daily traffic | RUN | 11.4 | 7.4 | 2.5 | 2.8 |
| | BATCH | 12.0 | 7.4 | 2.5 | 1.7 |
| Q2 top resources | RUN | 58.8 | 34.0 | 35.7 | 45.5 |
| | BATCH | 56.4 | 42.5 | 38.8 | 70.0 |
| Q3 hourly errors | RUN | 21.1 | 22.7 | 5.0 | 5.0 |
| | BATCH | 21.1 | 30.0 | 4.6 | 6.1 |

Observations:

* **Ingest:** hand-written MapReduce is fastest (one map-only job, about 1.4 s
  per 100k records).  Pig's transform is also a single map-only job, but adds
  script compilation for every batch.  Hive pays for a full `INSERT … SELECT` job,
  and MongoDB for its insert plus a `$regexFind` pass.
* **Queries:** MongoDB and Hive are fastest on Q1 and Q3: their planners do a
  single pass with hash or partial aggregation.  Pig and MapReduce need two
  chained jobs for Q3 and pay the job start-up of each.  Q2 (exact distinct
  hosts) is the most expensive query in every engine.  Pig is slowest on it
  because `RANK` adds four jobs.
* **Implementation effort:** HiveQL and the MongoDB pipelines are the shortest.
  Pig Latin is close to the logical plan.  MapReduce needs the most code
  (Writables, combiners, chained jobs, the top-N reducer), but has no planner
  overhead.
* **Memory:** with mongod and HiveServer2 resident and idle (about 3.7 GB of the
  6.8 GB VM), a Pig or MapReduce JVM causes swapping.  The map tasks then
  stalled for about 25 s each and a sample run took 137 s instead of 50 s.
  Hence `EXCLUSIVE=1`.

These are single runs.  For the report, repeat each configuration
(`REPEAT=3 scripts/run_experiments.sh`) and use the median.

### 7.2 MongoDB and Hive by batch size (earlier runs, 2026-11-18)

**Correctness.** In every run below, the MongoDB and Hive results are
identical, and every run passes the reference check on all result sets.

**Runtime by batch size** (seconds; preliminary single runs with both engines
resident in memory, see the caveat below):

| pipeline | batch size | batches | avg batch size | runtime | ingest | queries | load | median s / batch | batch 1 |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| MongoDB | 50,000 | 70 | 49,451.61 | 329.5 | 203.3 | 125.5 | 0.66 | 2.39 | 12.2 |
| MongoDB | 100,000 | 35 | 98,903.23 | 281.6 / 337.6 (2 runs) | 160.3 / 210.4 | 120.6 / 126.6 | 0.65 | 4.19 / 5.51 | 5.0 / 10.3 |
| MongoDB | 500,000 | 7 | 494,516.14 | 336.1 | 206.0 | 129.4 | 0.61 | 23.75 | 31.1 |
| Hive | 50,000 | 70 | 49,451.61 | 351.8 | 235.5 | 115.2 | 1.02 | 3.03 | 12.8 |
| Hive | 100,000 | 35 | 98,903.23 | 292.8 | 185.4 | 106.7 | 0.70 | 4.32 | 20.0 |
| Hive | 500,000 | 7 | 494,516.14 | **215.0** | 121.0 | 93.4 | 0.62 | 14.99 | 24.1 |

**Time per query** at batch size 100,000 (seconds):

| query | MongoDB RUN | MongoDB BATCH | Hive RUN | Hive BATCH |
|---|---:|---:|---:|---:|
| Q1 daily traffic | 2.6 | 2.7 | 5.9 | 3.0 |
| Q2 top resources | 49.8 | 53.2 | 47.8 | 43.6 |
| Q3 hourly errors | 6.7 | 5.5 | 3.5 | 2.9 |

Observations:

* **Batching behaviour differs fundamentally.**
  * Hive pays a fixed cost for every batch, because each batch is a separate
    MapReduce job.  The median per-batch time grows only from 3.0 s at 50k to
    15.0 s at 500k for 10× the records.  Ingest therefore falls from 235 s to
    121 s as the batch size grows, and the total from 352 s to 215 s.
  * MongoDB's per-batch cost scales with the number of records (about
    45–50 µs per record for insert + `$regexFind` + `$merge`) and has no job
    start-up cost.  Batch size therefore barely matters: the differences seen
    are within the run-to-run noise.
* **Q2 dominates query time in both engines** (about 45–50 s per scope).  Its
  exact distinct-host count needs every (path, host) pair.  Q1 and Q3 take a few
  seconds.  MongoDB's `$group` spills to disk above its 100 MB limit, and Hive's
  `count(DISTINCT)` adds a shuffle stage.
* **Loading into PostgreSQL is negligible** (< 1.1 s for about 2,800 result
  rows plus batch and query statistics, in one transaction).
* **The first batch is slower** in both engines (JVM / MapReduce warm-up for
  Hive, collection creation and cache warm-up for MongoDB).
* **Caveat (noise).** Two identical MongoDB runs took 281.6 s and 337.6 s.  The
  WSL VM has 6.8 GB of memory, and the idle HiveServer2 JVM (2.2 GB) and mongod's
  cache (2.0 GB) compete for it.  For the final four-pipeline comparison, run
  `scripts/run_experiments.sh`.  With `EXCLUSIVE=1` (the default) it keeps only
  the engine under test running.  Repeat each configuration and report the median.

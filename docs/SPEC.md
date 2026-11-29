# Common ETL specification (all four pipelines)

Every pipeline (Pig, MapReduce, MongoDB, Hive) must implement exactly these
rules.  The machine-readable version is [etl/spec.py](../etl/spec.py): copy the
regexes from there, do not retype them.  An independent Python implementation
of this spec, [tools/reference_check.py](../tools/reference_check.py), verifies
any run stored in PostgreSQL.

## 1. Input and records

* Input: the two official files `NASA_access_log_Jul95` and `NASA_access_log_Aug95`,
  only decompressed, read in that order as one stream.
* One record = one line.  Line terminators: `\n`, `\r\n` or `\r`, the same as Hadoop's
  `LineRecordReader`.  A last line without a terminator is still a record.
  The dataset has **3,461,613 records** (1,891,715 + 1,569,898).
* Decoding: UTF-8, and invalid bytes become U+FFFD.  18 junk requests contain such
  bytes.  None of them affect any query result.

## 2. Batching

* Batch size = number of input records per batch (CLI `--batch-size`, default 100,000).
* Batch IDs are 1, 2, 3, … and batches span the file boundary.  The last batch may be
  smaller, but it is still a batch.  There are no empty batches.
* `average batch size = total records / number of batches`.
* The shared reader `etl/batching.py:iter_batches` produces the batches.  Each
  pipeline receives batch *k*, hands it to its engine **unchanged**, and the engine
  parses and transforms it there.

## 3. Parsing

`LINE_REGEX` (Common Log Format, one capture group per field):

```
^(\S+) \S+ \S+ \[(\d{2})/([A-Za-z]{3})/(\d{4}):(\d{2}):(\d{2}):(\d{2}) ([+-]\d{4})\] "(.*)" (\d{3}) (\d+|-)$
 host            day      month         year    hour   min    sec    tz            request status bytes
```

`REQUEST_REGEX`, applied to the request group:

```
^(\S+)(?:\s+(.+?))?(?:\s+(HTTP/\S+))?\s*$
 method      path            protocol
```

| field | rule |
|---|---|
| host | group 1 |
| timestamp | `YYYY-MM-DD HH:MM:SS` built from the wall-clock time as written, with **no time-zone conversion** (offset kept in `tz_offset`) |
| log_date | `YYYY-MM-DD` (string) from day / month / year |
| log_hour | int(hour) |
| http_method | request group 1, NULL if absent |
| resource_path | request group 2: everything between the method and an optional trailing `HTTP/…` token, so paths containing spaces are kept whole.  NULL if absent |
| protocol_version | request group 3, only if the last token starts with `HTTP/`, else NULL |
| status_code | int |
| bytes_transferred | int64, and `-` becomes 0 |

Month table: `Jan`…`Dec`, case-sensitive.

**Malformed record** = `LINE_REGEX` does not match, or the month is not in the table.
Malformed records are kept (flagged), counted per batch and reported.  They are
excluded from every query.  A record whose *request* does not match
`REQUEST_REGEX` is still a valid record, with method, path and protocol all NULL.
In this dataset exactly **1** record is malformed: the truncated last line of the
July file (`alyssa.p`).

## 4. Queries

Only valid (non-malformed) records are used.

| query | grouping | output columns |
|---|---|---|
| Q1 Daily Traffic Summary | log_date, status_code | log_date, status_code, request_count, total_bytes |
| Q2 Top Requested Resources | resource_path (NULL paths excluded) | rank, resource_path, request_count, total_bytes, distinct_host_count |
| Q3 Hourly Error Analysis | log_date, log_hour | log_date, log_hour, error_request_count, total_request_count, error_rate, distinct_error_hosts |

* Q2: top 20 by `request_count DESC`, with ties broken by `resource_path ASC`
  (binary / UTF-8 byte order).  `rank` is 1..20.  `distinct_host_count` = distinct hosts
  requesting that path.
* Q3: error = `400 <= status_code <= 599`.  `error_rate = error_request_count /
  total_request_count` as a floating-point value, not rounded.  `distinct_error_hosts`
  = distinct hosts among the error requests (0 if there are none).  Only hours with at
  least one request appear.

Every query is evaluated in two **scopes**:

* `RUN`: over all records of the run (stored with `batch_id = NULL`).  This is the
  answer to the assignment's query.
* `BATCH`: separately over the records of each batch (stored with `batch_id = k`).
  You can switch this off with `--no-batch-results`.

## 5. Runtime

The runtime is the wall-clock time from the moment the tool starts reading the input
files until the final results are committed in PostgreSQL.  It is split into ingest
(batched extract and transform), queries and load.  Engine start-up and dropping the
previous run's working data happen before the clock starts.  Rendering the report is
separate.

## 6. Query selection

The user may select a subset of the three queries (menu, or `--queries 1 3`).
The selected queries are evaluated exactly as above, in both scopes; the others
are not evaluated.  Every batch is still loaded and transformed.  The selection
is stored in `runs.queries` (comma-separated query names).  Runs are compared and
verified only on the queries they have in common.

## 7. Where each pipeline implements the spec

All four implement the adapter interface in
[etl/pipelines/base.py](../etl/pipelines/base.py).  The regexes, month table,
error range and N are passed in from `etl/spec.py`, never retyped.

| pipeline | parsing (transform) | queries |
|---|---|---|
| MongoDB | aggregation pipeline with `$regexFind` | aggregation pipelines |
| Hive | RegexSerDe (`LINE_REGEX`) + `regexp_extract` (`REQUEST_REGEX`) in an `INSERT … SELECT` | HiveQL in `hive/hql/` |
| Pig | `REGEX_EXTRACT_ALL` in `pig/scripts/10_transform_batch.pig` | Pig Latin in `pig/scripts/` |
| MapReduce | map-only job `ParseMapper` (`java.util.regex`) | Java MapReduce jobs in `mapreduce/java/nasa/mr/Jobs.java` |

Hive, Pig and MapReduce all use `java.util.regex`: the whole line must match
`LINE_REGEX` (`Matcher.matches()`), and `REQUEST_REGEX` is searched in the request
group.  Both regexes are anchored with `^…$`, so this equals Python's `re.search`
and MongoDB's `$regexFind`.

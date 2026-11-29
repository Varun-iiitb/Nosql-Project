"""
Hadoop MapReduce execution pipeline.

All parsing, transformation and aggregation run as Java MapReduce jobs
(mapreduce/java/nasa/mr/Jobs.java) on Hadoop 3 (LocalJobRunner, local file
system).  This module stages the batches, asks the job-submitter JVM
(nasa.mr.MrEngineServer) to run a job and reads the result rows back.

Per batch:
  1. load_batch(): the batch's raw lines are written, unchanged, to
     <work_dir>/staging/batch_<id>/batch.log
  2. transform(): map-only job ParseMapper (TextInputFormat) applies
     LINE_REGEX / REQUEST_REGEX, maps the month, casts types, turns '-' into 0
     and flags malformed records -> SequenceFile<LogRecord> in parsed/batch_<id>

Queries (mapper / combiner / reducer, see Jobs.java):
  Q1  one job          (log_date, status_code)
  Q2  two chained jobs (path, host) -> path totals + top N in a single reducer
  Q3  two chained jobs (date, hour, host) -> hourly totals
BATCH scope = the same jobs with batch_id as the first key part.
"""
from __future__ import annotations

from pathlib import Path
from typing import Any

from etl import spec
from etl.batching import Batch
from etl.config import PROJECT_DIR
from etl.pipelines.base import Pipeline
from etl.pipelines.jvm_engine import (EngineServer, engine_env, ensure_jar, hadoop_command,
                                      read_json_lines, reset_dirs, write_batch_file)

MR_JAVA = PROJECT_DIR / "mapreduce" / "java"


class MapReducePipeline(Pipeline):
    name = "mapreduce"
    implemented = True

    def __init__(self, config: dict[str, Any]):
        super().__init__(config)
        mcfg = config["mapreduce"]
        self.work = Path(mcfg["work_dir"])
        jar = ensure_jar("mapreduce", MR_JAVA)
        self.server = EngineServer(
            "MapReduce",
            [hadoop_command(), "jar", str(jar), "nasa.mr.MrEngineServer"],
            engine_env(heap=mcfg.get("heap", "2g")),
            self.work / "logs" / "engine.log",
            cwd=self.work / "tmp")
        self.server.call(
            "CONFIG",
            **{
                # Hadoop: local job runner on the local file system (same as the Hive pipeline)
                "fs.defaultFS": "file:///",
                "mapreduce.framework.name": "local",
                "hadoop.tmp.dir": str(self.work / "tmp" / "hadoop"),
                "mapreduce.local.map.tasks.maximum": mcfg.get("local_map_tasks", 4),
                "mapreduce.local.reduce.tasks.maximum": mcfg.get("local_reduce_tasks", 4),
                # how often waitForCompletion() checks a finished job (default 5 s per job)
                "mapreduce.client.completion.pollinterval": 200,
                # the shared ETL semantics from etl/spec.py
                "nasa.line.regex": spec.LINE_REGEX,
                "nasa.request.regex": spec.REQUEST_REGEX,
                "nasa.months": ",".join(spec.MONTHS),
                "nasa.err.min": spec.ERROR_STATUS_MIN,
                "nasa.err.max": spec.ERROR_STATUS_MAX,
                "nasa.top.n": spec.TOP_N_RESOURCES,
                "nasa.reducers": mcfg.get("reducers", 4),
            })
        self.parsed_glob = str(self.work / "parsed" / "batch_*")

    def engine_version(self) -> str:
        return f"Hadoop MapReduce {self.server.version} (Java MapReduce jobs, local mode)"

    def prepare(self, run_id: str) -> None:
        reset_dirs(*(self.work / d for d in ("staging", "parsed", "out")))

    def load_batch(self, batch: Batch) -> None:
        """Raw Load: stage the lines unchanged for the parse job's TextInputFormat."""
        write_batch_file(self.work / "staging" / f"batch_{batch.batch_id:05d}" / "batch.log", batch.lines)

    def transform(self, batch: Batch) -> None:
        """Transform: map-only parse job -> parsed/batch_<id> (SequenceFile of LogRecord)."""
        bid = batch.batch_id
        self.server.call("PARSE", batch_id=bid,
                         input=self.work / "staging" / f"batch_{bid:05d}" / "batch.log",
                         output=self.work / "parsed" / f"batch_{bid:05d}")

    def batch_statistics(self) -> dict[int, tuple[int, int]]:
        out = self.work / "out" / "batch_stats"
        self.server.call("STATS", input=self.parsed_glob, output=out)
        return {int(r["batch_id"]): (int(r["parsed"]), int(r["malformed"])) for r in read_json_lines(out)}

    def run_query(self, query_name: str, scope: str) -> list[dict[str, Any]]:
        out = self.work / "out" / f"{query_name}.{scope}"
        self.server.call("QUERY", name=query_name, scope=scope, input=self.parsed_glob,
                         output=out, tmp=self.work / "tmp" / f"{query_name}.{scope}")
        return read_json_lines(out)

    def close(self) -> None:
        self.server.close()

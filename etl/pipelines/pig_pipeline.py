"""
Apache Pig execution pipeline.

All parsing, transformation and aggregation run INSIDE Pig: the Pig Latin
scripts in pig/scripts/*.pig are executed by Pig 0.18 (MapReduce execution
engine, Hadoop local mode).  This module only fills in the {{...}}
placeholders (shared regexes / constants from etl/spec.py, paths), asks the
Pig runner JVM (pig/java/nasa/pig/PigEngineServer.java) to execute a script
and reads the result rows back.

Per batch:
  1. load_batch(): the batch's raw lines are written, unchanged, to
     <work_dir>/staging/batch_<id>/batch.log
  2. transform(): pig/scripts/10_transform_batch.pig - LOAD with TextLoader,
     REGEX_EXTRACT_ALL with LINE_REGEX / REQUEST_REGEX, month mapping, casts,
     '-' -> 0, malformed records flagged - STORE (BinStorage) into
     <work_dir>/parsed/batch_<id>

Queries: pig/scripts/q{1,2,3}_*.{RUN,BATCH}.pig over parsed/batch_*,
results STOREd with JsonStorage.
"""
from __future__ import annotations

import re
from pathlib import Path
from typing import Any

from etl import spec
from etl.batching import Batch
from etl.config import PROJECT_DIR
from etl.pipelines.base import Pipeline
from etl.pipelines.jvm_engine import (EngineServer, engine_env, ensure_jar, hadoop_command,
                                      read_json_lines, reset_dirs, write_batch_file)

PIG_SCRIPTS = PROJECT_DIR / "pig" / "scripts"
PIG_JAVA = PROJECT_DIR / "pig" / "java"

# Schema of the stored records (BinStorage), used by every script that reads them.
PARSED_SCHEMA = ("batch_id:int, host:chararray, log_timestamp:chararray, tz_offset:chararray, "
                 "log_date:chararray, log_hour:int, http_method:chararray, resource_path:chararray, "
                 "protocol_version:chararray, status_code:int, bytes_transferred:long, "
                 "is_malformed:int, raw_line:chararray")

# output field names that differ from the result columns (RANK is a Pig keyword)
RENAME = {"resource_rank": "rank"}


def pig_string(value: str) -> str:
    """Quote a Python string as a Pig Latin string literal."""
    return "'" + value.replace("\\", "\\\\").replace("'", "\\'") + "'"


def pig_classpath(pig_home: Path) -> list[Path]:
    """The classpath bin/pig builds for Hadoop 3 (see `pig -printCmdDebug`)."""
    core = sorted(pig_home.glob("pig-*-core-h3.jar"))
    if not core:
        raise FileNotFoundError(f"Pig is not installed in {pig_home} (run scripts/setup_wsl.sh)")
    return ([pig_home / "conf"]
            + sorted((pig_home / "lib" / "hadoop3-runtime").glob("commons-collections-3*.jar"))
            + sorted((pig_home / "lib").glob("*.jar"))
            + core
            + sorted((pig_home / "lib" / "h3").glob("*.jar")))


class PigPipeline(Pipeline):
    name = "pig"
    implemented = True

    def __init__(self, config: dict[str, Any]):
        super().__init__(config)
        pcfg = config["pig"]
        self.work = Path(pcfg["work_dir"])
        self.pig_home = Path(pcfg["pig_home"])
        jar = ensure_jar("pig", PIG_JAVA)
        tmp = self.work / "tmp"
        props = {
            "pig.temp.dir": tmp / "pig",
            "hadoop.tmp.dir": tmp / "hadoop",
            "mapreduce.local.map.tasks.maximum": pcfg.get("local_map_tasks", 4),
            "mapreduce.local.reduce.tasks.maximum": pcfg.get("local_reduce_tasks", 4),
            "mapreduce.client.completion.pollinterval": 200,
            "pig.ats.enabled": "false",
        }
        self.server = EngineServer(
            "Pig",
            [hadoop_command(), "jar", str(jar), "nasa.pig.PigEngineServer"]
            + [f"{k}={v}" for k, v in props.items()],
            engine_env(pig_classpath(self.pig_home), pcfg.get("heap", "2g"),
                       f"-Dpig.home.dir={self.pig_home} -Dpig.log.dir={self.work / 'logs'}"),
            self.work / "logs" / "engine.log",
            cwd=tmp)
        self.common = {
            "LINE_REGEX": pig_string(spec.LINE_REGEX),
            "REQUEST_REGEX": pig_string(spec.REQUEST_REGEX),
            "MONTH_WHEN": " ".join(f"WHEN {pig_string(m)} THEN '{i:02d}'"
                                   for i, m in enumerate(spec.MONTHS, 1)),
            "SCHEMA": PARSED_SCHEMA,
            "PARSED_GLOB": pig_string(str(self.work / "parsed" / "batch_*")),
            "TOP_N": spec.TOP_N_RESOURCES,
            "ERR_MIN": spec.ERROR_STATUS_MIN,
            "ERR_MAX": spec.ERROR_STATUS_MAX,
        }

    # -- helpers ---------------------------------------------------------
    def _run_script(self, file_name: str, rendered_name: str, **params: Any) -> None:
        """Fill in hive-style {{NAME}} placeholders, save the script, run it in Pig."""
        text = (PIG_SCRIPTS / file_name).read_text(encoding="utf-8")
        values = self.common | params

        def sub(m: re.Match) -> str:
            if m.group(1) not in values:
                raise KeyError(f"{file_name}: no value for placeholder {{{{{m.group(1)}}}}}")
            return str(values[m.group(1)])

        script = self.work / "scripts" / rendered_name
        script.parent.mkdir(parents=True, exist_ok=True)
        script.write_text(re.sub(r"\{\{(\w+)\}\}", sub, text), encoding="utf-8")
        self.server.call("RUN", script=script)

    def _out_dir(self, name: str) -> Path:
        out = self.work / "out" / name
        reset_dirs(out)
        out.rmdir()                       # Pig refuses to STORE into an existing directory
        return out

    # -- Pipeline API ----------------------------------------------------
    def engine_version(self) -> str:
        # e.g. "Apache Pig version 0.18.0 (r1926484) \ncompiled ... on Hadoop 3.4.3"
        v = self.server.version
        pig = re.search(r"version (\S+)", v)
        hadoop = re.search(r"on Hadoop (\S+)", v)
        return (f"Apache Pig {pig.group(1) if pig else v.split()[0]} (MapReduce engine, local mode"
                f"{', Hadoop ' + hadoop.group(1) if hadoop else ''})")

    def prepare(self, run_id: str) -> None:
        reset_dirs(*(self.work / d for d in ("staging", "parsed", "out", "scripts")))

    def load_batch(self, batch: Batch) -> None:
        """Raw Load: stage the lines unchanged for Pig's TextLoader."""
        write_batch_file(self.work / "staging" / f"batch_{batch.batch_id:05d}" / "batch.log", batch.lines)

    def transform(self, batch: Batch) -> None:
        """Transform: 10_transform_batch.pig parses the batch into parsed/batch_<id>."""
        bid = batch.batch_id
        self._run_script("10_transform_batch.pig", f"transform_batch_{bid:05d}.pig",
                         BATCH_ID=bid,
                         BATCH_IN=pig_string(str(self.work / "staging" / f"batch_{bid:05d}" / "batch.log")),
                         PARSED_OUT=pig_string(str(self.work / "parsed" / f"batch_{bid:05d}")))

    def batch_statistics(self) -> dict[int, tuple[int, int]]:
        out = self._out_dir("batch_stats")
        self._run_script("30_batch_stats.pig", "batch_stats.pig", OUT=pig_string(str(out)))
        return {int(r["batch_id"]): (int(r["parsed"]), int(r["malformed"])) for r in read_json_lines(out)}

    def run_query(self, query_name: str, scope: str) -> list[dict[str, Any]]:
        out = self._out_dir(f"{query_name}.{scope}")
        self._run_script(f"{query_name}.{scope}.pig", f"{query_name}.{scope}.pig", OUT=pig_string(str(out)))
        return [{RENAME.get(k, k): v for k, v in row.items()} for row in read_json_lines(out)]

    def close(self) -> None:
        self.server.close()

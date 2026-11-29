"""
Shared plumbing for the two JVM-based pipelines (Pig and MapReduce).

Each of them runs ONE long-lived Java process per run (started before the
runtime clock, like HiveServer2 for the Hive pipeline):

    pig        nasa.pig.PigEngineServer   executes the Pig Latin scripts in pig/scripts/
    mapreduce  nasa.mr.MrEngineServer     submits the Java MapReduce jobs in mapreduce/java/

Both are launched through `hadoop jar` (Hadoop 3, LocalJobRunner on the local
file system) and talk a one-line-per-command protocol on stdin / stdout:

    request:  COMMAND<TAB>key=value<TAB>...        values URL-encoded
    reply:    @@OK[<TAB>key=value...]  |  @@ERR<TAB>message

Engine logs (Hadoop / Pig) go to <work_dir>/logs/engine.log.
"""
from __future__ import annotations

import json
import os
import shutil
import subprocess
from collections import deque
from pathlib import Path
from typing import Any, Iterable
from urllib.parse import quote, unquote_plus

from etl.config import PROJECT_DIR

BUILD_SCRIPT = PROJECT_DIR / "scripts" / "build_java.sh"


class EngineError(RuntimeError):
    pass


def hadoop_command() -> str:
    home = os.environ.get("HADOOP_HOME")
    if not home or not (Path(home) / "bin" / "hadoop").exists():
        raise EngineError("HADOOP_HOME is not set or invalid - start the tool with ./nasa-etl "
                          "(it sources scripts/env.sh)")
    return str(Path(home) / "bin" / "hadoop")


def ensure_jar(kind: str, source_dir: Path) -> Path:
    """Build $NASA_ETL_HOME/build/nasa-<kind>.jar when missing or older than its sources."""
    jar = Path(os.environ["NASA_ETL_HOME"]) / "build" / f"nasa-{kind}.jar"
    sources = list(source_dir.rglob("*.java"))
    if not sources:
        raise EngineError(f"no Java sources found in {source_dir}")
    if not jar.exists() or max(p.stat().st_mtime for p in sources) > jar.stat().st_mtime:
        r = subprocess.run(["bash", str(BUILD_SCRIPT), kind], capture_output=True, text=True)
        if r.returncode != 0 or not jar.exists():
            raise EngineError(f"building {jar.name} failed:\n{r.stdout}{r.stderr}")
    return jar


def reset_dirs(*dirs: Path) -> None:
    for d in dirs:
        shutil.rmtree(d, ignore_errors=True)
        d.mkdir(parents=True, exist_ok=True)


def write_batch_file(path: Path, lines: list[str]) -> None:
    """Stage a batch's raw lines unchanged, one record per line (same as the Hive pipeline)."""
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, "w", encoding="utf-8", newline="\n") as fh:
        fh.write("\n".join(lines))
        fh.write("\n")


def read_json_lines(out_dir: Path) -> list[dict[str, Any]]:
    """Rows written by the engine: every part-* file in out_dir, one JSON object per line."""
    rows: list[dict[str, Any]] = []
    for part in sorted(out_dir.glob("part-*")):
        with open(part, encoding="utf-8") as fh:
            rows.extend(json.loads(line) for line in fh if line.strip())
    return rows


class EngineServer:
    """A running engine JVM and its stdin / stdout command channel."""

    def __init__(self, label: str, argv: list[str], env: dict[str, str], log_path: Path, cwd: Path):
        self.label = label
        self.log_path = log_path
        log_path.parent.mkdir(parents=True, exist_ok=True)
        cwd.mkdir(parents=True, exist_ok=True)
        self._log = open(log_path, "ab")
        self.proc = subprocess.Popen(argv, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                                     stderr=self._log, env=env, cwd=str(cwd))
        self.version = self._reply("READY").get("version", "?")

    def _log_tail(self, n: int = 15) -> str:
        try:
            with open(self.log_path, encoding="utf-8", errors="replace") as fh:
                return "".join(deque(fh, n))
        except OSError:
            return ""

    def _reply(self, expect: str = "OK") -> dict[str, str]:
        while True:
            raw = self.proc.stdout.readline()
            if not raw:
                code = self.proc.poll()
                raise EngineError(f"the {self.label} engine process ended unexpectedly (exit code {code}). "
                                  f"Last lines of {self.log_path}:\n{self._log_tail()}")
            line = raw.decode("utf-8", "replace").rstrip("\r\n")
            if not line.startswith("@@"):
                continue                      # not part of the protocol
            tag, *fields = line[2:].split("\t")
            if tag == "ERR":
                msg = unquote_plus(fields[0]) if fields else "unknown error"
                raise EngineError(f"{self.label}: {msg}\n(full stack trace in {self.log_path})")
            if tag != expect:
                raise EngineError(f"{self.label}: unexpected reply {line[:200]!r}")
            return {k: unquote_plus(v) for k, _, v in (f.partition("=") for f in fields)}

    def call(self, command: str, **args: Any) -> dict[str, str]:
        line = command + "".join(f"\t{k}={quote(str(v), safe='')}" for k, v in args.items()) + "\n"
        if self.proc.poll() is not None:
            raise EngineError(f"the {self.label} engine process is not running "
                              f"(exit code {self.proc.returncode}), see {self.log_path}")
        self.proc.stdin.write(line.encode("utf-8"))
        self.proc.stdin.flush()
        return self._reply()

    def close(self) -> None:
        try:
            if self.proc.poll() is None:
                try:
                    self.proc.stdin.write(b"QUIT\n")
                    self.proc.stdin.flush()
                    self.proc.wait(timeout=60)
                except (OSError, subprocess.TimeoutExpired):
                    self.proc.kill()
                    self.proc.wait()
        finally:
            self._log.close()


def engine_env(classpath: Iterable[str] = (), heap: str = "2g", extra_opts: str = "") -> dict[str, str]:
    env = dict(os.environ)
    env["LANG"] = env["LC_ALL"] = "C.UTF-8"
    cp = ":".join(str(p) for p in classpath)
    if cp:
        env["HADOOP_CLASSPATH"] = cp
    env["HADOOP_CLIENT_OPTS"] = f"-Xmx{heap} -Dfile.encoding=UTF-8 {extra_opts}".strip()
    return env

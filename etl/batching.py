"""
Common batch reader used by every pipeline's Extract step.

* The input is the configured log files read in order, as one record stream.
* A record is one line.  Line terminators follow Hadoop's LineRecordReader
  (\\n, \\r\\n or \\r); a last line without terminator is still a record.
* Bytes are decoded as UTF-8; invalid byte sequences become U+FFFD (the same
  policy Hadoop's Text uses).  Nothing else is changed: no trimming, cleaning
  or filtering happens here.  Parsing is the selected engine's job.
* Batch IDs start at 1 and increase by one.  Every batch holds `batch_size`
  records except possibly the last, which is still a valid batch.  Empty
  batches are never produced.  Batches span file boundaries.
"""
from __future__ import annotations

import os
from dataclasses import dataclass
from typing import Iterable, Iterator


@dataclass
class Batch:
    batch_id: int
    first_record_no: int      # 1-based position of the first record in the input stream
    lines: list[str]

    @property
    def size(self) -> int:
        return len(self.lines)


def iter_records(paths: Iterable[str]) -> Iterator[str]:
    for path in paths:
        # newline=None: \r\n and \r are translated to \n (= Hadoop LineRecordReader)
        with open(path, "r", encoding="utf-8", errors="replace", newline=None) as fh:
            for line in fh:
                yield line[:-1] if line.endswith("\n") else line


def iter_batches(paths: Iterable[str], batch_size: int) -> Iterator[Batch]:
    if batch_size <= 0:
        raise ValueError("batch_size must be a positive integer")
    batch_id, first, buf = 1, 1, []
    for line in iter_records(paths):
        buf.append(line)
        if len(buf) == batch_size:
            yield Batch(batch_id, first, buf)
            batch_id += 1
            first += len(buf)
            buf = []
    if buf:
        yield Batch(batch_id, first, buf)


def check_inputs(paths: Iterable[str]) -> list[str]:
    paths = [os.path.expanduser(p) for p in paths]
    missing = [p for p in paths if not os.path.isfile(p)]
    if missing:
        raise FileNotFoundError(
            "Input log file(s) not found: " + ", ".join(missing)
            + "\nRun scripts/setup_wsl.sh first (downloads + decompresses the NASA logs).")
    return paths

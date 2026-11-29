#!/usr/bin/env python3
"""
mongo_peek.py: look inside MongoDB (read-only demo helper, no mongosh needed).

    ./nasa-mongo                       collections, counts, a parsed + the malformed document
    ./nasa-mongo --line "<raw log line>"
                                                     parse one line live with the real PARSE_PIPELINE

The --line mode runs the pipeline's own parse stages (everything except the
final $merge) on a temporary collection, so parsed_logs is never touched.
"""
from __future__ import annotations

import argparse
import sys
from pathlib import Path
from pprint import pformat

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from pymongo import MongoClient                                       # noqa: E402

from etl.config import load_config                                    # noqa: E402
from etl.pipelines.mongodb_pipeline import PARSE_PIPELINE, PARSED, RAW  # noqa: E402

SCRATCH = "demo_scratch"


def show(title: str, doc) -> None:
    print(f"\n--- {title} ---")
    print(pformat(doc, sort_dicts=False, width=100))


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description="Read-only look inside the MongoDB pipeline's collections")
    ap.add_argument("--config")
    ap.add_argument("--line", help="parse this raw log line inside MongoDB and print the result")
    args = ap.parse_args(argv)

    cfg = load_config(args.config)["mongodb"]
    client = MongoClient(cfg["uri"], serverSelectionTimeoutMS=5000)
    db = client[cfg["database"]]

    if args.line is not None:
        try:
            db[SCRATCH].drop()
            db[SCRATCH].insert_one({"batch_id": 0, "line": args.line})
            parse_only = [s for s in PARSE_PIPELINE if "$merge" not in s]
            for doc in db[SCRATCH].aggregate(parse_only):
                doc.pop("_id", None)
                show("parsed by MongoDB ($regexFind aggregation)", doc)
        finally:
            db[SCRATCH].drop()
        return 0

    print(f"MongoDB {client.server_info()['version']}  database '{db.name}'")
    for name in (RAW, PARSED):
        n = db[name].estimated_document_count() if name in db.list_collection_names() else 0
        print(f"  {name:12s} {n:>12,} documents")

    parsed = db[PARSED]
    valid = parsed.count_documents({"is_malformed": False})
    bad = parsed.count_documents({"is_malformed": True})
    batches = len(parsed.distinct("batch_id"))
    print(f"  valid {valid:,}   malformed {bad:,}   batches {batches}")

    doc = parsed.find_one({"is_malformed": False}, {"_id": 0})
    show("a parsed document", doc)
    for doc in parsed.find({"is_malformed": True}, {"_id": 0}).limit(5):
        show("a malformed document", doc)
    return 0


if __name__ == "__main__":
    sys.exit(main())

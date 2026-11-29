"""
MongoDB execution pipeline.

All parsing, cleaning, transformation and aggregation run INSIDE MongoDB as
aggregation pipelines; Python only ships raw lines in and reads results out.

Per batch:
  1. load_batch(): the batch's raw lines are inserted unchanged into the
     staging collection `raw_staging` as {batch_id, line}    (insert_many)
  2. transform(): PARSE_PIPELINE runs on `raw_staging`: $regexFind with the shared
     LINE_REGEX / REQUEST_REGEX, month lookup, type conversion, '-' -> 0,
     malformed flagging, and $merge appends the structured documents to
     `parsed_logs`
  3. `raw_staging` is dropped, ready for the next batch

Queries (Q1-Q3, RUN and BATCH scope) are aggregation pipelines over
`parsed_logs` (malformed documents excluded with {is_malformed: false}).
Distinct counts use a two-level $group (exact, and spillable to disk).
"""
from __future__ import annotations

from typing import Any

from etl import spec
from etl.batching import Batch
from etl.pipelines.base import Pipeline

RAW = "raw_staging"
PARSED = "parsed_logs"

MONTH_NUMBERS = [f"{i:02d}" for i in range(1, 13)]


def _cap(i: int) -> dict:
    """i-th capture group (0-based) of the line regex."""
    return {"$arrayElemAt": ["$$c", i]}


# ---------------------------------------------------------------------------
# Transform: raw line -> structured document
# ---------------------------------------------------------------------------
_VALID_DOC = {
    "batch_id": "$batch_id",
    "is_malformed": False,
    "host": _cap(0),
    "timestamp": {"$dateFromString": {          # wall-clock time as written (no tz shift)
        "dateString": {"$concat": ["$$log_date", " ", _cap(4), ":", _cap(5), ":", _cap(6)]},
        "format": "%Y-%m-%d %H:%M:%S", "timezone": "UTC", "onError": None}},
    "tz_offset": _cap(7),
    "log_date": "$$log_date",
    "log_hour": {"$toInt": _cap(4)},
    "http_method": {"$arrayElemAt": ["$$req.captures", 0]},
    "resource_path": {"$arrayElemAt": ["$$req.captures", 1]},
    "protocol_version": {"$arrayElemAt": ["$$req.captures", 2]},
    "status_code": {"$toInt": _cap(9)},
    "bytes_transferred": {"$cond": [{"$eq": [_cap(10), "-"]}, {"$toLong": 0}, {"$toLong": _cap(10)}]},
}

PARSE_PIPELINE: list[dict] = [
    {"$project": {
        "_id": 0, "batch_id": 1, "line": 1,
        "m": {"$regexFind": {"input": "$line", "regex": spec.LINE_REGEX}},
    }},
    {"$set": {"month_idx": {"$cond": [
        {"$eq": [{"$ifNull": ["$m", None]}, None]}, -1,
        {"$indexOfArray": [list(spec.MONTHS), {"$arrayElemAt": ["$m.captures", 2]}]}]}}},
    {"$replaceWith": {"$cond": [
        {"$lt": ["$month_idx", 0]},
        # malformed: keep it (flagged) so it is counted, never silently dropped
        {"batch_id": "$batch_id", "is_malformed": True,
         "raw_line": {"$cond": [{"$eq": [{"$ifNull": ["$m", None]}, None]}, "$line", None]}},
        {"$let": {
            "vars": {"c": "$m.captures"},
            "in": {"$let": {
                "vars": {
                    "log_date": {"$concat": [_cap(3), "-",
                                             {"$arrayElemAt": [MONTH_NUMBERS, "$month_idx"]}, "-", _cap(1)]},
                    "req": {"$regexFind": {"input": _cap(8), "regex": spec.REQUEST_REGEX}},
                },
                "in": _VALID_DOC,
            }},
        }},
    ]}},
    {"$merge": {"into": PARSED, "whenMatched": "fail", "whenNotMatched": "insert"}},
]

BATCH_STATS_PIPELINE = [
    {"$group": {"_id": "$batch_id",
                "parsed": {"$sum": {"$cond": ["$is_malformed", 0, 1]}},
                "malformed": {"$sum": {"$cond": ["$is_malformed", 1, 0]}}}},
    {"$sort": {"_id": 1}},
]

# ---------------------------------------------------------------------------
# Queries.  `by_batch` adds batch_id to every grouping key (BATCH scope).
# ---------------------------------------------------------------------------
VALID = {"$match": {"is_malformed": False}}
IS_ERROR = {"$and": [{"$gte": ["$status_code", spec.ERROR_STATUS_MIN]},
                     {"$lte": ["$status_code", spec.ERROR_STATUS_MAX]}]}


def _key(by_batch: bool, **fields) -> dict:
    """Grouping key over parsed documents (adds batch_id for BATCH scope)."""
    return ({"batch_id": "$batch_id"} if by_batch else {}) | fields


def _key2(by_batch: bool, **fields) -> dict:
    """Grouping key over the output of a previous $group (batch_id is inside _id)."""
    return ({"batch_id": "$_id.batch_id"} if by_batch else {}) | fields


def _out(by_batch: bool, **fields) -> dict:
    proj = {"_id": 0} | ({"batch_id": "$_id.batch_id"} if by_batch else {})
    return {"$project": proj | fields}


def q1_daily_traffic(by_batch: bool) -> list[dict]:
    return [
        VALID,
        {"$group": {"_id": _key(by_batch, log_date="$log_date", status_code="$status_code"),
                    "request_count": {"$sum": 1},
                    "total_bytes": {"$sum": "$bytes_transferred"}}},
        _out(by_batch, log_date="$_id.log_date", status_code="$_id.status_code",
             request_count=1, total_bytes=1),
        {"$sort": ({"batch_id": 1} if by_batch else {}) | {"log_date": 1, "status_code": 1}},
    ]


def q2_top_resources(by_batch: bool) -> list[dict]:
    return [
        VALID,
        {"$match": {"resource_path": {"$ne": None}}},
        # level 1: one group per (path, host)  -> exact distinct hosts in level 2
        {"$group": {"_id": _key(by_batch, path="$resource_path", host="$host"),
                    "n": {"$sum": 1}, "b": {"$sum": "$bytes_transferred"}}},
        {"$group": {"_id": _key2(by_batch, path="$_id.path"),
                    "request_count": {"$sum": "$n"},
                    "total_bytes": {"$sum": "$b"},
                    "distinct_host_count": {"$sum": 1}}},
        # top 20 (per batch for BATCH scope): request_count DESC, resource_path ASC
        {"$group": {"_id": "$_id.batch_id" if by_batch else None,
                    "top": {"$topN": {"n": spec.TOP_N_RESOURCES,
                                      "sortBy": {"request_count": -1, "_id.path": 1},
                                      "output": {"resource_path": "$_id.path",
                                                 "request_count": "$request_count",
                                                 "total_bytes": "$total_bytes",
                                                 "distinct_host_count": "$distinct_host_count"}}}}},
        {"$unwind": {"path": "$top", "includeArrayIndex": "pos"}},
        {"$project": {"_id": 0, **({"batch_id": "$_id"} if by_batch else {}),
                      "rank": {"$add": ["$pos", 1]},
                      "resource_path": "$top.resource_path",
                      "request_count": "$top.request_count",
                      "total_bytes": "$top.total_bytes",
                      "distinct_host_count": "$top.distinct_host_count"}},
        {"$sort": ({"batch_id": 1} if by_batch else {}) | {"rank": 1}},
    ]


def q3_hourly_errors(by_batch: bool) -> list[dict]:
    return [
        VALID,
        # level 1: one group per (date, hour, host)
        {"$group": {"_id": _key(by_batch, log_date="$log_date", log_hour="$log_hour", host="$host"),
                    "total": {"$sum": 1},
                    "errors": {"$sum": {"$cond": [IS_ERROR, 1, 0]}}}},
        {"$group": {"_id": _key2(by_batch, log_date="$_id.log_date", log_hour="$_id.log_hour"),
                    "total_request_count": {"$sum": "$total"},
                    "error_request_count": {"$sum": "$errors"},
                    "distinct_error_hosts": {"$sum": {"$cond": [{"$gt": ["$errors", 0]}, 1, 0]}}}},
        _out(by_batch, log_date="$_id.log_date", log_hour="$_id.log_hour",
             error_request_count=1, total_request_count=1,
             error_rate={"$divide": ["$error_request_count", "$total_request_count"]},
             distinct_error_hosts=1),
        {"$sort": ({"batch_id": 1} if by_batch else {}) | {"log_date": 1, "log_hour": 1}},
    ]


QUERY_BUILDERS = {
    "q1_daily_traffic": q1_daily_traffic,
    "q2_top_resources": q2_top_resources,
    "q3_hourly_errors": q3_hourly_errors,
}


class MongoDBPipeline(Pipeline):
    name = "mongodb"

    def __init__(self, config: dict[str, Any]):
        super().__init__(config)
        from pymongo import MongoClient  # lazy: only needed for this pipeline

        mcfg = config["mongodb"]
        self.client = MongoClient(mcfg["uri"], serverSelectionTimeoutMS=5000)
        self.db = self.client[mcfg["database"]]
        self.insert_chunk = int(mcfg.get("insert_chunk", 20000))

    def engine_version(self) -> str:
        return "MongoDB " + self.client.server_info()["version"]

    def prepare(self, run_id: str) -> None:
        self.client.admin.command("ping")
        self.db.drop_collection(RAW)
        self.db.drop_collection(PARSED)
        self.db.create_collection(RAW)
        self.db.create_collection(PARSED)

    def load_batch(self, batch: Batch) -> None:
        """Raw Load: the batch's lines, unchanged, into the staging collection."""
        raw = self.db[RAW]
        docs = [{"batch_id": batch.batch_id, "line": line} for line in batch.lines]
        for i in range(0, len(docs), self.insert_chunk):
            raw.insert_many(docs[i:i + self.insert_chunk], ordered=False)

    def transform(self, batch: Batch) -> None:
        """Transform: PARSE_PIPELINE ($regexFind ...) appends structured docs to parsed_logs."""
        raw = self.db[RAW]
        raw.aggregate(PARSE_PIPELINE, allowDiskUse=True)
        raw.drop()          # staging is per batch; the structured data now lives in parsed_logs

    def batch_statistics(self) -> dict[int, tuple[int, int]]:
        return {d["_id"]: (d["parsed"], d["malformed"])
                for d in self.db[PARSED].aggregate(BATCH_STATS_PIPELINE, allowDiskUse=True)}

    def run_query(self, query_name: str, scope: str) -> list[dict[str, Any]]:
        pipeline = QUERY_BUILDERS[query_name](by_batch=(scope == spec.SCOPE_BATCH))
        return list(self.db[PARSED].aggregate(pipeline, allowDiskUse=True))

    def close(self) -> None:
        self.client.close()

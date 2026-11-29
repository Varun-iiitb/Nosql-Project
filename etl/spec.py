"""
Single source of truth for the ETL semantics shared by ALL pipelines.

Every pipeline (MongoDB, Hive, and the Pig / MapReduce pipelines) must use the
exact regular expressions, month table, field rules and query definitions in
this module.  docs/SPEC.md explains every rule in prose.

The regexes are written in the common subset of Java regex (Hive, Pig,
MapReduce), PCRE2 (MongoDB $regexFind) and Python `re` (reference checker):
only ^ $ \\S \\s \\d [..] {m} (?:..) greedy/lazy quantifiers and alternation are
used, so the three engines give identical matches.
"""

# ---------------------------------------------------------------------------
# 1. Record (line) parsing  -- Common Log Format
#    host ident authuser [DD/Mon/YYYY:HH:MM:SS -ZZZZ] "request" status bytes
# ---------------------------------------------------------------------------
LINE_REGEX = (
    r'^(\S+) \S+ \S+ '                                   # 1 host, ident, authuser
    r'\[(\d{2})/([A-Za-z]{3})/(\d{4}):'                   # 2 day, 3 month, 4 year
    r'(\d{2}):(\d{2}):(\d{2}) ([+-]\d{4})\] '             # 5 hour, 6 min, 7 sec, 8 tz
    r'"(.*)" '                                            # 9 request (greedy: tolerates quotes inside)
    r'(\d{3}) '                                           # 10 status code
    r'(\d+|-)$'                                           # 11 bytes ("-" means 0)
)
LINE_GROUPS = ("host", "day", "month", "year", "hour", "minute", "second",
               "tz", "request", "status", "bytes")

# ---------------------------------------------------------------------------
# 2. Request parsing  "METHOD PATH PROTOCOL"  (each part may be absent)
#    method   = first token
#    path     = everything between method and an optional trailing HTTP/x token
#               (paths with embedded spaces are kept whole)
#    protocol = trailing token only if it starts with "HTTP/"
#    Absent parts are NULL.  A request that does not match (empty request,
#    leading blank) gives NULL for all three -- the record is still valid.
# ---------------------------------------------------------------------------
REQUEST_REGEX = r'^(\S+)(?:\s+(.+?))?(?:\s+(HTTP/\S+))?\s*$'

# ---------------------------------------------------------------------------
# 3. Month table (case-sensitive). Unknown month => malformed record.
# ---------------------------------------------------------------------------
MONTHS = ("Jan", "Feb", "Mar", "Apr", "May", "Jun",
          "Jul", "Aug", "Sep", "Oct", "Nov", "Dec")

# ---------------------------------------------------------------------------
# 4. Derived fields (no time-zone conversion: the wall-clock time written in
#    the log is used as-is; the offset is kept separately).
#      log_date          'YYYY-MM-DD'   from day/month/year
#      log_hour          int 0..23      from hour
#      timestamp         'YYYY-MM-DD HH:MM:SS'
#      status_code       int
#      bytes_transferred int64, '-' -> 0
#    A record is MALFORMED when LINE_REGEX does not match or the month is not
#    in MONTHS.  Malformed records are kept (flagged), counted per batch and
#    excluded from every query.
# ---------------------------------------------------------------------------
ERROR_STATUS_MIN = 400
ERROR_STATUS_MAX = 599
TOP_N_RESOURCES = 20

# ---------------------------------------------------------------------------
# 5. Queries and their output schema (identical for every pipeline)
# ---------------------------------------------------------------------------
QUERIES = {
    "q1_daily_traffic": {
        "title": "Query 1: Daily Traffic Summary",
        "columns": ["log_date", "status_code", "request_count", "total_bytes"],
    },
    "q2_top_resources": {
        "title": "Query 2: Top Requested Resources",
        # rank is 1..20, ordered by request_count DESC, resource_path ASC (tie-break)
        "columns": ["rank", "resource_path", "request_count", "total_bytes", "distinct_host_count"],
    },
    "q3_hourly_errors": {
        "title": "Query 3: Hourly Error Analysis",
        "columns": ["log_date", "log_hour", "error_request_count", "total_request_count",
                    "error_rate", "distinct_error_hosts"],
    },
}
QUERY_NAMES = tuple(QUERIES)


def query_selection(names) -> tuple[str, ...]:
    """Normalise a selection of queries to QUERY_NAMES order (empty / None = all three).

    Accepts full names (q1_daily_traffic), short names (q1) or numbers (1),
    as a list or as one comma / space separated string.
    """
    if names is None:
        return QUERY_NAMES
    if isinstance(names, str):
        names = [names]
    tokens = [t.strip().lower() for n in names for t in str(n).replace(",", " ").split() if t.strip()]
    if not tokens or tokens == ["all"]:
        return QUERY_NAMES
    chosen = set()
    for t in tokens:
        match = [q for i, q in enumerate(QUERY_NAMES, 1)
                 if t in (q, q.split("_")[0], str(i))]
        if not match:
            raise ValueError(f"unknown query '{t}' (use 1, 2, 3, q1, q2, q3 or all)")
        chosen.update(match)
    return tuple(q for q in QUERY_NAMES if q in chosen)


def stored_query_selection(text: str | None) -> tuple[str, ...]:
    """The `runs.queries` column (comma separated, NULL for runs stored before it existed = all)."""
    return query_selection(text.split(",")) if text else QUERY_NAMES

# Result scopes: every query is evaluated
#   RUN   -> over all valid records of the run       (batch_id NULL)
#   BATCH -> separately over the records of each batch (batch_id = 1..n)
SCOPE_RUN = "RUN"
SCOPE_BATCH = "BATCH"

PIPELINES = ("pig", "mapreduce", "mongodb", "hive")

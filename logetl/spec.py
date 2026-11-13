"""Canonical parsing specification -- the single source of truth for all four pipelines.

Every backend receives exactly these two regular expressions (the controller only adds the
string-literal escaping that the target language needs).  The expressions use only syntax that
behaves identically in java.util.regex (MapReduce, Pig, Hive) and PCRE2 (MongoDB).

Rules
-----
1. A line is WELL-FORMED iff it matches LINE_RE in full.  Otherwise it is MALFORMED: it is counted
   and kept in a side store, never silently dropped.
2. Capture groups of LINE_RE:
     1 host | 2 ident | 3 user | 4 day | 5 month name | 6 year | 7 hour | 8 minute | 9 second
     10 UTC offset | 11 request string (greedy: may contain spaces and quotes) | 12 status | 13 bytes
3. log_date = yyyy-mm-dd and log_hour = hh are taken from the timestamp AS WRITTEN IN THE LOG
   (no time-zone conversion).  timestamp = 'yyyy-mm-dd hh:mi:ss'.
4. bytes '-' -> 0.
5. The request string is matched in full against REQ_RE:
     1 http_method | 2 resource_path | 3 protocol_version (optional)
   If it does not match, http_method and protocol_version are NULL and resource_path is the whole
   request string (the record is still well-formed).
6. error request  <=>  400 <= status_code <= 599.
7. error_rate = error_request_count / total_request_count rounded half-up to 6 decimals, computed
   with integer arithmetic so that every engine produces the identical value:
       micro = (2000000 * errors + total) div (2 * total);   error_rate = micro / 1000000
8. Top-20 order: request_count DESC, then resource_path ASC (binary order) as tie-break.
"""

MONTHS = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"]

LINE_RE_BODY = (
    r'(\S+) (\S+) (\S+) '
    r'\[(\d{2})/(' + "|".join(MONTHS) + r')/(\d{4}):(\d{2}):(\d{2}):(\d{2}) ([+-]\d{4})\] '
    r'"(.*)" (\d{3}) (\d+|-)'
)
REQ_RE_BODY = r'([A-Z]+) (\S.*?)(?: (HTTP/[0-9]+\.[0-9]+))?'

# (?s): '.' matches every character; \A ... \z: the whole line, nothing else.
FLAGS = "(?s)"
LINE_RE_FULL = FLAGS + LINE_RE_BODY          # for engines that use full-match semantics
REQ_RE_FULL = FLAGS + REQ_RE_BODY
LINE_RE_ANCHORED = FLAGS + r"\A" + LINE_RE_BODY + r"\z"   # for engines that use find semantics
REQ_RE_ANCHORED = FLAGS + r"\A" + REQ_RE_BODY + r"\z"

TOP_N = 20
ERROR_MIN, ERROR_MAX = 400, 599

QUERIES = {
    "q1": ("Q1 Daily Traffic Summary", ["log_date", "status_code", "request_count", "total_bytes"]),
    "q2": ("Q2 Top Requested Resources",
           ["resource_path", "request_count", "total_bytes", "distinct_host_count"]),
    "q3": ("Q3 Hourly Error Analysis",
           ["log_date", "log_hour", "error_request_count", "total_request_count", "error_rate",
            "distinct_error_hosts"]),
}


def sql_escape(regex: str) -> str:
    """Escape a regex for use inside a single-quoted Pig Latin / HiveQL string literal."""
    return regex.replace("\\", "\\\\").replace("'", "\\'")

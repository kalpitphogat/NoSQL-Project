"""Canonical parsing specification -- the single source of truth for all four pipelines.

Every backend receives exactly these two regular expressions (the controller only adds the
string-literal escaping that the target language needs).  The expressions use only syntax that
behaves identically in java.util.regex (MapReduce, Pig, Hive) and PCRE2 (MongoDB): explicit ASCII
character classes, one lookahead, no \\d or \\S.

Rules
-----
1. Records are separated by LF only.  The end of an input file always ends a record, so the cut-off
   last line of the July file is a record of its own.  A CR is ordinary data.
2. A line is WELL-FORMED iff it matches LINE_RE in full.  Otherwise it is MALFORMED: it is counted
   and kept in a side store, never silently dropped.
3. Capture groups of LINE_RE:
     1 host | 2 ident | 3 user | 4 day | 5 month name | 6 year | 7 hour | 8 minute | 9 second
     10 UTC offset | 11 request string (greedy: may contain spaces and quotes) | 12 status | 13 bytes
   host, ident and user are runs of printable ASCII without a space.  The date is a real calendar
   date (days per month, leap years); hour 00-23, minute and second 00-59, offset +-hhmm with
   hh <= 14.  Status is three digits.  Bytes is 1 to 18 digits, '-' or missing.
4. log_date = yyyy-mm-dd and log_hour = hh are taken from the timestamp AS WRITTEN IN THE LOG
   (no time-zone conversion; the offset is validated, not applied).  timestamp = 'yyyy-mm-dd hh:mi:ss'.
5. bytes '-' or missing -> 0.  A longer number does not match, so the line is malformed.
6. The request string is matched in full against REQ_RE:
     1 http_method | 2 resource_path | 3 protocol_version (optional)
   If it does not match (empty, method only, no path, no letters-only method), http_method and
   protocol_version are NULL and resource_path is the whole request string (the record is still
   well-formed).  The path keeps its case, spaces and query string; a trailing HTTP/x.y is the
   protocol, anything else after the path belongs to the path.
7. Bytes >= 0x80 are decoded as UTF-8 and an invalid sequence becomes U+FFFD (Hadoop Text and the
   MongoDB driver both do this).
8. error request  <=>  400 <= status_code <= 599.
9. error_rate = error_request_count / total_request_count rounded half-up to 6 decimals, computed
   with integer arithmetic so that every engine produces the identical value:
       micro = (2000000 * errors + total) div (2 * total);   error_rate = micro / 1000000
10. Top-20 order: request_count DESC, then resource_path ASC (binary order of the UTF-8 bytes).
"""
import hashlib

PARSER_VERSION = "2.0"
ENCODING_POLICY = "utf-8-replace"

MONTHS = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"]

_D31 = r'(?:0[1-9]|[12][0-9]|3[01])/(?:Jan|Mar|May|Jul|Aug|Oct|Dec)'
_D30 = r'(?:0[1-9]|[12][0-9]|30)/(?:Apr|Jun|Sep|Nov)'
_FEB = r'(?:0[1-9]|1[0-9]|2[0-8])/Feb'
_LEAP = (r'29/Feb/(?:[0-9]{2}(?:0[48]|[2468][048]|[13579][26])'
         r'|(?:[02468][048]|[13579][26])00)')
# the lookahead checks day/month/year as a calendar date; the groups after it keep their numbers
_DATE_OK = r'(?=(?:' + _D31 + '|' + _D30 + '|' + _FEB + r')/[0-9]{4}:|' + _LEAP + ':)'
_TOKEN = r'([!-~]+)'

LINE_RE_BODY = (
    _TOKEN + ' ' + _TOKEN + ' ' + _TOKEN + ' '
    r'\[' + _DATE_OK +
    r'([0-9]{2})/(' + "|".join(MONTHS) + r')/([0-9]{4}):([01][0-9]|2[0-3]):([0-5][0-9]):([0-5][0-9]) '
    r'([+-](?:0[0-9]|1[0-4])[0-5][0-9])\] '
    r'"(.*)" ([0-9]{3})(?: ([0-9]{1,18}|-))?'
)
REQ_RE_BODY = r'([A-Z]+) ([^ ].*?)(?: (HTTP/[0-9]+\.[0-9]+))?'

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


def fingerprint() -> str:
    """Identifies the parsing rules; part of the snapshot key."""
    text = "|".join([PARSER_VERSION, ENCODING_POLICY, LINE_RE_FULL, REQ_RE_FULL])
    return hashlib.sha256(text.encode()).hexdigest()[:16]


def sql_escape(regex: str) -> str:
    """Escape a regex for use inside a single-quoted Pig Latin / HiveQL string literal."""
    return regex.replace("\\", "\\\\").replace("'", "\\'")

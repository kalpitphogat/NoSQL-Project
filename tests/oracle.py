"""Independent reference parser for the tests -- no regular expressions, no import of logetl.spec.

It is written from the rules in the project specification (see logetl/spec.py for the wording) and
walks through each line character by character, so a mistake in the shared regular expressions
cannot hide here.  It is testing code only; no pipeline uses it.

    parse(line)       -> None for a malformed line, else the dict of the nine fields (+ ident, user)
    records(data)     -> list of raw lines, LF is the only separator, the end of the data ends a record
    queries(rows)     -> Q1, Q2 and Q3 results of a list of parsed rows
"""
from collections import defaultdict

MONTHS = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"]
DAYS = [31, 28, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31]
DIGITS = "0123456789"
UPPER = "ABCDEFGHIJKLMNOPQRSTUVWXYZ"


def is_leap(year):
    return year % 4 == 0 and (year % 100 != 0 or year % 400 == 0)


def all_digits(s, low=1, high=None):
    high = high or low
    return low <= len(s) <= high and all(c in DIGITS for c in s)


def token(line, pos):
    """A run of printable ASCII (0x21-0x7e) ending at a space; returns (token, position after it)."""
    end = pos
    while end < len(line) and "!" <= line[end] <= "~":
        end += 1
    if end == pos or end >= len(line) or line[end] != " ":
        return None, pos
    return line[pos:end], end + 1


def split_request(req):
    """(method, path, protocol) of a request string; method and protocol are None if it does not
    have the form  METHOD PATH [HTTP/x.y]  (then the path is the whole request string)."""
    n = 0
    while n < len(req) and req[n] in UPPER:
        n += 1
    if n == 0 or n + 1 >= len(req) or req[n] != " " or req[n + 1] == " ":
        return None, req, None
    rest = req[n + 1:]
    cut = rest.rfind(" HTTP/")
    if cut >= 1:
        ver = rest[cut + 6:]
        major, dot, minor = ver.partition(".")
        if dot and all_digits(major, 1, len(major) or 1) and all_digits(minor, 1, len(minor) or 1):
            return req[:n], rest[:cut], "HTTP/" + ver
    return req[:n], rest, None


def parse(line):
    host, p = token(line, 0)
    if host is None:
        return None
    ident, p = token(line, p)
    if ident is None:
        return None
    user, p = token(line, p)
    if user is None:
        return None
    # [dd/Mon/yyyy:hh:mm:ss +hhmm]
    if line[p:p + 1] != "[" or len(line) < p + 30:
        return None
    ts = line[p + 1:p + 27]
    if ts[2] != "/" or ts[6] != "/" or ts[11] != ":" or ts[14] != ":" or ts[17] != ":" or ts[20] != " ":
        return None
    dd, mon, yyyy, hh, mi, ss, zone = ts[0:2], ts[3:6], ts[7:11], ts[12:14], ts[15:17], ts[18:20], ts[21:26]
    if line[p + 27:p + 30] != '] "':
        return None
    if mon not in MONTHS or not (all_digits(dd, 2) and all_digits(yyyy, 4) and all_digits(hh, 2)
                                 and all_digits(mi, 2) and all_digits(ss, 2)):
        return None
    m = MONTHS.index(mon)
    limit = 29 if (m == 1 and is_leap(int(yyyy))) else DAYS[m]
    if not 1 <= int(dd) <= limit:
        return None
    if int(hh) > 23 or int(mi) > 59 or int(ss) > 59:
        return None
    if zone[0] not in "+-" or not all_digits(zone[1:], 4) or int(zone[1:3]) > 14 or int(zone[3:5]) > 59:
        return None
    # the request ends at the LAST quote; what follows must be  " ddd"  or  " ddd bytes"
    start = p + 30
    q = line.rfind('"')
    if q < start:
        return None
    tail = line[q + 1:]
    if len(tail) < 4 or tail[0] != " " or not all_digits(tail[1:4], 3):
        return None
    status, size = tail[1:4], None
    if len(tail) > 4:
        if tail[4] != " ":
            return None
        size = tail[5:]
        if size != "-" and not all_digits(size, 1, 18):
            return None
    request = line[start:q]
    method, path, proto = split_request(request)
    return {
        "host": host, "ident": ident, "user": user,
        "timestamp": f"{yyyy}-{m + 1:02d}-{dd} {hh}:{mi}:{ss}",
        "log_date": f"{yyyy}-{m + 1:02d}-{dd}", "log_hour": int(hh),
        "http_method": method, "resource_path": path, "protocol_version": proto,
        "status_code": int(status), "bytes_transferred": 0 if size in (None, "-") else int(size),
    }


FIELDS = ["host", "timestamp", "log_date", "log_hour", "http_method", "resource_path",
          "protocol_version", "status_code", "bytes_transferred"]


def row(rec):
    return tuple(rec[f] for f in FIELDS)


def records(data):
    """Raw lines of a byte string, as text (invalid UTF-8 becomes U+FFFD)."""
    if data == b"":
        return []
    parts = data.split(b"\n")
    if parts[-1] == b"":
        parts.pop()
    return [p.decode("utf-8", errors="replace") for p in parts]


def parse_all(data):
    """(rows, malformed lines) of a byte string."""
    good, bad = [], []
    for line in records(data):
        rec = parse(line)
        if rec is None:
            bad.append(line)
        else:
            good.append(row(rec))
    return good, bad


def queries(rows):
    q1 = defaultdict(lambda: [0, 0])
    q2 = defaultdict(lambda: [0, 0, set()])
    q3 = defaultdict(lambda: [0, 0, set()])
    for host, _, date, hour, _, path, _, status, nbytes in rows:
        a = q1[(date, status)]
        a[0] += 1
        a[1] += nbytes
        b = q2[path]
        b[0] += 1
        b[1] += nbytes
        b[2].add(host)
        c = q3[(date, hour)]
        c[0] += 1
        if 400 <= status <= 599:
            c[1] += 1
            c[2].add(host)
    r1 = {k: tuple(v) for k, v in q1.items()}
    top = sorted(q2.items(), key=lambda kv: (-kv[1][0], kv[0].encode("utf-8")))[:20]
    r2 = {k: (v[0], v[1], len(v[2])) for k, v in top}
    r3 = {}
    for k, (tot, err, hosts) in q3.items():
        micro = (2000000 * err + tot) // (2 * tot)
        r3[k] = (err, tot, micro, len(hosts))
    return r1, r2, r3

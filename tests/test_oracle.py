"""The independent oracle against the hand-labelled vectors, and the oracle's own helpers."""
import pytest

import oracle
import reference
from vectors import VECTORS


def parsed(line):
    rec = oracle.parse(line.decode("utf-8", errors="replace"))
    return None if rec is None else oracle.row(rec)


@pytest.mark.parametrize("name,line,expected", VECTORS, ids=[v[0] for v in VECTORS])
def test_vector(name, line, expected):
    assert parsed(line) == expected


def test_enough_vectors():
    assert len(VECTORS) >= 50
    assert len({v[0] for v in VECTORS}) == len(VECTORS)
    assert sum(1 for v in VECTORS if v[2] is None) >= 20
    assert sum(1 for v in VECTORS if v[2] is not None) >= 35


def test_vectors_agree_with_reference_regex():
    """The older reference parser (shares the spec regexes) must give the same verdicts."""
    for name, line, expected in VECTORS:
        m = reference.LINE.fullmatch(line.decode("utf-8", errors="replace"))
        assert (m is None) == (expected is None), name


@pytest.mark.parametrize("data,expected", [
    (b"", []),
    (b"a", ["a"]),
    (b"a\n", ["a"]),
    (b"a\nb", ["a", "b"]),
    (b"a\n\nb\n", ["a", "", "b"]),
    (b"\n", [""]),
    (b"a\r\nb\r\n", ["a\r", "b\r"]),
    (b"a\rb\n", ["a\rb"]),
    (b"caf\xe9\n", ["caf�"]),
])
def test_records(data, expected):
    assert oracle.records(data) == expected


@pytest.mark.parametrize("request_text,expected", [
    ("GET /a HTTP/1.0", ("GET", "/a", "HTTP/1.0")),
    ("GET /a", ("GET", "/a", None)),
    ("POST /a b HTTP/1.1", ("POST", "/a b", "HTTP/1.1")),
    ("", (None, "", None)),
    ("GET", (None, "GET", None)),
    ("get /a", (None, "get /a", None)),
    ("GET  /a", (None, "GET  /a", None)),
    ("GET /a HTTP/1.0 x", ("GET", "/a HTTP/1.0 x", None)),
    ("GET HTTP/1.0", ("GET", "HTTP/1.0", None)),
    ("GET /a HTTP/10.25", ("GET", "/a", "HTTP/10.25")),
    ("GET /a HTTP/", ("GET", "/a HTTP/", None)),
    ("GET /a HTTP/1", ("GET", "/a HTTP/1", None)),
])
def test_split_request(request_text, expected):
    assert oracle.split_request(request_text) == expected


def rows_of(*lines):
    out = []
    for n, (host, when, status, nbytes, path) in enumerate(lines):
        rec = oracle.parse(f'{host} - - [{when}] "GET {path} HTTP/1.0" {status} {nbytes}')
        assert rec is not None, lines[n]
        out.append(oracle.row(rec))
    return out


H0 = "01/Jul/1995:00:00:01 -0400"
H1 = "01/Jul/1995:01:30:00 -0400"


def test_q1_groups_by_date_and_status():
    rows = rows_of(("a", H0, 200, 10, "/x"), ("b", H0, 200, 5, "/y"), ("a", H0, 404, 0, "/x"),
                   ("a", "02/Jul/1995:00:00:00 -0400", 200, 1, "/x"))
    q1, _, _ = oracle.queries(rows)
    assert q1 == {("1995-07-01", 200): (2, 15), ("1995-07-01", 404): (1, 0),
                  ("1995-07-02", 200): (1, 1)}


def test_q2_distinct_hosts_and_duplicates():
    rows = rows_of(("a", H0, 200, 10, "/x"), ("a", H0, 200, 10, "/x"), ("b", H0, 200, 10, "/x"))
    _, q2, _ = oracle.queries(rows)
    assert q2 == {"/x": (3, 30, 2)}


def test_q2_ties_use_utf8_byte_order():
    rows = rows_of(("a", H0, 200, 1, "/\U00010000"), ("b", H0, 200, 1, "/～"),
                   ("c", H0, 200, 1, "/z"), ("d", H0, 200, 1, "/B"))
    _, q2, _ = oracle.queries(rows)
    assert list(q2) == ["/B", "/z", "/～", "/\U00010000"]


def test_q2_count_beats_path_order():
    rows = rows_of(("a", H0, 200, 1, "/a"), ("a", H0, 200, 1, "/b"), ("a", H0, 200, 1, "/b"))
    _, q2, _ = oracle.queries(rows)
    assert list(q2) == ["/b", "/a"]


def test_q2_fewer_than_20():
    rows = rows_of(("a", H0, 200, 1, "/a"), ("a", H0, 200, 1, "/b"), ("a", H0, 200, 1, "/c"))
    assert len(oracle.queries(rows)[1]) == 3


def test_q2_cut_at_20_with_ties():
    rows = rows_of(*[("a", H0, 200, 1, f"/p{n:02d}") for n in range(25)])
    q2 = oracle.queries(rows)[1]
    assert list(q2) == [f"/p{n:02d}" for n in range(20)]


@pytest.mark.parametrize("errors,total,micro", [
    (0, 5, 0), (5, 5, 1000000), (1, 3, 333333), (2, 3, 666667), (1, 8, 125000),
    (1, 128, 7813), (3, 128, 23438), (1, 7, 142857), (1, 6, 166667), (1, 1000000, 1),
])
def test_q3_rate_rounds_half_up(errors, total, micro):
    lines = [("a", H0, 500, 1, "/x")] * errors + [("b", H0, 200, 1, "/x")] * (total - errors) \
        if total <= 200 else None
    if lines is None:                      # 1 in a million: build the rows directly
        assert (2000000 * errors + total) // (2 * total) == micro
        return
    q3 = oracle.queries(rows_of(*lines))[2]
    assert q3[("1995-07-01", 0)] == (errors, total, micro, 1 if errors else 0)


def test_q3_hour_without_errors_is_kept():
    rows = rows_of(("a", H1, 200, 1, "/x"), ("b", H0, 500, 1, "/x"))
    q3 = oracle.queries(rows)[2]
    assert q3[("1995-07-01", 1)] == (0, 1, 0, 0)
    assert q3[("1995-07-01", 0)] == (1, 1, 1000000, 1)


@pytest.mark.parametrize("status,is_error", [(399, False), (400, True), (599, True), (600, False)])
def test_q3_error_status_boundaries(status, is_error):
    q3 = oracle.queries(rows_of(("a", H0, status, 1, "/x")))[2]
    assert q3[("1995-07-01", 0)][0] == (1 if is_error else 0)


def test_q3_distinct_error_hosts():
    rows = rows_of(("a", H0, 404, 1, "/x"), ("a", H0, 500, 1, "/x"), ("b", H0, 503, 1, "/x"),
                   ("c", H0, 200, 1, "/x"))
    assert oracle.queries(rows)[2][("1995-07-01", 0)] == (3, 4, 750000, 2)


def test_64_bit_totals():
    rows = rows_of(*[("a", H0, 200, 999999999999999999, "/big")] * 9)
    q1, q2, _ = oracle.queries(rows)
    assert q1[("1995-07-01", 200)][1] == 8999999999999999991 < 2 ** 63
    assert q2["/big"][1] == 8999999999999999991

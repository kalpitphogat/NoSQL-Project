"""The two shared regular expressions (as every engine receives them) against the vectors."""
import re

import pytest

from logetl import spec
from vectors import VECTORS

LINE_FULL = re.compile(spec.LINE_RE_FULL)
LINE_ANCHORED = re.compile(spec.LINE_RE_ANCHORED.replace("\\z", "\\Z"))     # Python names it \Z
REQ_FULL = re.compile(spec.REQ_RE_FULL)


def text(line):
    return line.decode("utf-8", errors="replace")


@pytest.mark.parametrize("name,line,expected", VECTORS, ids=[v[0] for v in VECTORS])
def test_line_regex(name, line, expected):
    full = LINE_FULL.fullmatch(text(line))
    anchored = LINE_ANCHORED.search(text(line))        # find semantics, as Hive RLIKE and Mongo use
    assert (full is None) == (expected is None)
    assert (anchored is None) == (expected is None)
    if full:
        assert full.group(1) == expected[0]
        assert int(full.group(12)) == expected[7]
        assert full.groups() == anchored.groups()


@pytest.mark.parametrize("name,line,expected", [v for v in VECTORS if v[2] is not None],
                         ids=[v[0] for v in VECTORS if v[2] is not None])
def test_request_regex(name, line, expected):
    request = LINE_FULL.fullmatch(text(line)).group(11)
    m = REQ_FULL.fullmatch(request)
    got = (m.group(1), m.group(2), m.group(3)) if m else (None, request, None)
    assert got == (expected[4], expected[5], expected[6])


def test_group_counts():
    assert LINE_FULL.groups == 13
    assert REQ_FULL.groups == 3


def test_regex_uses_only_syntax_shared_by_java_and_pcre2():
    for body in (spec.LINE_RE_BODY, spec.REQ_RE_BODY):
        assert not re.search(r"\\[dDsSwWbBhHvVRXpP]", body)
        assert "(?<" not in body and "(?P" not in body and "(?i" not in body
    assert spec.LINE_RE_ANCHORED.startswith("(?s)\\A") and spec.LINE_RE_ANCHORED.endswith("\\z")


def test_fingerprint_is_stable_and_depends_on_rules(monkeypatch):
    first = spec.fingerprint()
    assert first == spec.fingerprint() and len(first) == 16
    monkeypatch.setattr(spec, "PARSER_VERSION", "other")
    assert spec.fingerprint() != first


@pytest.mark.parametrize("text_in", ["a'b", "a\\b", "a\\'b", "'", "\\\\", "plain"])
def test_sql_escape_round_trip(text_in):
    escaped = spec.sql_escape(text_in)
    out, i = [], 0
    while i < len(escaped):                  # undo what a quoted literal of Pig or Hive undoes
        if escaped[i] == "\\":
            i += 1
        out.append(escaped[i])
        i += 1
    assert "".join(out) == text_in
    assert "'" not in escaped.replace("\\'", "")


def test_constants():
    assert spec.TOP_N == 20 and (spec.ERROR_MIN, spec.ERROR_MAX) == (400, 599)
    assert spec.MONTHS[0] == "Jan" and len(spec.MONTHS) == 12
    assert set(spec.QUERIES) == {"q1", "q2", "q3"}

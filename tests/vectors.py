"""Hand-labelled test vectors: a raw log line and the nine fields it must give (None = malformed).

The expected tuples were written by hand from the specification, not produced by any parser.
Field order: host, timestamp, log_date, log_hour, http_method, resource_path, protocol_version,
status_code, bytes_transferred.
"""

WHEN = "01/Jul/1995:00:00:01 -0400"


def ok(host, req, status, nbytes, method, path, proto, when=WHEN, ts="1995-07-01 00:00:01",
       date="1995-07-01", hour=0, tail=None):
    """Builds (line, expected) for a well-formed line; tail overrides the text after the request."""
    tail = f"{status} {nbytes}" if tail is None else tail
    line = f'{host} - - [{when}] "{req}" {tail}'.encode()
    return line, (host, ts, date, hour, method, path, proto, int(status), 0 if nbytes in ("-", None) else int(nbytes))


def bad(line):
    return line if isinstance(line, bytes) else line.encode(), None


def raw(name, pair):
    return (name,) + pair


def L(host, when, req, tail):
    return f'{host} - - [{when}] "{req}" {tail}'.encode()


VECTORS = [
    # ---- ordinary requests -----------------------------------------------------------------
    raw("get", ok("v01", "GET /a.html HTTP/1.0", "200", "1234", "GET", "/a.html", "HTTP/1.0")),
    raw("post", ok("v02", "POST /cgi-bin/x HTTP/1.0", "302", "0", "POST", "/cgi-bin/x", "HTTP/1.0")),
    raw("head_dash", ok("v03", "HEAD /b HTTP/1.0", "304", "-", "HEAD", "/b", "HTTP/1.0")),
    raw("missing_bytes", ok("v04", "GET /c HTTP/1.0", "200", None, "GET", "/c", "HTTP/1.0", tail="200")),
    raw("zero_bytes", ok("v05", "GET /d HTTP/1.0", "200", "0", "GET", "/d", "HTTP/1.0")),
    raw("http11", ok("v06", "GET /e HTTP/1.1", "200", "10", "GET", "/e", "HTTP/1.1")),
    raw("no_protocol", ok("v07", "GET /f", "200", "11", "GET", "/f", None)),
    raw("ip_host", ok("1.2.3.4", "GET /g HTTP/1.0", "200", "12", "GET", "/g", "HTTP/1.0")),
    raw("host_chars", ok("a_b-c.d~e", "GET /h HTTP/1.0", "200", "13", "GET", "/h", "HTTP/1.0")),
    raw("other_method", ok("v08", "FOO /i HTTP/1.0", "200", "14", "FOO", "/i", "HTTP/1.0")),
    # ---- unusual requests ------------------------------------------------------------------
    raw("empty_request", ok("v09", "", "200", "15", None, "", None)),
    raw("method_only", ok("v10", "GET", "200", "16", None, "GET", None)),
    raw("lowercase_method", ok("v11", "get /j HTTP/1.0", "200", "17", None, "get /j HTTP/1.0", None)),
    raw("spaces_in_path", ok("v12", "GET /a b c HTTP/1.0", "200", "18", "GET", "/a b c", "HTTP/1.0")),
    raw("quote_in_path", ok("v13", 'GET /a"b HTTP/1.0', "200", "19", "GET", '/a"b', "HTTP/1.0")),
    raw("query_string", ok("v14", "GET /q?a=1&b=2 HTTP/1.0", "200", "20", "GET", "/q?a=1&b=2", "HTTP/1.0")),
    raw("text_after_protocol", ok("v15", "GET /k HTTP/1.0 x", "200", "21", "GET", "/k HTTP/1.0 x", None)),
    raw("double_space", ok("v16", "GET  HTTP/1.0", "200", "22", None, "GET  HTTP/1.0", None)),
    raw("protocol_as_path", ok("v17", "GET HTTP/1.0", "200", "23", "GET", "HTTP/1.0", None)),
    raw("only_spaces", ok("v18", " ", "200", "24", None, " ", None)),
    raw("lowercase_protocol", ok("v19", "GET /l http/1.0", "200", "25", "GET", "/l http/1.0", None)),
    raw("protocol_cut", ok("v20", "GET /m HTTP/1.", "200", "26", "GET", "/m HTTP/1.", None)),
    raw("tab_in_path", ok("v21", "GET /a\tb HTTP/1.0", "200", "27", "GET", "/a\tb", "HTTP/1.0")),
    raw("backslash_in_path", ok("v22", "GET /a\\b\\n HTTP/1.0", "200", "28", "GET", "/a\\b\\n", "HTTP/1.0")),
    raw("fake_tail_in_request", ok("v23", 'GET /n" 200 5 HTTP/1.0', "404", "29", "GET", '/n" 200 5', "HTTP/1.0")),
    raw("cr_in_request", ok("v24", "GET /o\rp HTTP/1.0", "200", "30", "GET", "/o\rp", "HTTP/1.0")),
    raw("control_01", ok("v25", "GET /q\x01r HTTP/1.0", "200", "31", "GET", "/q\x01r", "HTTP/1.0")),
    raw("utf8_path", ("v26 - - [01/Jul/1995:00:00:01 -0400] \"GET /café HTTP/1.0\" 200 32".encode(),
                      ("v26", "1995-07-01 00:00:01", "1995-07-01", 0, "GET", "/café", "HTTP/1.0", 200, 32))),
    raw("invalid_utf8_path", (b'v27 - - [01/Jul/1995:00:00:01 -0400] "GET /caf\xe9 HTTP/1.0" 200 33',
                              ("v27", "1995-07-01 00:00:01", "1995-07-01", 0, "GET", "/caf�", "HTTP/1.0", 200, 33))),
    raw("ident_and_user", (b'v28 ident bob [01/Jul/1995:00:00:01 -0400] "GET /r HTTP/1.0" 200 34',
                           ("v28", "1995-07-01 00:00:01", "1995-07-01", 0, "GET", "/r", "HTTP/1.0", 200, 34))),
    # ---- status boundaries -----------------------------------------------------------------
    raw("status_399", ok("v29", "GET /s HTTP/1.0", "399", "1", "GET", "/s", "HTTP/1.0")),
    raw("status_400", ok("v30", "GET /s HTTP/1.0", "400", "1", "GET", "/s", "HTTP/1.0")),
    raw("status_599", ok("v31", "GET /s HTTP/1.0", "599", "1", "GET", "/s", "HTTP/1.0")),
    raw("status_600", ok("v32", "GET /s HTTP/1.0", "600", "1", "GET", "/s", "HTTP/1.0")),
    # ---- bytes -----------------------------------------------------------------------------
    raw("bytes_18_digits", ok("v33", "GET /t HTTP/1.0", "200", "999999999999999999", "GET", "/t", "HTTP/1.0")),
    raw("bytes_over_32_bit", ok("v34", "GET /t HTTP/1.0", "200", "3000000000", "GET", "/t", "HTTP/1.0")),
    # ---- dates and times -------------------------------------------------------------------
    raw("leap_1996", ok("v35", "GET /u HTTP/1.0", "200", "1", "GET", "/u", "HTTP/1.0",
                        when="29/Feb/1996:23:59:59 +0000", ts="1996-02-29 23:59:59", date="1996-02-29", hour=23)),
    raw("leap_2000", ok("v36", "GET /u HTTP/1.0", "200", "1", "GET", "/u", "HTTP/1.0",
                        when="29/Feb/2000:12:30:00 -0500", ts="2000-02-29 12:30:00", date="2000-02-29", hour=12)),
    raw("dec_31", ok("v37", "GET /u HTTP/1.0", "200", "1", "GET", "/u", "HTTP/1.0",
                     when="31/Dec/1995:00:00:00 +1400", ts="1995-12-31 00:00:00", date="1995-12-31", hour=0)),
    raw("offset_not_applied", ok("v38", "GET /u HTTP/1.0", "200", "1", "GET", "/u", "HTTP/1.0",
                                 when="01/Aug/1995:00:00:01 +0900", ts="1995-08-01 00:00:01", date="1995-08-01", hour=0)),
    raw("not_leap_1995", bad(L("e01", "29/Feb/1995:00:00:01 -0400", "GET /", "200 1"))),
    raw("not_leap_1900", bad(L("e02", "29/Feb/1900:00:00:01 -0400", "GET /", "200 1"))),
    raw("april_31", bad(L("e03", "31/Apr/1995:00:00:01 -0400", "GET /", "200 1"))),
    raw("day_00", bad(L("e04", "00/Jul/1995:00:00:01 -0400", "GET /", "200 1"))),
    raw("day_32", bad(L("e05", "32/Jul/1995:00:00:01 -0400", "GET /", "200 1"))),
    raw("hour_24", bad(L("e06", "01/Jul/1995:24:00:01 -0400", "GET /", "200 1"))),
    raw("minute_60", bad(L("e07", "01/Jul/1995:00:60:01 -0400", "GET /", "200 1"))),
    raw("second_60", bad(L("e08", "01/Jul/1995:00:00:60 -0400", "GET /", "200 1"))),
    raw("offset_1500", bad(L("e09", "01/Jul/1995:00:00:01 +1500", "GET /", "200 1"))),
    raw("offset_minutes_60", bad(L("e10", "01/Jul/1995:00:00:01 +0460", "GET /", "200 1"))),
    raw("offset_no_sign", bad(L("e11", "01/Jul/1995:00:00:01 0400", "GET /", "200 1"))),
    raw("month_unknown", bad(L("e12", "01/Foo/1995:00:00:01 -0400", "GET /", "200 1"))),
    raw("month_lowercase", bad(L("e13", "01/jul/1995:00:00:01 -0400", "GET /", "200 1"))),
    # ---- malformed structure ---------------------------------------------------------------
    raw("status_two_digits", bad(L("e14", WHEN, "GET /", "20 1"))),
    raw("status_four_digits", bad(L("e15", WHEN, "GET /", "2000 1"))),
    raw("status_letters", bad(L("e16", WHEN, "GET /", "abc 1"))),
    raw("bytes_19_digits", bad(L("e17", WHEN, "GET /", "200 1000000000000000000"))),
    raw("bytes_negative", bad(L("e18", WHEN, "GET /", "200 -5"))),
    raw("bytes_letters", bad(L("e19", WHEN, "GET /", "200 12x"))),
    raw("trailing_space", bad(L("e20", WHEN, "GET /", "200 1 "))),
    raw("trailing_cr", bad(L("e21", WHEN, "GET /", "200 1") + b"\r")),
    raw("extra_field", bad(L("e22", WHEN, "GET /", "200 1 extra"))),
    raw("no_status", bad(b'e23 - - [01/Jul/1995:00:00:01 -0400] "GET /"')),
    raw("no_quotes", bad(b"e24 - - [01/Jul/1995:00:00:01 -0400] GET / 200 1")),
    raw("unterminated_request", bad(b'e25 - - [01/Jul/1995:00:00:01 -0400] "GET / 200 1')),
    raw("no_bracket", bad(b'e26 - - 01/Jul/1995:00:00:01 -0400 "GET /" 200 1')),
    raw("double_space_before_date", bad(b'e27 -  - [01/Jul/1995:00:00:01 -0400] "GET /" 200 1')),
    raw("non_ascii_host", bad("hé - - [01/Jul/1995:00:00:01 -0400] \"GET /\" 200 1".encode())),
    raw("host_only", bad(b"e28")),
    raw("empty_line", bad(b"")),
    raw("cut_line", bad(b"alyssa.p")),
]

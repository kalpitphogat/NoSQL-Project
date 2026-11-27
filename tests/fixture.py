"""The synthetic input used by the engine tests: two files, built from the hand-labelled vectors.

Covered on purpose: an unterminated last line in each file (one malformed, one well-formed), a
batch that crosses the file boundary, CR and CRLF, a 0x01 byte, a tab and quotes in a path,
18 non-ASCII requests, an invalid UTF-8 byte, missing bytes and '-', duplicate hosts in different
batches, a Q2 tie that separates UTF-8 byte order from UTF-16 order, nine requests that add up to
more than 2**63 / 2, an hour without errors and the 399/400/599/600 status boundaries.
"""
from vectors import VECTORS, L

BATCH_SIZE = 30

NON_ASCII_PATHS = ["/ä", "/ö", "/ü", "/ß", "/é", "/è", "/ñ",
                   "/ç", "/日本語", "/中文", "/한국어",
                   "/Привет", "/עברית",
                   "/ελληνικά", "/～", "/\U00010000",
                   "/\U0001f642", "/á"]
TIE_PATHS = ["/tie/a", "/tie/z", "/tie/～", "/tie/\U00010000"]
WHEN2 = "02/Jul/1995:07:15:00 -0400"          # an hour without any error request
WHEN3 = "03/Jul/1995:05:00:00 -0400"          # an hour with error requests from repeated hosts


def extra_lines():
    out = []
    for i, p in enumerate(NON_ASCII_PATHS, 1):
        out.append(L(f"n{i:02d}", "01/Jul/1995:00:00:01 -0400", f"GET {p} HTTP/1.0", "200 100"))
    for rep in range(3):
        for i, p in enumerate(TIE_PATHS):
            host = "dup" if (rep + i) % 2 else f"t{rep}{i}"
            out.append(f'{host} - - [{WHEN2}] "GET {p} HTTP/1.0" 200 7'.encode())
    for _ in range(9):
        out.append(f'big - - [{WHEN2}] "GET /big HTTP/1.0" 200 999999999999999999'.encode())
    for host, status in [("d1", "404"), ("d1", "500"), ("d2", "503"), ("d3", "200"), ("d1", "200")]:
        out.append(f'{host} - - [{WHEN3}] "GET /err HTTP/1.0" {status} 10'.encode())
    out.append(L("crlf1", WHEN3, "GET /crlf HTTP/1.0", "200 1") + b"\r")        # CR stays in the data
    out.append(L("crlf2", WHEN3, "GET /crlf HTTP/1.0", "200 1") + b"\r")
    out.append(b"")                                                            # an empty line
    return out


def build():
    """Returns {file name: bytes}.  File A ends with a cut-off line, file B with an unterminated line."""
    vec = [v[1] for v in VECTORS]
    cut = [x for x in vec if x == b"alyssa.p"]
    body = [x for x in vec if x != b"alyssa.p"]
    half = len(body) // 2
    a = body[:half] + cut
    b = body[half:] + extra_lines() + [b'last - - [04/Jul/1995:23:59:59 -0400] "GET /end HTTP/1.0" 200 5']
    return {"fix_a.log": b"\n".join(a), "fix_b.log": b"\n".join(b)}

"""Independent plain-Python implementation of the specification -- FOR TESTING ONLY.

It is not a pipeline and is never used by the tool.  It computes the three queries directly from
the raw files so that the output of every pipeline can be checked against it:

    python tests/reference.py                 summary + data-quality facts
    python tests/reference.py --check RUN_ID  compare a stored run with the reference, row by row
"""
import re
import sys
from collections import defaultdict
from decimal import Decimal
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from logetl import config, spec  # noqa: E402

LINE = re.compile(spec.LINE_RE_FULL)
REQ = re.compile(spec.REQ_RE_FULL)


def compute(inputs):
    total = malformed = 0
    facts = defaultdict(int)
    q1 = defaultdict(lambda: [0, 0])
    q2 = defaultdict(lambda: [0, 0, set()])
    q3 = defaultdict(lambda: [0, 0, set()])
    bad_samples = []
    for name in inputs:
        with open(name, "rb") as f:
            for raw in f:
                total += 1
                body = raw[:-1] if raw.endswith(b"\n") else raw
                if b"\r" in body:
                    facts["lines containing CR"] += 1
                if b"\x01" in body:
                    facts["lines containing 0x01"] += 1
                if any(c > 127 for c in body):
                    facts["lines containing non-ASCII bytes"] += 1
                line = body.decode("latin-1")
                m = LINE.fullmatch(line)
                if not m:
                    malformed += 1
                    if len(bad_samples) < 12:
                        bad_samples.append(line[:160])
                    continue
                host, dd, mon, yyyy, hh = m.group(1), m.group(4), m.group(5), m.group(6), m.group(7)
                request, status = m.group(11), int(m.group(12))
                nbytes = 0 if m.group(13) == "-" else int(m.group(13))
                date = f"{yyyy}-{spec.MONTHS.index(mon) + 1:02d}-{dd}"
                r = REQ.fullmatch(request)
                path = r.group(2) if r else request
                if not r:
                    facts["requests not matching METHOD PATH [PROTOCOL]"] += 1
                elif r.group(3) is None:
                    facts["requests without protocol"] += 1
                a = q1[(date, status)]
                a[0] += 1
                a[1] += nbytes
                b = q2[path]
                b[0] += 1
                b[1] += nbytes
                b[2].add(host)
                c = q3[(date, int(hh))]
                c[0] += 1
                if spec.ERROR_MIN <= status <= spec.ERROR_MAX:
                    c[1] += 1
                    c[2].add(host)
    r1 = {(d, s): (v[0], v[1]) for (d, s), v in q1.items()}
    top = sorted(q2.items(), key=lambda kv: (-kv[1][0], kv[0].encode("latin-1")))[:spec.TOP_N]
    r2 = {p: (v[0], v[1], len(v[2])) for p, v in top}
    r3 = {}
    for (d, h), (tot, err, hosts) in q3.items():
        micro = (2000000 * err + tot) // (2 * tot)
        r3[(d, h)] = (err, tot, Decimal(micro) / Decimal(1000000), len(hosts))
    return total, malformed, r1, r2, r3, facts, bad_samples


def check(run_id, ref):
    from logetl import db
    total, malformed, r1, r2, r3, _, _ = ref
    ok = True
    with db.connect() as con, con.cursor() as cur:
        cur.execute("SELECT pipeline_name, total_records, malformed_records FROM runs WHERE run_id=%s", (run_id,))
        pipe, t, m = cur.fetchone()
        print(f"run {run_id} ({pipe}): records {t} vs {total}, malformed {m} vs {malformed}")
        ok &= (t, m) == (total, malformed)
        cur.execute("SELECT log_date::text, status_code, request_count, total_bytes FROM q1_daily_traffic "
                    "WHERE run_id=%s", (run_id,))
        got = {(a, b): (c, d) for a, b, c, d in cur.fetchall()}
        print(f"  q1: {len(got)} rows, reference {len(r1)} rows, equal={got == r1}")
        ok &= got == r1
        cur.execute("SELECT resource_path, request_count, total_bytes, distinct_host_count FROM q2_top_resources "
                    "WHERE run_id=%s", (run_id,))
        got = {a: (b, c, d) for a, b, c, d in cur.fetchall()}
        print(f"  q2: {len(got)} rows, reference {len(r2)} rows, equal={got == r2}")
        ok &= got == r2
        cur.execute("SELECT log_date::text, log_hour, error_request_count, total_request_count, error_rate, "
                    "distinct_error_hosts FROM q3_hourly_errors WHERE run_id=%s", (run_id,))
        got = {(a, b): (c, d, e, f) for a, b, c, d, e, f in cur.fetchall()}
        print(f"  q3: {len(got)} rows, reference {len(r3)} rows, equal={got == r3}")
        ok &= got == r3
    print("RESULT: " + ("MATCHES THE REFERENCE" if ok else "DIFFERS FROM THE REFERENCE"))
    return ok


if __name__ == "__main__":
    import argparse
    ap = argparse.ArgumentParser()
    ap.add_argument("--input", nargs="+", default=config.DEFAULT_INPUTS)
    ap.add_argument("--check", nargs="+", type=int, metavar="RUN_ID")
    a = ap.parse_args()
    ref = compute(a.input)
    total, malformed, r1, r2, r3, facts, bad = ref
    if a.check:
        sys.exit(0 if all([check(i, ref) for i in a.check]) else 1)
    print(f"records {total}  malformed {malformed}  q1 rows {len(r1)}  q2 rows {len(r2)}  q3 rows {len(r3)}")
    for k, v in sorted(facts.items()):
        print(f"  {k}: {v}")
    print("first malformed lines:")
    for b in bad:
        print("   ", repr(b))
    print("top 5 resources:")
    for p, v in list(r2.items())[:5]:
        print("   ", p, v)

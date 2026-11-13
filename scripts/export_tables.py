"""Prints LaTeX table bodies for the report from PostgreSQL (latest successful full-dataset run of
every pipeline and batch size).   usage: python scripts/export_tables.py > tables.tex"""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from logetl import db  # noqa: E402

PIPES = ["mongodb", "mapreduce", "pig", "hive"]
NAMES = {"mongodb": "MongoDB", "mapreduce": "MapReduce", "pig": "Pig", "hive": "Hive"}


def macro(name, body):
    print(f"\\newcommand{{\\{name}}}{{%\n{body}}}\n")


with db.connect() as con, con.cursor() as cur:
    cur.execute("""SELECT pipeline_name, batch_size, max(run_id) FROM runs
                   WHERE status='success' AND total_records > 3000000 GROUP BY 1, 2""")
    latest = {(p, b): r for p, b, r in cur.fetchall()}
    sizes = sorted({b for _, b in latest}, reverse=True)

    # runtime per pipeline and batch size
    rows = ""
    for b in sizes:
        cur.execute("SELECT num_batches, avg_batch_size FROM runs WHERE run_id=%s",
                    (next(r for (p, bb), r in latest.items() if bb == b),))
        nb, avg = cur.fetchone()
        cells = []
        for p in PIPES:
            rid = latest.get((p, b))
            if rid is None:
                cells.append("--")
                continue
            cur.execute("SELECT runtime_seconds FROM runs WHERE run_id=%s", (rid,))
            cells.append(f"{cur.fetchone()[0]:.1f}")
        rows += f"{b:,} & {nb} & {avg:,.0f} & " + " & ".join(cells) + " \\\\\n"
    macro("RuntimeRows", rows)

    # phase breakdown per pipeline and batch size
    rows = ""
    for b in sizes:
        for p in PIPES:
            rid = latest.get((p, b))
            if rid is None:
                continue
            cur.execute("""SELECT r.run_id, r.runtime_seconds,
                                  (SELECT sum(seconds) FROM batches WHERE run_id=r.run_id),
                                  (SELECT avg(seconds) FROM batches WHERE run_id=r.run_id),
                                  (SELECT runtime_seconds FROM query_runs WHERE run_id=r.run_id AND query_name='q1'),
                                  (SELECT runtime_seconds FROM query_runs WHERE run_id=r.run_id AND query_name='q2'),
                                  (SELECT runtime_seconds FROM query_runs WHERE run_id=r.run_id AND query_name='q3')
                           FROM runs r WHERE run_id=%s""", (rid,))
            rid, rt, parse, per, q1, q2, q3 = cur.fetchone()
            rows += (f"{b:,} & {NAMES[p]} & {rid} & {parse:.1f} & {per:.1f} & {q1:.1f} & {q2:.1f} & "
                     f"{q3:.1f} & {rt:.1f} \\\\\n")
        rows += "\\midrule\n"
    macro("PhaseRows", rows.removesuffix("\\midrule\n"))

    any_run = latest[(PIPES[0], sizes[0])]
    cur.execute("""SELECT resource_path, request_count, total_bytes, distinct_host_count
                   FROM q2_top_resources WHERE run_id=%s
                   ORDER BY request_count DESC, resource_path COLLATE "C" LIMIT 10""", (any_run,))
    macro("TopRows", "".join(f"\\texttt{{{p.replace('_', chr(92) + '_')}}} & {c:,} & {b:,} & {h:,} \\\\\n"
                             for p, c, b, h in cur.fetchall()))

    cur.execute("""SELECT status_code, sum(request_count), sum(total_bytes) FROM q1_daily_traffic
                   WHERE run_id=%s GROUP BY 1 ORDER BY 1""", (any_run,))
    macro("StatusRows", "".join(f"{s} & {c:,} & {b:,} \\\\\n" for s, c, b in cur.fetchall()))

    cur.execute("""SELECT count(*), sum(error_request_count), sum(total_request_count),
                          max(error_rate), count(*) FILTER (WHERE error_request_count = 0)
                   FROM q3_hourly_errors WHERE run_id=%s""", (any_run,))
    n, e, t, mx, zero = cur.fetchone()
    print(f"% q3: rows={n} errors={e} total={t} max_rate={mx} hours_without_errors={zero}")
    cur.execute("SELECT count(*) FROM q1_daily_traffic WHERE run_id=%s", (any_run,))
    print(f"% q1 rows={cur.fetchone()[0]}")
    cur.execute("SELECT run_id, pipeline_name, batch_size, runtime_seconds FROM runs "
                "WHERE status='success' ORDER BY run_id")
    for r in cur.fetchall():
        print("% run", r)

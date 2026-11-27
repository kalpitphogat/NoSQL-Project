"""Prints the LaTeX macros of the report from PostgreSQL, for two experiment ids.
Only runs of the named experiments are used; nothing else is picked up.

usage: python scripts/export_tables.py [--cold cold_final] [--warm warm_final] > report/tables.tex
"""
import argparse
import statistics as st
import sys
from collections import defaultdict
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from logetl import db  # noqa: E402

PIPES = ["mongodb", "mapreduce", "pig", "hive"]
NAMES = {"mongodb": "MongoDB", "mapreduce": "MapReduce", "pig": "Pig", "hive": "Hive"}
WARM_BATCH = 500000


def macro(name, body):
    print(f"\\newcommand{{\\{name}}}{{%\n{body}}}\n")


def load_runs(cur, experiment, mode):
    """{(pipeline, batch_size): [run dict ordered by repeat]} of the successful runs."""
    cur.execute("""SELECT run_id, pipeline_name, batch_size, repeat_no, runtime_seconds, setup_seconds,
                          read_seconds, transfer_seconds, parse_seconds, load_seconds, num_batches,
                          avg_batch_size, total_records, parser_invocations, snapshot_id
                   FROM runs WHERE experiment_id=%s AND mode=%s AND status='success'
                   ORDER BY repeat_no, run_id""", (experiment, mode))
    keys = ["run", "pipe", "batch", "rep", "runtime", "setup", "read", "transfer", "parse", "load",
            "nbatches", "avg", "records", "parser_calls", "snapshot"]
    out = defaultdict(list)
    for row in cur.fetchall():
        r = dict(zip(keys, row))
        cur.execute("SELECT query_name, runtime_seconds FROM query_runs WHERE run_id=%s", (r["run"],))
        q = dict(cur.fetchall())
        r["q1"], r["q2"], r["q3"] = (float(q.get(k, 0)) for k in ("q1", "q2", "q3"))
        for k in ("runtime", "setup", "read", "transfer", "parse", "load"):
            r[k] = float(r[k] or 0)
        r["other"] = r["runtime"] - sum(r[k] for k in ("read", "transfer", "parse", "load", "q1", "q2", "q3"))
        out[(r["pipe"], r["batch"])].append(r)
    return out


def mean(runs, key):
    return st.mean(r[key] for r in runs)


def sd(values):
    return st.stdev(values) if len(values) > 1 else 0.0


def fit(points):
    """Least squares T = alpha * batches + beta and R^2."""
    xs, ys = [p[0] for p in points], [p[1] for p in points]
    mx, my = st.mean(xs), st.mean(ys)
    sxx = sum((x - mx) ** 2 for x in xs)
    alpha = sum((x - mx) * (y - my) for x, y in points) / sxx
    beta = my - alpha * mx
    ss_res = sum((y - (alpha * x + beta)) ** 2 for x, y in points)
    ss_tot = sum((y - my) ** 2 for y in ys)
    return alpha, beta, 1 - ss_res / ss_tot if ss_tot else 1.0


ap = argparse.ArgumentParser()
ap.add_argument("--cold", default="cold_final")
ap.add_argument("--warm", default="warm_final")
args = ap.parse_args()

with db.connect() as con, con.cursor() as cur:
    cold = load_runs(cur, args.cold, "cold")
    sizes = sorted({b for _, b in cold}, reverse=True)
    reps = sorted({r["rep"] for v in cold.values() for r in v})
    macro("ColdExperiment", args.cold.replace("_", "\\_"))
    macro("ColdRuns", f"{sum(len(v) for v in cold.values())}")
    macro("ColdRepeats", f"{len(reps)}")
    macro("ColdRunRange", "{}--{}".format(min(r["run"] for v in cold.values() for r in v),
                                          max(r["run"] for v in cold.values() for r in v)))

    mean_rows, range_rows = "", ""
    for b in sizes:
        any_run = cold[(PIPES[0], b)][0]
        head = f"{b:,} & {any_run['nbatches']} & {float(any_run['avg']):,.2f}"
        m, r = head, head
        for p in PIPES:
            runs = cold.get((p, b), [])
            if not runs:
                m += " & --"
                r += " & --"
                continue
            t = [x["runtime"] for x in runs]
            m += f" & ${st.mean(t):.1f}\\pm{sd(t):.1f}$"
            r += f" & {st.median(t):.1f} ({min(t):.1f}--{max(t):.1f})"
        mean_rows += m + " \\\\\n"
        range_rows += r + " \\\\\n"
    macro("MeanRows", mean_rows)
    macro("RangeRows", range_rows)

    # stage breakdown at the warm-comparison batch size (500,000), mean of the repeats
    base = mean(cold[("mapreduce", WARM_BATCH)], "runtime")
    rows = ""
    for p in PIPES:
        runs = cold[(p, WARM_BATCH)]
        total = mean(runs, "runtime")
        cells = [mean(runs, k) for k in ("setup", "read", "transfer", "parse", "q1", "q2", "q3", "load", "other")]
        rate = runs[0]["records"] / total
        rows += (f"{NAMES[p]} & " + " & ".join(f"{c:.2f}" if i in (0, 7) else f"{c:.1f}" for i, c in enumerate(cells)) + f" & {total:.1f} & "
                 f"{rate:,.0f} & {base / total:.2f} \\\\\n")
    macro("StageRows", rows)

    # runtime of the largest and the smallest batch size, to quote the growth per engine
    rows = ""
    for p in PIPES:
        pts = [(cold[(p, b)][0]["nbatches"], mean(cold[(p, b)], "runtime")) for b in sizes]
        a, c, r2 = fit(pts)
        rows += f"{NAMES[p]} & {a:.2f} & {c:.1f} & {r2:.3f} \\\\\n"
    macro("FitRows", rows)

    # per-batch cost: transfer+parse divided by the number of batches (mean over repeats)
    rows = ""
    for b in sizes:
        cells = []
        for p in PIPES:
            runs = cold[(p, b)]
            cells.append(f"{mean(runs, 'transfer') + mean(runs, 'parse'):.1f}")
        rows += f"{b:,} & {cold[(PIPES[0], b)][0]['nbatches']} & " + " & ".join(cells) + " \\\\\n"
    macro("ParseRows", rows)

    # warm mode against cold mode at 500,000
    warm = load_runs(cur, args.warm, "warm")
    rows = ""
    for p in PIPES:
        w = warm.get((p, WARM_BATCH), [])
        c = cold[(p, WARM_BATCH)]
        cur.execute("""SELECT runtime_seconds FROM runs WHERE experiment_id=%s AND mode='cold' AND
                       pipeline_name=%s AND snapshot_id IS NOT NULL AND status='success'
                       ORDER BY run_id DESC LIMIT 1""", (args.warm, p))
        sb = cur.fetchone()
        if not w:
            rows += f"{NAMES[p]} & -- & -- & -- & -- & -- & -- \\\\\n"
            continue
        wt = [x["runtime"] for x in w]
        rows += (f"{NAMES[p]} & {mean(c, 'runtime'):.1f} & {float(sb[0]):.1f} & ${st.mean(wt):.1f}\\pm{sd(wt):.1f}$ & "
                 f"{mean(w, 'q1') + mean(w, 'q2') + mean(w, 'q3'):.1f} & {max(x['parser_calls'] for x in w)} & "
                 f"{mean(c, 'runtime') / st.mean(wt):.1f} \\\\\n")
    macro("WarmRows", rows)
    macro("WarmRuns", f"{sum(len(v) for v in warm.values())}")

    # top resources of one cold run (all engines return the same rows)
    any_run = cold[("mapreduce", WARM_BATCH)][0]["run"]
    cur.execute("""SELECT resource_path, request_count, total_bytes, distinct_host_count
                   FROM q2_top_resources WHERE run_id=%s
                   ORDER BY request_count DESC, resource_path COLLATE "C" LIMIT 5""", (any_run,))
    macro("TopRows", "".join(f"\\texttt{{{p.replace('_', chr(92) + '_')}}} & {c:,} & {b:,} & {h:,} \\\\\n"
                             for p, c, b, h in cur.fetchall()))

    cur.execute("SELECT count(*) FROM q1_daily_traffic WHERE run_id=%s", (any_run,))
    q1 = cur.fetchone()[0]
    cur.execute("SELECT count(*) FROM q3_hourly_errors WHERE run_id=%s", (any_run,))
    q3 = cur.fetchone()[0]
    cur.execute("SELECT total_records, malformed_records FROM runs WHERE run_id=%s", (any_run,))
    total, bad = cur.fetchone()
    macro("RowCounts", f"Q1 {q1} rows, Q2 20 rows, Q3 {q3:,} rows; {total:,} records, {bad} malformed")
    print(f"% cold runs {sum(len(v) for v in cold.values())}, warm runs {sum(len(v) for v in warm.values())}")

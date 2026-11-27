"""Draws the report figures from PostgreSQL (only the two named experiments).

usage: python scripts/make_plots.py [--cold cold_final] [--warm warm_final] [--out report]
writes fig_runtime.pdf, fig_stages.pdf and fig_warm.pdf
"""
import argparse
import statistics as st
import sys
from collections import defaultdict
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from logetl import db  # noqa: E402

PIPES = ["mongodb", "mapreduce", "pig", "hive"]
NAMES = {"mongodb": "MongoDB", "mapreduce": "MapReduce", "pig": "Pig", "hive": "Hive"}
COLOR = {"mongodb": "#009E73", "mapreduce": "#0072B2", "pig": "#D55E00", "hive": "#CC79A7"}
BATCH = 500000

ap = argparse.ArgumentParser()
ap.add_argument("--cold", default="cold_final")
ap.add_argument("--warm", default="warm_final")
ap.add_argument("--out", default="report")
args = ap.parse_args()
plt.rcParams.update({"font.size": 8, "axes.spines.top": False, "axes.spines.right": False})


def runtimes(cur, experiment, mode):
    cur.execute("""SELECT pipeline_name, batch_size, runtime_seconds, num_batches FROM runs
                   WHERE experiment_id=%s AND mode=%s AND status='success'""", (experiment, mode))
    out, nb = defaultdict(list), {}
    for p, b, t, n in cur.fetchall():
        out[(p, b)].append(float(t))
        nb[b] = n
    return out, nb


with db.connect() as con, con.cursor() as cur:
    cold, nbatches = runtimes(cur, args.cold, "cold")
    warm, _ = runtimes(cur, args.warm, "warm")
    sizes = sorted({b for _, b in cold})

    # 1) cold runtime against the batch size
    fig, ax = plt.subplots(figsize=(3.4, 2.5))
    for p in PIPES:
        ys = [st.mean(cold[(p, b)]) for b in sizes]
        err = [st.stdev(cold[(p, b)]) if len(cold[(p, b)]) > 1 else 0 for b in sizes]
        ax.errorbar(sizes, ys, yerr=err, marker="o", ms=3, lw=1.2, capsize=2, color=COLOR[p], label=NAMES[p])
    ax.set_xscale("log")
    ax.set_yscale("log")
    ax.set_xlabel("batch size (records)")
    ax.set_ylabel("cold runtime (s)")
    ax.set_xticks(sizes)
    ax.set_xticklabels(["100K", "500K", "1M", "3.46M"])
    ax.legend(frameon=False, fontsize=7)
    fig.tight_layout()
    fig.savefig(Path(args.out) / "fig_runtime.pdf")

    # 2) stage breakdown at 500,000 (mean of the repeats)
    cur.execute("""SELECT r.pipeline_name, avg(read_seconds), avg(transfer_seconds), avg(parse_seconds),
                          avg(q.s), avg(load_seconds), avg(runtime_seconds)
                   FROM runs r JOIN (SELECT run_id, sum(runtime_seconds) s FROM query_runs GROUP BY 1) q
                        USING (run_id)
                   WHERE experiment_id=%s AND mode='cold' AND status='success' AND batch_size=%s
                   GROUP BY 1""", (args.cold, BATCH))
    stages = {r[0]: [float(x) for x in r[1:]] for r in cur.fetchall()}
    labels = ["read + batch", "transfer", "parse", "queries Q1-Q3", "PostgreSQL load", "other"]
    shades = ["#999999", "#56B4E9", "#E69F00", "#009E73", "#CC79A7", "#DDDDDD"]
    fig, ax = plt.subplots(figsize=(3.4, 2.5))
    for i, p in enumerate(PIPES):
        s = stages[p]
        parts = s[:5] + [s[5] - sum(s[:5])]
        left = 0
        for j, v in enumerate(parts):
            ax.barh(i, v, left=left, color=shades[j], label=labels[j] if i == 0 else None, height=0.6)
            left += v
    ax.set_yticks(range(len(PIPES)))
    ax.set_yticklabels([NAMES[p] for p in PIPES])
    ax.invert_yaxis()
    ax.set_xlabel("seconds (batch size 500,000, mean of 3)")
    ax.legend(frameon=False, fontsize=6.5, loc="lower center", bbox_to_anchor=(0.5, 1.0), ncol=3,
              columnspacing=1.0, handlelength=1.2)
    fig.tight_layout()
    fig.savefig(Path(args.out) / "fig_stages.pdf")

    # 3) cold against warm at 500,000
    fig, ax = plt.subplots(figsize=(3.4, 2.5))
    xs = range(len(PIPES))
    ax.bar([x - 0.2 for x in xs], [st.mean(cold[(p, BATCH)]) for p in PIPES], 0.4, color="#0072B2", label="cold (full ETL)")
    ax.bar([x + 0.2 for x in xs], [st.mean(warm[(p, BATCH)]) if warm.get((p, BATCH)) else 0 for p in PIPES],
           0.4, color="#E69F00", label="warm (queries only)")
    ax.set_xticks(list(xs))
    ax.set_xticklabels([NAMES[p] for p in PIPES])
    ax.set_ylabel("runtime (s)")
    ax.legend(frameon=False, fontsize=7)
    fig.tight_layout()
    fig.savefig(Path(args.out) / "fig_warm.pdf")
print("figures written to", args.out)

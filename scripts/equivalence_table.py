"""Cross-engine equivalence evidence as a markdown table (read-only on PostgreSQL).

For every batch size and repeat of an experiment, takes the cold run of each pipeline and prints the
row count and an md5 of the global Q1/Q2/Q3 result rows, plus the record and malformed counts.  A group
matches when all pipelines have the same hashes and counts.  The row-by-row check itself is
`python -m logetl compare`; this table is the summary over all groups.

usage: python scripts/equivalence_table.py --experiment-id cold_final [--mode cold] > equivalence.md
exit code: 0 when every group matches or is incomplete, 1 when some group differs.
"""
import argparse
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from logetl import config, db  # noqa: E402


def result_hash(cur, q, run_id):
    table, cols = db.RESULT_TABLES[q]
    cur.execute(f"SELECT count(*), md5(coalesce(string_agg(t::text, E'\\n' ORDER BY t::text), '')) "
                f"FROM (SELECT {', '.join(cols)} FROM {table} WHERE run_id=%s AND scope='global') t",
                (run_id,))
    return cur.fetchone()


def groups(cur, experiment_id, mode):
    cur.execute("SELECT DISTINCT batch_size, repeat_no FROM runs WHERE experiment_id=%s AND mode=%s "
                "AND status='success' ORDER BY batch_size DESC, repeat_no NULLS FIRST",
                (experiment_id, mode))
    return cur.fetchall()


def group_runs(cur, experiment_id, mode, batch_size, repeat_no):
    cur.execute("SELECT pipeline_name, max(run_id) FROM runs WHERE experiment_id=%s AND mode=%s "
                "AND status='success' AND batch_size=%s AND repeat_no IS NOT DISTINCT FROM %s "
                "GROUP BY pipeline_name", (experiment_id, mode, batch_size, repeat_no))
    return dict(cur.fetchall())


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--experiment-id", required=True)
    ap.add_argument("--mode", choices=["cold", "warm"], default="cold")
    a = ap.parse_args()
    summary, differs = [], False
    print(f"# Result equivalence, experiment `{a.experiment_id}` ({a.mode} runs)\n")
    print("Each cell is `rows / first 8 characters of the md5` of the global result rows.\n")
    with db.connect() as con, con.cursor() as cur:
        found = groups(cur, a.experiment_id, a.mode)
        if not found:
            print("No successful runs for this experiment.")
            return 0
        for bsize, rep in found:
            runs = group_runs(cur, a.experiment_id, a.mode, bsize, rep)
            title = f"batch size {bsize}, repeat {rep if rep is not None else '-'}"
            print(f"## {title}\n")
            print("| engine | run | records | malformed | Q1 | Q2 | Q3 |")
            print("|---|---|---|---|---|---|---|")
            seen = {}
            for p in config.PIPELINES:
                if p not in runs:
                    print(f"| {p} | - | - | - | - | - | - |")
                    continue
                cur.execute("SELECT total_records, malformed_records FROM runs WHERE run_id=%s", (runs[p],))
                total, bad = cur.fetchone()
                cells = []
                for q in db.RESULT_TABLES:
                    n, h = result_hash(cur, q, runs[p])
                    cells.append(f"{n} / {h[:8]}")
                seen[p] = (total, bad, tuple(cells))
                print(f"| {p} | {runs[p]} | {total} | {bad} | " + " | ".join(cells) + " |")
            missing = [p for p in config.PIPELINES if p not in runs]
            if len(set(seen.values())) > 1:
                verdict, differs = "DIFFERENT", True
            elif missing:
                verdict = "incomplete (missing " + ", ".join(missing) + ")"
            else:
                verdict = "all engines match"
            print(f"\nResult: **{verdict}**\n")
            summary.append((title, verdict))
    print("## Summary\n\n| group | verdict |\n|---|---|")
    for title, verdict in summary:
        print(f"| {title} | {verdict} |")
    return 1 if differs else 0


if __name__ == "__main__":
    sys.exit(main())

"""Cross-pipeline comparison: runtime table and a row-by-row equivalence check of the results.

Everything is read from PostgreSQL.  The runs to compare are named explicitly (--run-ids) or by
experiment (--experiment-id [--repeat-no] [--batch-size]); without either, the latest successful cold run of every
pipeline for the given batch size is used.  The check FAILS (returns False) when a pipeline has no
run, a run is not successful, runs differ in mode, input, parser version, batch size or counts,
or any result row differs.
"""
from tabulate import tabulate

from . import config, db


def _select(cur, run_ids, experiment_id, repeat_no, batch_size, pipelines):
    """Returns ({pipeline: run_id}, [problems])."""
    problems, chosen = [], {}
    if run_ids:
        cur.execute("SELECT run_id, pipeline_name FROM runs WHERE run_id = ANY(%s)", (list(run_ids),))
        found = dict(cur.fetchall())
        for rid in run_ids:
            if rid not in found:
                problems.append(f"run {rid} does not exist")
            elif found[rid] in chosen:
                problems.append(f"two runs given for {found[rid]}")
            else:
                chosen[found[rid]] = rid
    elif experiment_id:
        sql = "SELECT pipeline_name, run_id FROM runs WHERE experiment_id=%s"
        args = [experiment_id]
        if repeat_no is not None:
            sql += " AND repeat_no=%s"
            args.append(repeat_no)
        if batch_size:
            sql += " AND batch_size=%s"
            args.append(batch_size)
        cur.execute(sql + " ORDER BY run_id", args)
        by_pipe = {}
        for p, r in cur.fetchall():
            by_pipe.setdefault(p, []).append(r)
        for p, ids in by_pipe.items():
            if len(ids) > 1:
                problems.append(f"{p} has {len(ids)} runs in experiment {experiment_id}; "
                                f"name one with --repeat-no")
            chosen[p] = ids[-1]
    else:
        if not batch_size:
            return {}, ["give --run-ids, --experiment-id or --batch-size"]
        cur.execute("SELECT pipeline_name, max(run_id) FROM runs WHERE status='success' AND "
                    "mode='cold' AND batch_size=%s GROUP BY pipeline_name", (batch_size,))
        chosen = dict(cur.fetchall())
    for p in pipelines:
        if p not in chosen:
            problems.append(f"no run selected for {p}")
    return chosen, problems


def _run_problems(rows):
    """Checks the compared runs: rows as selected in compare() (status, mode, sizes, input, parser)."""
    problems = [f"run {r[1]} ({r[0]}) has status {r[3]}" for r in rows if r[3] != "success"]
    if len({r[2] for r in rows}) > 1:
        problems.append("the runs mix cold and warm mode")
    if len({r[4] for r in rows}) > 1:
        problems.append("the runs use different batch sizes")
    if len({r[15] for r in rows}) > 1:
        problems.append("the runs read different input files (manifest differs)")
    if len({r[16] for r in rows}) > 1:
        problems.append("the runs use different parser versions")
    if len({(r[7], r[8]) for r in rows}) > 1:
        problems.append("record or malformed-record counts differ between the runs")
    return problems


def compare(run_ids=None, experiment_id=None, repeat_no=None, batch_size=None, pipelines=None):
    pipelines = list(pipelines or config.PIPELINES)
    with db.connect() as con, con.cursor() as cur:
        chosen, problems = _select(cur, run_ids, experiment_id, repeat_no, batch_size, pipelines)
        if chosen:
            ids = tuple(chosen.values())
            cur.execute("""
                SELECT r.pipeline_name, r.run_id, r.mode, r.status, r.batch_size, r.num_batches,
                       r.avg_batch_size, r.total_records, r.malformed_records, r.runtime_seconds,
                       r.parse_seconds, r.parser_invocations,
                       (SELECT runtime_seconds FROM query_runs q WHERE q.run_id=r.run_id AND query_name='q1'),
                       (SELECT runtime_seconds FROM query_runs q WHERE q.run_id=r.run_id AND query_name='q2'),
                       (SELECT runtime_seconds FROM query_runs q WHERE q.run_id=r.run_id AND query_name='q3'),
                       r.manifest_id, r.parser_version
                FROM runs r WHERE r.run_id IN %s ORDER BY r.runtime_seconds NULLS LAST""", (ids,))
            rows = cur.fetchall()
            print("\n=== Compared runs ===")
            print(tabulate([r[:15] for r in rows],
                           headers=["pipeline", "run_id", "mode", "status", "batch_size", "batches",
                                    "avg_batch_size", "records", "malformed", "runtime_s", "parse_s",
                                    "parser_calls", "q1_s", "q2_s", "q3_s"],
                           tablefmt="psql", floatfmt=".2f"))
            problems += _run_problems(rows)

        # equivalence: every pipeline must have produced exactly the same global result rows
        diffs = []
        if len(chosen) > 1:
            ref_name = sorted(chosen)[0]
            ref = chosen[ref_name]
            for q, (table, cols) in db.RESULT_TABLES.items():
                collist = ", ".join(cols)
                for name, rid in sorted(chosen.items()):
                    if rid == ref:
                        continue
                    cur.execute(f"""
                        SELECT count(*) FROM (
                          (SELECT {collist} FROM {table} WHERE run_id=%s AND scope='global' EXCEPT
                           SELECT {collist} FROM {table} WHERE run_id=%s AND scope='global')
                          UNION ALL
                          (SELECT {collist} FROM {table} WHERE run_id=%s AND scope='global' EXCEPT
                           SELECT {collist} FROM {table} WHERE run_id=%s AND scope='global')) d""",
                                (ref, rid, rid, ref))
                    diff = cur.fetchone()[0]
                    cur.execute(f"SELECT count(*) FROM {table} WHERE run_id=%s AND scope='global'",
                                (rid,))
                    n = cur.fetchone()[0]
                    cur.execute(f"SELECT count(*) FROM {table} WHERE run_id=%s AND scope='global'",
                                (ref,))
                    n_ref = cur.fetchone()[0]
                    bad = diff != 0 or n != n_ref
                    if bad:
                        problems.append(f"{q}: {name} (run {rid}) differs from {ref_name} (run {ref})")
                    diffs.append([q, f"{ref_name} (run {ref})", f"{name} (run {rid})", n, diff,
                                  "DIFFERENT" if bad else "IDENTICAL"])
            print("\n=== Result equivalence (row-by-row, all output columns, scope global) ===")
            print(tabulate(diffs, headers=["query", "reference", "compared with", "rows",
                                           "differing rows", "verdict"], tablefmt="psql"))
    if problems:
        print("\nCOMPARE FAILED:")
        for p in problems:
            print("  - " + p)
        return False
    print("\nall selected runs agree: identical results and counts")
    return True

"""Cross-pipeline comparison: runtime table and a row-by-row equivalence check of the results.

Everything is read from PostgreSQL; the latest successful run of each pipeline is used
(optionally restricted to one batch size).
"""
from tabulate import tabulate

from . import config, db


def compare(batch_size=None):
    with db.connect() as con, con.cursor() as cur:
        cond, args = "", ()
        if batch_size:
            cond, args = " AND batch_size=%s", (batch_size,)
        cur.execute("SELECT pipeline_name, max(run_id) FROM runs WHERE status='success'" + cond +
                    " GROUP BY pipeline_name", args)
        latest = dict(cur.fetchall())
        if not latest:
            print("no successful runs found")
            return False
        ids = tuple(latest.values())

        cur.execute("""
            SELECT r.pipeline_name, r.run_id, r.batch_size, r.num_batches, r.avg_batch_size,
                   r.total_records, r.malformed_records, r.runtime_seconds,
                   (SELECT sum(seconds) FROM batches b WHERE b.run_id = r.run_id),
                   (SELECT runtime_seconds FROM query_runs q WHERE q.run_id = r.run_id AND query_name='q1'),
                   (SELECT runtime_seconds FROM query_runs q WHERE q.run_id = r.run_id AND query_name='q2'),
                   (SELECT runtime_seconds FROM query_runs q WHERE q.run_id = r.run_id AND query_name='q3')
            FROM runs r WHERE r.run_id IN %s ORDER BY r.runtime_seconds""", (ids,))
        print("\n=== Latest successful run of each pipeline ===")
        print(tabulate(cur.fetchall(), headers=["pipeline", "run_id", "batch_size", "batches",
                                                "avg_batch_size", "records", "malformed", "runtime_s",
                                                "parse_s", "q1_s", "q2_s", "q3_s"], tablefmt="psql"))
        missing = [p for p in config.PIPELINES if p not in latest]
        if missing:
            print("no successful run yet for: " + ", ".join(missing))

        # equivalence: every pipeline must have produced exactly the same result rows
        ref_name = sorted(latest)[0]
        ref = latest[ref_name]
        all_equal = True
        report = []
        for q, (table, cols) in db.RESULT_TABLES.items():
            collist = ", ".join(cols)
            for name, rid in sorted(latest.items()):
                if rid == ref:
                    continue
                cur.execute(f"""
                    SELECT count(*) FROM (
                      (SELECT {collist} FROM {table} WHERE run_id=%s EXCEPT
                       SELECT {collist} FROM {table} WHERE run_id=%s)
                      UNION ALL
                      (SELECT {collist} FROM {table} WHERE run_id=%s EXCEPT
                       SELECT {collist} FROM {table} WHERE run_id=%s)) d""", (ref, rid, rid, ref))
                diff = cur.fetchone()[0]
                cur.execute(f"SELECT count(*) FROM {table} WHERE run_id=%s", (rid,))
                n = cur.fetchone()[0]
                all_equal &= diff == 0
                report.append([q, f"{ref_name} (run {ref})", f"{name} (run {rid})", n, diff,
                               "IDENTICAL" if diff == 0 else "DIFFERENT"])
        cur.execute("SELECT count(DISTINCT (total_records, malformed_records)) FROM runs WHERE run_id IN %s",
                    (ids,))
        same_counts = cur.fetchone()[0] == 1
        print("\n=== Result equivalence (row-by-row, all output columns) ===")
        print(tabulate(report, headers=["query", "reference", "compared with", "rows", "differing rows",
                                        "verdict"], tablefmt="psql"))
        print("record and malformed-record counts identical across pipelines: "
              + ("YES" if same_counts else "NO"))
        return all_equal and same_counts

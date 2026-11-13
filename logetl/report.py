"""Reporting module: reads ONLY the relational database and displays results + execution metadata.

It is separate from the ETL run; the time it takes is not part of any measured runtime.
"""
from tabulate import tabulate

from . import db, spec

ORDER = {
    "q1": "log_date, status_code",
    "q2": 'request_count DESC, resource_path COLLATE "C"',
    "q3": "log_date, log_hour",
}


def _fetch(cur, sql, args=()):
    cur.execute(sql, args)
    return cur.fetchall()


def latest_run(cur, pipeline=None):
    sql = "SELECT max(run_id) FROM runs WHERE status='success'"
    rows = _fetch(cur, sql + (" AND pipeline_name=%s" if pipeline else ""), (pipeline,) if pipeline else ())
    return rows[0][0]


def list_runs():
    with db.connect() as con, con.cursor() as cur:
        rows = _fetch(cur, "SELECT run_id, pipeline_name, status, batch_size, num_batches, total_records, "
                           "malformed_records, avg_batch_size, runtime_seconds, "
                           "to_char(started_at, 'YYYY-MM-DD HH24:MI:SS') FROM runs ORDER BY run_id")
    print(tabulate(rows, headers=["run_id", "pipeline", "status", "batch_size", "batches", "records",
                                  "malformed", "avg_batch_size", "runtime_s", "started_at"],
                   tablefmt="psql"))


def show(run_id=None, pipeline=None, limit=15, queries=None):
    with db.connect() as con, con.cursor() as cur:
        run_id = run_id or latest_run(cur, pipeline)
        if run_id is None:
            print("no successful run found")
            return
        run = _fetch(cur, "SELECT pipeline_name, status, batch_size, num_batches, total_records, "
                          "malformed_records, avg_batch_size, runtime_seconds, started_at, finished_at, "
                          "input_files FROM runs WHERE run_id=%s", (run_id,))
        if not run:
            print(f"run {run_id} does not exist")
            return
        (pipe, status, bsize, nb, total, bad, avg, runtime, started, finished, inputs) = run[0]
        print(f"\n=== EXECUTION METADATA  (run {run_id}) ===")
        print(tabulate([
            ["Selected pipeline", pipe], ["Run ID", run_id], ["Status", status],
            ["Input files", ", ".join(p.strip().rsplit("/", 1)[-1] for p in inputs.split(","))],
            ["Batch size (records per batch)", bsize],
            ["Number of non-empty batches", nb],
            ["Batch IDs", f"1 .. {nb}" if nb else "-"],
            ["Total records processed", total],
            ["Malformed records (counted, not dropped silently)", bad],
            ["Average batch size (total records / batches)", avg],
            ["Runtime (start of reading input -> results in PostgreSQL)", f"{runtime} s"],
            ["Started at", started], ["Finished at", finished],
        ], tablefmt="psql"))
        if status != "success":
            return

        print("\n--- Queries of this run ---")
        print(tabulate(_fetch(cur, """
            SELECT q.query_name, q.pipeline_name, q.runtime_seconds, q.row_count,
                   (SELECT max(batch_id) FROM batches b WHERE b.run_id = q.run_id), r.batch_size,
                   r.avg_batch_size
            FROM query_runs q JOIN runs r USING (run_id) WHERE q.run_id=%s ORDER BY q.query_name""",
                              (run_id,)),
                       headers=["query", "pipeline", "query_runtime_s", "rows", "batch_id (last)",
                                "batch_size", "avg_batch_size"], tablefmt="psql"))

        print("\n--- Batches of this run ---")
        batches = _fetch(cur, "SELECT batch_id, records_in_batch, malformed_records, seconds, "
                              "to_char(executed_at, 'YYYY-MM-DD HH24:MI:SS') FROM batches "
                              "WHERE run_id=%s ORDER BY batch_id", (run_id,))
        shown = batches if limit is None or len(batches) <= limit else batches[:limit]
        print(tabulate(shown, headers=["batch_id", "batch_size (records)", "malformed", "seconds",
                                       "executed_at"], tablefmt="psql"))
        if len(shown) < len(batches):
            print(f"... {len(batches) - len(shown)} more batches (use --full)")

        for q in (queries or spec.QUERIES):
            title, cols = spec.QUERIES[q]
            table = db.RESULT_TABLES[q][0]
            n = _fetch(cur, f"SELECT count(*) FROM {table} WHERE run_id=%s", (run_id,))[0][0]
            lim = "" if limit is None or q == "q2" else f" LIMIT {int(limit)}"
            rows = _fetch(cur, f"SELECT pipeline_name, run_id, batch_id, "
                               f"to_char(executed_at, 'YYYY-MM-DD HH24:MI:SS'), {', '.join(cols)} "
                               f"FROM {table} WHERE run_id=%s ORDER BY {ORDER[q]}{lim}", (run_id,))
            print(f"\n=== {title}  ({n} rows) ===")
            print(tabulate(rows, headers=["pipeline", "run_id", "batch_id", "executed_at"] + cols,
                           tablefmt="psql"))
            if len(rows) < n:
                print(f"... {n - len(rows)} more rows (use --full)")

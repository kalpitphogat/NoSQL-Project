"""PostgreSQL access: schema creation, run bookkeeping and the shared result loader."""
from decimal import Decimal
import psycopg2
from psycopg2.extras import execute_values

from . import config

RESULT_TABLES = {
    "q1": ("q1_daily_traffic", ["log_date", "status_code", "request_count", "total_bytes"]),
    "q2": ("q2_top_resources",
           ["resource_path", "request_count", "total_bytes", "distinct_host_count"]),
    "q3": ("q3_hourly_errors",
           ["log_date", "log_hour", "error_request_count", "total_request_count", "error_rate",
            "distinct_error_hosts"]),
}


def connect():
    return psycopg2.connect(host=config.PG_HOST, port=config.PG_PORT, dbname=config.PG_DB,
                            user=config.PG_USER)


def init_schema():
    with connect() as con, con.cursor() as cur:
        cur.execute((config.APP_DIR / "sql" / "schema.sql").read_text())


def create_run(pipeline, batch_size, inputs):
    with connect() as con, con.cursor() as cur:
        cur.execute("INSERT INTO runs (pipeline_name, batch_size, input_files) VALUES (%s,%s,%s) "
                    "RETURNING run_id", (pipeline, batch_size, ", ".join(inputs)))
        return cur.fetchone()[0]


def mark_started(run_id, started_at):
    with connect() as con, con.cursor() as cur:
        cur.execute("UPDATE runs SET started_at=%s WHERE run_id=%s", (started_at, run_id))


def mark_failed(run_id, message):
    with connect() as con, con.cursor() as cur:
        cur.execute("UPDATE runs SET status='failed', error_message=%s WHERE run_id=%s",
                    (message[:2000], run_id))


def typed(query, row):
    """Convert one engine output row (strings) to the column types of the result table."""
    if query == "q1":
        return (row[0], int(row[1]), int(row[2]), int(row[3]))
    if query == "q2":
        return (row[0], int(row[1]), int(row[2]), int(row[3]))
    return (row[0], int(row[1]), int(row[2]), int(row[3]),
            Decimal(str(row[4])).quantize(Decimal("0.000001")), int(row[5]))


def load_results(run_id, pipeline, batch_stats, query_stats, results, executed_at):
    """Write everything a run produced in ONE transaction; returns after the commit.

    batch_stats : list of (batch_id, records, malformed, seconds, executed_at)
    query_stats : dict query -> seconds
    results     : dict query -> list of rows exactly as produced by the engine
    The loader only copies rows: no sorting, filtering or aggregation happens here.
    """
    last_batch = max(b[0] for b in batch_stats)
    total = sum(b[1] for b in batch_stats)
    malformed = sum(b[2] for b in batch_stats)
    con = connect()
    try:
        with con.cursor() as cur:
            execute_values(cur, "INSERT INTO batches (run_id, batch_id, pipeline_name, "
                                "records_in_batch, malformed_records, seconds, executed_at) VALUES %s",
                           [(run_id, b[0], pipeline, b[1], b[2], b[3], b[4]) for b in batch_stats])
            for q, (table, cols) in RESULT_TABLES.items():
                rows = [(run_id, pipeline, last_batch, executed_at) + typed(q, r) for r in results[q]]
                execute_values(cur, f"INSERT INTO {table} (run_id, pipeline_name, batch_id, "
                                    f"executed_at, {', '.join(cols)}) VALUES %s", rows, page_size=1000)
                cur.execute("INSERT INTO query_runs VALUES (%s,%s,%s,%s,%s,%s)",
                            (run_id, q, pipeline, query_stats[q], len(rows), executed_at))
            cur.execute("UPDATE runs SET total_records=%s, malformed_records=%s, num_batches=%s, "
                        "avg_batch_size=%s WHERE run_id=%s",
                        (total, malformed, len(batch_stats), total / len(batch_stats), run_id))
        con.commit()
    finally:
        con.close()


def mark_finished(run_id, finished_at, runtime_seconds):
    with connect() as con, con.cursor() as cur:
        cur.execute("UPDATE runs SET status='success', finished_at=%s, runtime_seconds=%s "
                    "WHERE run_id=%s", (finished_at, runtime_seconds, run_id))

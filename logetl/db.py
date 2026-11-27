"""PostgreSQL access: schema creation, run bookkeeping, snapshots and the shared result loader."""
import hashlib
from decimal import Decimal

import psycopg2
from psycopg2.extras import Json, execute_values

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


# ---- dataset manifest ----------------------------------------------------------------------
def manifest_sha(files):
    text = "".join(f"{f['name']}:{f['size']}:{f['sha256']}\n" for f in files)
    return hashlib.sha256(text.encode()).hexdigest()


def upsert_manifest(files):
    sha = manifest_sha(files)
    total = sum(f["records"] for f in files)
    with connect() as con, con.cursor() as cur:
        cur.execute("INSERT INTO dataset_manifests (manifest_sha, files, total_records) "
                    "VALUES (%s,%s,%s) ON CONFLICT (manifest_sha) DO NOTHING",
                    (sha, Json(files), total))
        cur.execute("SELECT manifest_id FROM dataset_manifests WHERE manifest_sha=%s", (sha,))
        return cur.fetchone()[0], sha


# ---- runs ----------------------------------------------------------------------------------
def create_run(pipeline, batch_size, inputs, mode="cold", scope="global", experiment_id=None,
               repeat_no=None, manifest_id=None, parser_version=None, git_sha=None,
               environment=None, snapshot_id=None):
    with connect() as con, con.cursor() as cur:
        cur.execute(
            "INSERT INTO runs (pipeline_name, batch_size, input_files, mode, scope, experiment_id, "
            "repeat_no, manifest_id, parser_version, git_sha, environment, snapshot_id) "
            "VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s) RETURNING run_id",
            (pipeline, batch_size, ", ".join(inputs), mode, scope, experiment_id, repeat_no,
             manifest_id, parser_version, git_sha, Json(environment or {}), snapshot_id))
        return cur.fetchone()[0]


def mark_started(run_id, started_at, setup_seconds):
    with connect() as con, con.cursor() as cur:
        cur.execute("UPDATE runs SET started_at=%s, setup_seconds=%s WHERE run_id=%s",
                    (started_at, setup_seconds, run_id))


def mark_failed(run_id, message):
    with connect() as con, con.cursor() as cur:
        cur.execute("UPDATE runs SET status='failed', error_message=%s WHERE run_id=%s",
                    (message[:2000], run_id))


def set_snapshot(run_id, snapshot_id):
    with connect() as con, con.cursor() as cur:
        cur.execute("UPDATE runs SET snapshot_id=%s WHERE run_id=%s", (snapshot_id, run_id))


def typed(query, row):
    """Convert one engine output row (strings) to the column types of the result table."""
    if query == "q3":
        return (row[0], int(row[1]), int(row[2]), int(row[3]),
                Decimal(str(row[4])).quantize(Decimal("0.000001")), int(row[5]))
    return (row[0], int(row[1]), int(row[2]), int(row[3]))


def load_results(run_id, pipeline, batch_stats, pieces, query_stats, results, batch_results,
                 executed_at, timings, counters):
    """Write everything a run produced in ONE transaction; the run is 'loaded' after the commit.

    batch_stats   : list of (batch_id, records, malformed, seconds or None, executed_at)
    pieces        : list of (batch_id, piece_no, source, first_line, last_line, records, bytes, unterminated)
    query_stats   : dict query -> (seconds, started_at, finished_at)
    results       : dict query -> engine rows over all batches (scope 'global')
    batch_results : dict batch_id -> dict query -> engine rows (scope 'batch'); empty for scope global
    timings       : dict with read/transfer/parse seconds
    counters      : dict with parser_invocations and raw_bytes_read
    The loader only copies rows: no sorting, filtering or aggregation happens here.
    """
    last_batch = max(b[0] for b in batch_stats)
    total = sum(b[1] for b in batch_stats)
    malformed = sum(b[2] for b in batch_stats)
    con = connect()
    try:
        with con.cursor() as cur:
            execute_values(cur, "INSERT INTO batches (run_id, batch_id, pipeline_name, "
                                "records_in_batch, malformed_records, valid_records, seconds, "
                                "executed_at) VALUES %s",
                           [(run_id, b[0], pipeline, b[1], b[2], b[1] - b[2], b[3], b[4])
                            for b in batch_stats])
            if pieces:
                execute_values(cur, "INSERT INTO batch_pieces (run_id, batch_id, piece_no, "
                                    "source_file, first_line, last_line, records, bytes, "
                                    "unterminated) VALUES %s", [(run_id,) + p for p in pieces])
            for q, (table, cols) in RESULT_TABLES.items():
                head = "run_id, pipeline_name, batch_id, executed_at, scope, batch_first"
                rows = [(run_id, pipeline, last_batch, executed_at, "global", 1) + typed(q, r)
                        for r in results[q]]
                for b, per in batch_results.items():
                    rows += [(run_id, pipeline, b, executed_at, "batch", b) + typed(q, r)
                             for r in per[q]]
                execute_values(cur, f"INSERT INTO {table} ({head}, {', '.join(cols)}) VALUES %s",
                               rows, page_size=1000)
                secs, qs, qe = query_stats[q]
                cur.execute("INSERT INTO query_runs (run_id, query_name, pipeline_name, "
                            "runtime_seconds, row_count, executed_at, started_at, finished_at) "
                            "VALUES (%s,%s,%s,%s,%s,%s,%s,%s)",
                            (run_id, q, pipeline, secs, len(results[q]), executed_at, qs, qe))
            cur.execute(
                "UPDATE runs SET status='loaded', total_records=%s, malformed_records=%s, "
                "valid_records=%s, num_batches=%s, avg_batch_size=%s, parser_invocations=%s, "
                "raw_bytes_read=%s, read_seconds=%s, transfer_seconds=%s, parse_seconds=%s "
                "WHERE run_id=%s",
                (total, malformed, total - malformed, len(batch_stats),
                 (Decimal(total) / len(batch_stats)).quantize(Decimal("0.01")),
                 counters["parser_invocations"], counters["raw_bytes_read"],
                 timings["read"], timings["transfer"], timings["parse"], run_id))
        con.commit()
    finally:
        con.close()


def mark_finished(run_id, finished_at, runtime_seconds, load_seconds):
    with connect() as con, con.cursor() as cur:
        cur.execute("UPDATE runs SET status='success', finished_at=%s, runtime_seconds=%s, "
                    "load_seconds=%s WHERE run_id=%s AND status='loaded'",
                    (finished_at, runtime_seconds, load_seconds, run_id))


def recover():
    """Runs whose results were committed but whose final status update never happened."""
    with connect() as con, con.cursor() as cur:
        cur.execute("UPDATE runs SET status='failed', error_message='interrupted after the results "
                    "were committed; runtime was not recorded' WHERE status='loaded' "
                    "RETURNING run_id")
        return [r[0] for r in cur.fetchall()]


# ---- snapshots -----------------------------------------------------------------------------
def snapshot_key(pipeline, manifest_sha_, parser_fp, batch_size):
    text = f"{pipeline}|{manifest_sha_}|{parser_fp}|{batch_size}"
    return hashlib.sha256(text.encode()).hexdigest()[:16]


def find_snapshot(pipeline, key):
    with connect() as con, con.cursor() as cur:
        cur.execute("SELECT snapshot_id, status, total_records, malformed_records, num_batches, "
                    "batch_stats, location FROM snapshots WHERE pipeline_name=%s AND snapshot_key=%s",
                    (pipeline, key))
        r = cur.fetchone()
    if r is None:
        return None
    return dict(zip(["snapshot_id", "status", "total_records", "malformed_records", "num_batches",
                     "batch_stats", "location"], r))


def begin_snapshot(pipeline, key, manifest_id, parser_version, batch_size, location, run_id):
    with connect() as con, con.cursor() as cur:
        cur.execute("INSERT INTO snapshots (pipeline_name, snapshot_key, manifest_id, parser_version, "
                    "batch_size, status, location, built_by_run) VALUES (%s,%s,%s,%s,%s,'building',"
                    "%s,%s) RETURNING snapshot_id",
                    (pipeline, key, manifest_id, parser_version, batch_size, location, run_id))
        return cur.fetchone()[0]


def complete_snapshot(snapshot_id, batch_stats):
    total = sum(b[1] for b in batch_stats)
    malformed = sum(b[2] for b in batch_stats)
    with connect() as con, con.cursor() as cur:
        cur.execute("UPDATE snapshots SET status='complete', total_records=%s, malformed_records=%s, "
                    "num_batches=%s, batch_stats=%s, completed_at=now() WHERE snapshot_id=%s",
                    (total, malformed, len(batch_stats),
                     Json([[b[0], b[1], b[2]] for b in batch_stats]), snapshot_id))


def delete_snapshot_row(snapshot_id):
    with connect() as con, con.cursor() as cur:
        cur.execute("DELETE FROM snapshots WHERE snapshot_id=%s", (snapshot_id,))


def list_snapshots():
    with connect() as con, con.cursor() as cur:
        cur.execute("SELECT s.snapshot_id, s.pipeline_name, s.snapshot_key, s.status, s.batch_size, "
                    "s.total_records, s.num_batches, s.parser_version, left(m.manifest_sha, 12), "
                    "s.location, s.completed_at FROM snapshots s JOIN dataset_manifests m USING "
                    "(manifest_id) ORDER BY s.snapshot_id")
        return cur.fetchall()


def get_snapshot(snapshot_id):
    with connect() as con, con.cursor() as cur:
        cur.execute("SELECT pipeline_name, snapshot_key, location FROM snapshots "
                    "WHERE snapshot_id=%s", (snapshot_id,))
        return cur.fetchone()

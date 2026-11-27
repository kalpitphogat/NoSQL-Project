"""Schema, constraints, run life cycle and comparison rules against PostgreSQL (database etl_test)."""
import uuid
from datetime import datetime, timezone
from decimal import Decimal

import psycopg2
import pytest

from logetl import compare as cmp
from logetl import db, spec

pytestmark = pytest.mark.integration
NOW = datetime(1995, 7, 1, tzinfo=timezone.utc)


def make_run(pipeline="mongodb", total=10, malformed=0, batch_size=10, q1=None, finish=True,
             experiment=None, repeat=None, records_in_manifest=None):
    mid, _ = db.upsert_manifest([{"name": "t", "size": 1, "sha256": "x", "records": total}])
    rid = db.create_run(pipeline, batch_size, ["t"], experiment_id=experiment, repeat_no=repeat,
                        manifest_id=mid)
    db.mark_started(rid, NOW, 0.1)
    valid = total - malformed
    results = {"q1": q1 or [["1995-07-01", "200", str(valid), "100"]],
               "q2": [["/a", str(valid), "10", "1"]],
               "q3": [["1995-07-01", "0", "0", str(valid), "0.000000", "0"]]}
    stats = {q: (0.1, NOW, NOW) for q in results}
    db.load_results(rid, pipeline, [(1, total, malformed, 0.5, NOW)], [], stats, results, {}, NOW,
                    {"read": 0.0, "transfer": 0.0, "parse": 0.1},
                    {"parser_invocations": total, "raw_bytes_read": 1})
    if finish:
        db.mark_finished(rid, NOW, 1.5, 0.2)
    return rid


def status(rid):
    with db.connect() as con, con.cursor() as cur:
        cur.execute("SELECT status FROM runs WHERE run_id=%s", (rid,))
        return cur.fetchone()[0]


def execute(sql, args=()):
    with db.connect() as con, con.cursor() as cur:
        cur.execute(sql, args)


@pytest.fixture(autouse=True)
def _db(pg):
    return pg


# ---- schema --------------------------------------------------------------------------------
def test_schema_can_be_applied_twice():
    db.init_schema()
    db.init_schema()


def test_expected_tables_exist():
    with db.connect() as con, con.cursor() as cur:
        cur.execute("SELECT table_name FROM information_schema.tables WHERE table_schema='public'")
        names = {r[0] for r in cur.fetchall()}
    assert {"runs", "batches", "batch_pieces", "query_runs", "q1_daily_traffic", "q2_top_resources",
            "q3_hourly_errors", "dataset_manifests", "snapshots"} <= names


def test_run_columns_for_timing_and_metadata():
    with db.connect() as con, con.cursor() as cur:
        cur.execute("SELECT column_name FROM information_schema.columns WHERE table_name='runs'")
        cols = {r[0] for r in cur.fetchall()}
    assert {"mode", "scope", "experiment_id", "repeat_no", "setup_seconds", "read_seconds",
            "transfer_seconds", "parse_seconds", "load_seconds", "parser_invocations",
            "raw_bytes_read", "environment", "git_sha", "manifest_id", "snapshot_id",
            "valid_records"} <= cols


# ---- manifests and keys --------------------------------------------------------------------
def test_manifest_is_idempotent():
    files = [{"name": "m", "size": 3, "sha256": uuid.uuid4().hex, "records": 2}]
    a, sha_a = db.upsert_manifest(files)
    b, sha_b = db.upsert_manifest(files)
    assert a == b and sha_a == sha_b


def test_manifest_changes_with_content_size_or_name():
    base = [{"name": "m", "size": 3, "sha256": "aa", "records": 2}]
    shas = {db.manifest_sha(base),
            db.manifest_sha([dict(base[0], sha256="bb")]),
            db.manifest_sha([dict(base[0], size=4)]),
            db.manifest_sha([dict(base[0], name="n")]),
            db.manifest_sha(base + base)}
    assert len(shas) == 5


def test_snapshot_key_is_stable_and_sensitive():
    k = db.snapshot_key("hive", "m1", "p1", 100)
    assert k == db.snapshot_key("hive", "m1", "p1", 100)
    others = {db.snapshot_key("pig", "m1", "p1", 100), db.snapshot_key("hive", "m2", "p1", 100),
              db.snapshot_key("hive", "m1", "p2", 100), db.snapshot_key("hive", "m1", "p1", 101)}
    assert k not in others and len(others) == 4


# ---- constraints ---------------------------------------------------------------------------
BAD_RUNS = [
    ("pipeline", "INSERT INTO runs (pipeline_name, batch_size, input_files) VALUES ('spark', 1, 'x')"),
    ("batch_size_0", "INSERT INTO runs (pipeline_name, batch_size, input_files) VALUES ('hive', 0, 'x')"),
    ("batch_size_negative", "INSERT INTO runs (pipeline_name, batch_size, input_files) VALUES ('hive', -5, 'x')"),
    ("status", "INSERT INTO runs (pipeline_name, batch_size, input_files, status) VALUES ('hive', 1, 'x', 'done')"),
    ("mode", "INSERT INTO runs (pipeline_name, batch_size, input_files, mode) VALUES ('hive', 1, 'x', 'hot')"),
    ("scope", "INSERT INTO runs (pipeline_name, batch_size, input_files, scope) VALUES ('hive', 1, 'x', 'all')"),
    ("malformed_over_total", "INSERT INTO runs (pipeline_name, batch_size, input_files, total_records, malformed_records) VALUES ('hive', 1, 'x', 5, 6)"),
    ("negative_malformed", "INSERT INTO runs (pipeline_name, batch_size, input_files, total_records, malformed_records) VALUES ('hive', 1, 'x', 5, -1)"),
    ("valid_mismatch", "INSERT INTO runs (pipeline_name, batch_size, input_files, total_records, malformed_records, valid_records) VALUES ('hive', 1, 'x', 5, 1, 5)"),
]


@pytest.mark.parametrize("name,sql", BAD_RUNS, ids=[b[0] for b in BAD_RUNS])
def test_runs_reject_bad_rows(name, sql):
    with pytest.raises(psycopg2.IntegrityError):
        execute(sql)


def test_batches_reject_empty_batch_and_negative_malformed():
    rid = make_run()
    with pytest.raises(psycopg2.IntegrityError):
        execute("INSERT INTO batches VALUES (%s, 2, 'mongodb', 0, 0, 1, now())", (rid,))
    with pytest.raises(psycopg2.IntegrityError):
        execute("INSERT INTO batches VALUES (%s, 3, 'mongodb', 5, -1, 1, now())", (rid,))


def test_result_row_needs_its_batch():
    rid = make_run()
    with pytest.raises(psycopg2.IntegrityError):
        execute("INSERT INTO q1_daily_traffic (run_id, pipeline_name, batch_id, executed_at, log_date, "
                "status_code, request_count, total_bytes, scope, batch_first) "
                "VALUES (%s, 'mongodb', 9, now(), '1995-07-01', 200, 1, 1, 'global', 1)", (rid,))


@pytest.mark.parametrize("sql", [
    "INSERT INTO q3_hourly_errors (run_id,pipeline_name,batch_id,executed_at,log_date,log_hour,error_request_count,total_request_count,error_rate,distinct_error_hosts,scope,batch_first) VALUES (%s,'mongodb',1,now(),'1995-07-02',24,0,1,0,0,'global',1)",
    "INSERT INTO q3_hourly_errors (run_id,pipeline_name,batch_id,executed_at,log_date,log_hour,error_request_count,total_request_count,error_rate,distinct_error_hosts,scope,batch_first) VALUES (%s,'mongodb',1,now(),'1995-07-02',1,2,1,1,1,'global',1)",
    "INSERT INTO q3_hourly_errors (run_id,pipeline_name,batch_id,executed_at,log_date,log_hour,error_request_count,total_request_count,error_rate,distinct_error_hosts,scope,batch_first) VALUES (%s,'mongodb',1,now(),'1995-07-02',1,1,2,1.5,1,'global',1)",
    "INSERT INTO q3_hourly_errors (run_id,pipeline_name,batch_id,executed_at,log_date,log_hour,error_request_count,total_request_count,error_rate,distinct_error_hosts,scope,batch_first) VALUES (%s,'mongodb',1,now(),'1995-07-02',1,1,2,0.5,2,'global',1)",
    "INSERT INTO q1_daily_traffic (run_id,pipeline_name,batch_id,executed_at,log_date,status_code,request_count,total_bytes,scope,batch_first) VALUES (%s,'mongodb',1,now(),'1995-07-02',200,0,0,'global',1)",
    "INSERT INTO q1_daily_traffic (run_id,pipeline_name,batch_id,executed_at,log_date,status_code,request_count,total_bytes,scope,batch_first) VALUES (%s,'mongodb',1,now(),'1995-07-02',200,1,-1,'global',1)",
    "INSERT INTO q1_daily_traffic (run_id,pipeline_name,batch_id,executed_at,log_date,status_code,request_count,total_bytes,scope,batch_first) VALUES (%s,'mongodb',1,now(),'1995-07-02',200,1,1,'run',1)",
    "INSERT INTO q2_top_resources (run_id,pipeline_name,batch_id,executed_at,resource_path,request_count,total_bytes,distinct_host_count,scope,batch_first) VALUES (%s,'mongodb',1,now(),'/z',1,1,2,'global',1)",
    "INSERT INTO q2_top_resources (run_id,pipeline_name,batch_id,executed_at,resource_path,request_count,total_bytes,distinct_host_count,scope,batch_first) VALUES (%s,'mongodb',1,now(),'/z',2,1,0,'global',1)",
], ids=["hour_24", "errors_over_total", "rate_over_1", "hosts_over_errors", "q1_zero_count",
        "q1_negative_bytes", "bad_scope", "q2_hosts_over_requests", "q2_zero_hosts"])
def test_result_tables_reject_bad_rows(sql):
    rid = make_run()
    with pytest.raises(psycopg2.IntegrityError):
        execute(sql, (rid,))


def test_duplicate_result_key_rejected():
    rid = make_run()
    with pytest.raises(psycopg2.IntegrityError):
        execute("INSERT INTO q1_daily_traffic (run_id,pipeline_name,batch_id,executed_at,log_date,"
                "status_code,request_count,total_bytes,scope,batch_first) SELECT run_id,pipeline_name,"
                "batch_id,executed_at,log_date,status_code,request_count,total_bytes,scope,batch_first "
                "FROM q1_daily_traffic WHERE run_id=%s", (rid,))


def test_deleting_a_run_removes_its_rows():
    rid = make_run()
    execute("DELETE FROM runs WHERE run_id=%s", (rid,))
    with db.connect() as con, con.cursor() as cur:
        for table in ("batches", "q1_daily_traffic", "q2_top_resources", "q3_hourly_errors",
                      "query_runs"):
            cur.execute(f"SELECT count(*) FROM {table} WHERE run_id=%s", (rid,))
            assert cur.fetchone()[0] == 0, table


def test_snapshot_rows_are_unique_per_engine_and_key():
    mid, _ = db.upsert_manifest([{"name": "s", "size": 1, "sha256": uuid.uuid4().hex, "records": 1}])
    key = uuid.uuid4().hex[:16]
    sid = db.begin_snapshot("hive", key, mid, "2.0", 10, "loc", None)
    with pytest.raises(psycopg2.IntegrityError):
        db.begin_snapshot("hive", key, mid, "2.0", 10, "loc", None)
    db.begin_snapshot("pig", key, mid, "2.0", 10, "loc", None)          # other engine: allowed
    assert db.find_snapshot("hive", key)["status"] == "building"
    db.complete_snapshot(sid, [(1, 10, 2, 0.1, NOW), (2, 5, 0, 0.1, NOW)])
    found = db.find_snapshot("hive", key)
    assert found["status"] == "complete" and found["total_records"] == 15
    assert found["malformed_records"] == 2 and found["batch_stats"] == [[1, 10, 2], [2, 5, 0]]
    assert db.find_snapshot("hive", "0" * 16) is None
    db.delete_snapshot_row(sid)
    assert db.find_snapshot("hive", key) is None


# ---- values --------------------------------------------------------------------------------
def test_typed_rows_keep_exact_values():
    assert db.typed("q3", ["1995-07-01", "3", "1", "3", "0.333333", "1"])[4] == Decimal("0.333333")
    assert db.typed("q3", ["1995-07-01", "3", "1", "8", "0.125", "1"])[4] == Decimal("0.125000")
    assert db.typed("q1", ["1995-07-01", "200", "9", "8999999999999999991"])[3] == 8999999999999999991


def test_64_bit_total_is_stored_exactly():
    rid = make_run(total=9, q1=[["1995-07-01", "200", "9", "8999999999999999991"]])
    with db.connect() as con, con.cursor() as cur:
        cur.execute("SELECT total_bytes FROM q1_daily_traffic WHERE run_id=%s", (rid,))
        assert cur.fetchone()[0] == 8999999999999999991


def test_error_rate_is_stored_with_six_decimals():
    rid = make_run()
    with db.connect() as con, con.cursor() as cur:
        cur.execute("UPDATE q3_hourly_errors SET error_request_count=1, total_request_count=3, "
                    "distinct_error_hosts=1, error_rate=0.333333 WHERE run_id=%s", (rid,))
        cur.execute("SELECT error_rate::text FROM q3_hourly_errors WHERE run_id=%s", (rid,))
        assert cur.fetchone()[0] == "0.333333"


# ---- run life cycle ------------------------------------------------------------------------
def test_finished_run_has_success_status_and_runtime():
    rid = make_run()
    with db.connect() as con, con.cursor() as cur:
        cur.execute("SELECT status, runtime_seconds, valid_records, num_batches, avg_batch_size, "
                    "parser_invocations FROM runs WHERE run_id=%s", (rid,))
        assert cur.fetchone() == ("success", Decimal("1.500"), 10, 1, Decimal("10.00"), 10)


def test_unfinished_run_is_loaded_and_recover_fails_it():
    rid = make_run(finish=False)
    assert status(rid) == "loaded"
    assert rid in db.recover()
    assert status(rid) == "failed"
    assert db.recover() == [] or rid not in db.recover()


def test_recover_leaves_other_runs_alone():
    done, failed = make_run(), make_run()
    db.mark_failed(failed, "boom")
    running = db.create_run("pig", 5, ["t"])
    db.recover()
    assert (status(done), status(failed), status(running)) == ("success", "failed", "running")


def test_finish_only_applies_to_loaded_runs():
    rid = db.create_run("pig", 5, ["t"])
    db.mark_finished(rid, NOW, 1.0, 0.1)
    assert status(rid) == "running"


def test_failure_message_is_stored_and_cut():
    rid = db.create_run("pig", 5, ["t"])
    db.mark_failed(rid, "x" * 5000)
    with db.connect() as con, con.cursor() as cur:
        cur.execute("SELECT status, length(error_message) FROM runs WHERE run_id=%s", (rid,))
        assert cur.fetchone() == ("failed", 2000)


# ---- comparison rules ----------------------------------------------------------------------
def quiet_compare(capsys, **kw):
    ok = cmp.compare(**kw)
    capsys.readouterr()
    return ok


def trio(exp, **over):
    ids = {}
    for i, p in enumerate(["mongodb", "pig", "hive", "mapreduce"]):
        ids[p] = make_run(p, experiment=exp, repeat=1, **over.get(p, {}))
    return ids


def test_identical_runs_pass(capsys):
    ids = trio(uuid.uuid4().hex)
    assert quiet_compare(capsys, run_ids=list(ids.values())) is True


def test_selection_by_experiment_id(capsys):
    exp = uuid.uuid4().hex
    trio(exp)
    assert quiet_compare(capsys, experiment_id=exp, repeat_no=1) is True


def test_differing_result_row_fails(capsys):
    exp = uuid.uuid4().hex
    ids = trio(exp, hive={"q1": [["1995-07-01", "200", "10", "101"]]})
    assert quiet_compare(capsys, run_ids=list(ids.values())) is False


def test_differing_malformed_counts_fail(capsys):
    ids = trio(uuid.uuid4().hex, pig={"malformed": 1})
    assert quiet_compare(capsys, run_ids=list(ids.values())) is False


def test_unfinished_run_fails(capsys):
    ids = trio(uuid.uuid4().hex, mapreduce={"finish": False})
    assert quiet_compare(capsys, run_ids=list(ids.values())) is False


def test_failed_run_fails(capsys):
    ids = trio(uuid.uuid4().hex)
    db.mark_failed(ids["pig"], "x")
    assert quiet_compare(capsys, run_ids=list(ids.values())) is False


def test_missing_pipeline_fails(capsys):
    ids = trio(uuid.uuid4().hex)
    ids.pop("hive")
    assert quiet_compare(capsys, run_ids=list(ids.values())) is False


def test_missing_pipeline_is_fine_when_not_asked_for(capsys):
    ids = trio(uuid.uuid4().hex)
    assert quiet_compare(capsys, run_ids=[ids["pig"], ids["hive"]], pipelines=["pig", "hive"]) is True


def test_two_runs_of_one_pipeline_fail(capsys):
    ids = trio(uuid.uuid4().hex)
    extra = make_run("pig")
    assert quiet_compare(capsys, run_ids=list(ids.values()) + [extra]) is False


def test_unknown_run_id_fails(capsys):
    assert quiet_compare(capsys, run_ids=[999999999]) is False


def test_experiment_with_repeats_needs_a_repeat_number(capsys):
    exp = uuid.uuid4().hex
    trio(exp)
    for p in ("mongodb", "pig", "hive", "mapreduce"):
        make_run(p, experiment=exp, repeat=2)
    assert quiet_compare(capsys, experiment_id=exp) is False
    assert quiet_compare(capsys, experiment_id=exp, repeat_no=2) is True


def test_no_selector_fails(capsys):
    assert quiet_compare(capsys) is False


def test_batch_size_selection_uses_latest_successful_cold_runs(capsys):
    size = 7000 + uuid.uuid4().int % 900
    for p in ("mongodb", "pig", "hive", "mapreduce"):
        make_run(p, batch_size=size)
    assert quiet_compare(capsys, batch_size=size) is True


def test_scope_batch_rows_do_not_enter_the_comparison(capsys):
    ids = trio(uuid.uuid4().hex)
    execute("INSERT INTO q1_daily_traffic (run_id,pipeline_name,batch_id,executed_at,log_date,"
            "status_code,request_count,total_bytes,scope,batch_first) VALUES "
            "(%s,'pig',1,now(),'1995-07-09',200,1,1,'batch',1)", (ids["pig"],))
    assert quiet_compare(capsys, run_ids=list(ids.values())) is True

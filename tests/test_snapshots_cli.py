"""Cold and warm runs, snapshots, dry run, recovery and the command line, on the MongoDB engine
(fast enough to test every rule; the other engines are covered by test_engines.py)."""
import hashlib

import pytest

import fixture
import oracle
from logetl import __main__ as cli
from logetl import config, db, runner, spec
from logetl.batcher import file_manifest

pytestmark = pytest.mark.integration
TABLES = {"q1": "q1_daily_traffic", "q2": "q2_top_resources", "q3": "q3_hourly_errors"}
TOTAL = 119
MALFORMED = 31 + 3          # 31 malformed vectors + 2 CR lines + 1 empty line (see fixture.py)


@pytest.fixture(autouse=True)
def mongo(pg):
    from pymongo import MongoClient
    try:
        client = MongoClient(config.MONGO_URI, serverSelectionTimeoutMS=2000)
        client.admin.command("ping")
    except Exception as exc:
        pytest.skip(f"MongoDB not reachable: {exc}")
    return client


@pytest.fixture
def files(tmp_path):
    out = []
    for name, data in fixture.build().items():
        p = tmp_path / name
        p.write_bytes(data)
        out.append(str(p))
    return out


def do(files, **kw):
    kw.setdefault("batch_size", 50)
    return runner.run("mongodb", inputs=files, say=lambda s: None, **kw)


def snapshot_of(files, batch_size=50):
    manifest = db.manifest_sha(file_manifest(files))
    return db.find_snapshot("mongodb", db.snapshot_key("mongodb", manifest, spec.fingerprint(), batch_size))


def run_count():
    with db.connect() as con, con.cursor() as cur:
        cur.execute("SELECT count(*) FROM runs")
        return cur.fetchone()[0]


def one(sql, args=()):
    with db.connect() as con, con.cursor() as cur:
        cur.execute(sql, args)
        return cur.fetchone()


def global_rows(run_id):
    out = {}
    with db.connect() as con, con.cursor() as cur:
        for q, (table, cols) in db.RESULT_TABLES.items():
            cur.execute(f"SELECT {', '.join(cols)} FROM {table} WHERE run_id=%s AND scope='global'", (run_id,))
            out[q] = sorted(cur.fetchall())
    return out


def clean(files):
    snap = snapshot_of(files)
    if snap:
        runner.delete_snapshot(snap["snapshot_id"], say=lambda s: None)


@pytest.fixture
def snap(files):
    clean(files)
    yield
    clean(files)


def test_cold_run_counts_and_labels(files):
    rid = do(files)
    row = one("SELECT status, mode, scope, total_records, malformed_records, valid_records, num_batches, "
              "parser_invocations, raw_bytes_read, runtime_seconds, setup_seconds, read_seconds, "
              "transfer_seconds, parse_seconds, load_seconds, batch_size FROM runs WHERE run_id=%s", (rid,))
    assert row[:9] == ("success", "cold", "global", TOTAL, MALFORMED, TOTAL - MALFORMED, 3, TOTAL,
                       sum(len(d) for d in fixture.build().values()))
    assert all(v is not None and v >= 0 for v in row[9:15]) and row[15] == 50


def test_batches_and_pieces_are_stored(files):
    rid = do(files)
    with db.connect() as con, con.cursor() as cur:
        cur.execute("SELECT batch_id, records_in_batch, malformed_records, valid_records FROM batches "
                    "WHERE run_id=%s ORDER BY 1", (rid,))
        rows = cur.fetchall()
        cur.execute("SELECT batch_id, source_file, first_line, last_line, unterminated FROM batch_pieces "
                    "WHERE run_id=%s ORDER BY batch_id, piece_no", (rid,))
        pieces = cur.fetchall()
    assert [r[1] for r in rows] == [50, 50, 19]
    assert all(r[3] == r[1] - r[2] for r in rows) and sum(r[2] for r in rows) == MALFORMED
    assert sum(1 for p in pieces if p[4]) == 2                     # one unterminated line per file
    assert len({p[0] for p in pieces if p[1] == "fix_a.log"} & {p[0] for p in pieces if p[1] == "fix_b.log"}) == 1


def test_results_match_the_oracle(files):
    rid = do(files)
    rows = []
    for name in ("fix_a.log", "fix_b.log"):
        rows += oracle.parse_all(fixture.build()[name])[0]
    q1, q2, q3 = oracle.queries(rows)
    got = global_rows(rid)
    assert got["q1"] == sorted((__import__("datetime").date.fromisoformat(d), s, c, b) for (d, s), (c, b) in q1.items())
    assert {r[0]: r[1:] for r in got["q2"]} == q2
    assert {(str(r[0]), r[1]): (r[2], r[3], int(r[4] * 1000000), r[5]) for r in got["q3"]} == q3


def test_experiment_labels_and_environment_are_stored(files):
    rid = do(files, experiment_id="unit", repeat_no=3)
    row = one("SELECT experiment_id, repeat_no, manifest_id, parser_version, environment, git_sha "
              "FROM runs WHERE run_id=%s", (rid,))
    assert row[:2] == ("unit", 3) and row[2] is not None and row[3] == spec.PARSER_VERSION
    assert isinstance(row[4], dict) and row[4]


def test_manifest_is_stored_with_hashes(files):
    rid = do(files)
    files_json = one("SELECT m.files FROM runs r JOIN dataset_manifests m USING (manifest_id) "
                     "WHERE r.run_id=%s", (rid,))[0]
    assert [f["name"] for f in files_json] == ["fix_a.log", "fix_b.log"]
    assert files_json[0]["sha256"] == hashlib.sha256(fixture.build()["fix_a.log"]).hexdigest()
    assert sum(f["records"] for f in files_json) == TOTAL


def test_scope_both_stores_every_batch(files):
    rid = do(files, scope="both")
    n = one("SELECT count(DISTINCT batch_id) FROM q1_daily_traffic WHERE run_id=%s AND scope='batch'", (rid,))[0]
    assert n == 3
    assert one("SELECT count(*) FROM q1_daily_traffic WHERE run_id=%s AND scope='global'", (rid,))[0] == 18
    lines = []
    for name in ("fix_a.log", "fix_b.log"):
        lines += oracle.records(fixture.build()[name])
    first = [oracle.parse(l) for l in lines[:50]]
    expected = sum(1 for r in first if r)
    assert one("SELECT sum(request_count) FROM q1_daily_traffic WHERE run_id=%s AND scope='batch' "
               "AND batch_id=1", (rid,))[0] == expected


def test_dry_run_starts_nothing(files, snap, capsys):
    before = run_count()
    assert do(files, dry_run=True) is None
    assert run_count() == before and snapshot_of(files) is None


def test_warm_reuses_the_snapshot_without_parsing(files, snap):
    cold = do(files, save_snapshot=True, experiment_id="w", repeat_no=1)
    warm = do(files, mode="warm", experiment_id="w", repeat_no=1)
    assert global_rows(cold) == global_rows(warm)
    row = one("SELECT mode, parser_invocations, raw_bytes_read, read_seconds, transfer_seconds, "
              "parse_seconds, snapshot_id, status, total_records, malformed_records FROM runs "
              "WHERE run_id=%s", (warm,))
    assert row[:6] == ("warm", 0, 0, 0, 0, 0) and row[6] == snapshot_of(files)["snapshot_id"]
    assert row[7:] == ("success", TOTAL, MALFORMED)
    assert one("SELECT mode FROM runs WHERE run_id=%s", (cold,))[0] == "cold"
    assert one("SELECT count(*) FROM batches WHERE run_id=%s AND seconds IS NULL", (warm,))[0] == 3


def test_warm_scope_both_matches_cold_per_batch(files, snap):
    cold = do(files, save_snapshot=True, scope="both")
    warm = do(files, mode="warm", scope="both")
    with db.connect() as con, con.cursor() as cur:
        for q, (table, cols) in db.RESULT_TABLES.items():
            cur.execute(f"SELECT batch_id, {', '.join(cols)} FROM {table} WHERE run_id=%s AND "
                        f"scope='batch' ORDER BY 1,2,3", (cold,))
            a = cur.fetchall()
            cur.execute(f"SELECT batch_id, {', '.join(cols)} FROM {table} WHERE run_id=%s AND "
                        f"scope='batch' ORDER BY 1,2,3", (warm,))
            assert a == cur.fetchall() and a


def test_warm_without_snapshot_is_refused_before_a_run_exists(files, snap):
    before = run_count()
    with pytest.raises(RuntimeError, match="no complete mongodb snapshot"):
        do(files, mode="warm")
    assert run_count() == before


def test_warm_refuses_changed_input(files, snap):
    do(files, save_snapshot=True)
    with open(files[1], "ab") as f:
        f.write(b"\nextra line")
    with pytest.raises(RuntimeError, match="no complete"):
        do(files, mode="warm")


def test_warm_refuses_other_batch_size(files, snap):
    do(files, save_snapshot=True)
    with pytest.raises(RuntimeError, match="no complete"):
        do(files, mode="warm", batch_size=40)


def test_warm_refuses_other_parser_version(files, snap, monkeypatch):
    do(files, save_snapshot=True)
    monkeypatch.setattr(spec, "PARSER_VERSION", "9.9")
    with pytest.raises(RuntimeError, match="no complete"):
        do(files, mode="warm")


def test_second_snapshot_needs_refresh(files, snap):
    do(files, save_snapshot=True)
    with pytest.raises(RuntimeError, match="--refresh"):
        do(files, save_snapshot=True)
    first = snapshot_of(files)["snapshot_id"]
    do(files, save_snapshot=True, refresh=True)
    assert snapshot_of(files)["snapshot_id"] != first
    do(files, mode="warm")


def test_incomplete_snapshot_is_refused_then_rebuilt(files, snap):
    manifest_id, msha = db.upsert_manifest(file_manifest(files))
    key = db.snapshot_key("mongodb", msha, spec.fingerprint(), 50)
    db.begin_snapshot("mongodb", key, manifest_id, spec.PARSER_VERSION, 50, "x", None)
    with pytest.raises(RuntimeError, match="no complete"):
        do(files, mode="warm")
    do(files, save_snapshot=True)                                   # unfinished build is replaced
    assert snapshot_of(files)["status"] == "complete"


def test_snapshot_without_engine_marker_is_refused(files, snap, mongo):
    do(files, save_snapshot=True)
    name = snapshot_of(files)["location"]
    mongo[name]["_snapshot"].drop()
    with pytest.raises(RuntimeError, match="completion marker"):
        do(files, mode="warm")
    assert one("SELECT status FROM runs ORDER BY run_id DESC LIMIT 1")[0] == "failed"


def test_snapshot_removed_from_engine_is_refused(files, snap, mongo):
    do(files, save_snapshot=True)
    mongo.drop_database(snapshot_of(files)["location"])
    with pytest.raises(RuntimeError, match="completion marker"):
        do(files, mode="warm")


def test_warm_run_does_not_change_the_snapshot(files, snap, mongo):
    do(files, save_snapshot=True)
    name = snapshot_of(files)["location"]
    before = mongo[name]["parsed_logs"].count_documents({})
    do(files, mode="warm")
    do(files, mode="warm")
    assert mongo[name]["parsed_logs"].count_documents({}) == before == TOTAL - MALFORMED


def test_warm_with_snapshot_options_is_rejected(files):
    for kw in ({"save_snapshot": True}, {"refresh": True}):
        with pytest.raises(ValueError):
            do(files, mode="warm", **kw)


def test_snapshot_delete_removes_engine_data_and_row(files, snap, mongo):
    do(files, save_snapshot=True)
    s = snapshot_of(files)
    runner.delete_snapshot(s["snapshot_id"], say=lambda x: None)
    assert s["location"] not in mongo.list_database_names()
    assert snapshot_of(files) is None
    with pytest.raises(ValueError, match="no snapshot"):
        runner.delete_snapshot(s["snapshot_id"], say=lambda x: None)


def test_plain_cold_run_leaves_nothing_in_the_engine(files, mongo):
    rid = do(files)
    assert f"logetl_run_{rid}" not in mongo.list_database_names()


def test_keep_leaves_the_engine_data(files, mongo):
    rid = do(files, keep=True)
    try:
        assert f"logetl_run_{rid}" in mongo.list_database_names()
    finally:
        mongo.drop_database(f"logetl_run_{rid}")


def test_empty_input_fails_and_is_recorded(tmp_path, mongo):
    p = tmp_path / "empty.log"
    p.write_bytes(b"")
    with pytest.raises(RuntimeError, match="no records"):
        do([str(p)])
    row = one("SELECT status, error_message FROM runs ORDER BY run_id DESC LIMIT 1")
    assert row[0] == "failed" and "no records" in row[1]


def test_all_malformed_input_succeeds_with_empty_results(tmp_path):
    p = tmp_path / "bad.log"
    p.write_bytes(b"nothing\nuseful here\n\nat all")
    rid = do([str(p)], batch_size=3)
    row = one("SELECT status, total_records, malformed_records, valid_records, num_batches FROM runs "
              "WHERE run_id=%s", (rid,))
    assert row == ("success", 4, 4, 0, 2)
    assert one("SELECT count(*) FROM q1_daily_traffic WHERE run_id=%s", (rid,))[0] == 0


def test_failure_in_a_query_is_recorded_and_cleaned(files, mongo, monkeypatch):
    from logetl.backends.mongodb import MongoBackend

    def boom(self, query, batch_id=None):
        raise RuntimeError("query failed on purpose")
    monkeypatch.setattr(MongoBackend, "run_query", boom)
    with pytest.raises(RuntimeError, match="on purpose"):
        do(files)
    rid, status, msg = one("SELECT run_id, status, error_message FROM runs ORDER BY run_id DESC LIMIT 1")
    assert status == "failed" and "on purpose" in msg
    assert f"logetl_run_{rid}" not in mongo.list_database_names()
    assert one("SELECT count(*) FROM q1_daily_traffic WHERE run_id=%s", (rid,))[0] == 0


def test_crash_after_commit_is_closed_by_recover(files, monkeypatch):
    def crash(*a, **k):
        raise KeyboardInterrupt
    monkeypatch.setattr(db, "mark_finished", crash)
    with pytest.raises(KeyboardInterrupt):
        do(files)
    rid = one("SELECT run_id FROM runs ORDER BY run_id DESC LIMIT 1")[0]
    # the failure handler marks it failed; a run stuck in 'loaded' (hard crash) is closed by recover
    with db.connect() as con, con.cursor() as cur:
        cur.execute("UPDATE runs SET status='loaded' WHERE run_id=%s", (rid,))
    assert rid in db.recover()
    assert one("SELECT status FROM runs WHERE run_id=%s", (rid,))[0] == "failed"


# ---- command line --------------------------------------------------------------------------
def test_cli_exit_codes(files, snap, capsys):
    assert cli.main(["run", "--pipeline", "mongodb", "--batch-size", "0", "--input", *files]) == 2
    assert cli.main(["run", "--pipeline", "mongodb", "--input", "/nonexistent/file"]) == 2
    assert cli.main(["run", "--pipeline", "mongodb", "--mode", "warm", "--input", *files,
                     "--batch-size", "50"]) == 1
    assert cli.main(["run", "--pipeline", "mongodb", "--input", *files, "--batch-size", "50",
                     "--dry-run"]) == 0
    assert cli.main(["compare", "--run-ids", "999999999"]) == 1
    assert cli.main(["snapshot", "delete"]) == 2
    assert cli.main(["snapshot", "delete", "999999999"]) == 2
    assert cli.main(["snapshot", "list"]) == 0
    assert cli.main(["recover"]) == 0
    assert cli.main(["runs"]) == 0
    capsys.readouterr()


def test_cli_run_prints_the_report(files, capsys):
    assert cli.main(["run", "--pipeline", "mongodb", "--input", *files, "--batch-size", "50",
                     "--report"]) == 0
    out = capsys.readouterr().out
    assert "finished" in out and "Q1" in out


def test_cli_rejects_unknown_pipeline_and_mode():
    with pytest.raises(SystemExit):
        cli.main(["run", "--pipeline", "spark"])
    with pytest.raises(SystemExit):
        cli.main(["run", "--pipeline", "hive", "--mode", "hot"])

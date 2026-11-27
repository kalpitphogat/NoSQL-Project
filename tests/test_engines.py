"""The same fixture through every engine: parsed fields, query results, per-batch results, warm parity
and cross-engine comparison.  Slow (Hadoop jobs); run with  pytest -m engines."""
import datetime
from collections import Counter

import pytest

import fixture
import oracle
from logetl import compare as cmp
from logetl import config, db, runner, spec
from logetl.backends import get_backend
from logetl.batcher import file_manifest

pytestmark = [pytest.mark.integration, pytest.mark.engines]
BATCH = 50
EXP = "pytest"
ENGINES = ["mongodb", "pig", "hive", "mapreduce"]
RUNS = {}


@pytest.fixture(scope="module")
def inputs(tmp_path_factory):
    d = tmp_path_factory.mktemp("fixture")
    out = []
    for name, data in fixture.build().items():
        (d / name).write_bytes(data)
        out.append(str(d / name))
    return out


@pytest.fixture(scope="module")
def expected():
    rows, bad = [], []
    for data in fixture.build().values():
        r, b = oracle.parse_all(data)
        rows += r
        bad += b
    return rows, bad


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


def norm(t):
    return tuple(None if v is None else str(v) if not isinstance(v, int) else v for v in t)


@pytest.fixture(scope="module", params=ENGINES)
def engine(request, pg, inputs):
    name = request.param
    snap_key = db.snapshot_key(name, db.manifest_sha(file_manifest(inputs)), spec.fingerprint(), BATCH)
    old = db.find_snapshot(name, snap_key)
    if old:
        runner.delete_snapshot(old["snapshot_id"], say=lambda s: None)
    cold = runner.run(name, BATCH, inputs, scope="both", save_snapshot=True, experiment_id=EXP,
                      repeat_no=1, say=lambda s: None)
    warm = runner.run(name, BATCH, inputs, mode="warm", scope="both", experiment_id=EXP,
                      repeat_no=1, say=lambda s: None)
    RUNS[name] = (cold, warm)
    yield name, cold, warm, snap_key
    snap = db.find_snapshot(name, snap_key)
    if snap:
        runner.delete_snapshot(snap["snapshot_id"], say=lambda s: None)


def test_parsed_fields_match_the_oracle(engine, expected):
    name, _, _, key = engine
    backend = get_backend(name, 0, config.LOG_DIR / "pytest_dump.log", key)
    backend.open_snapshot()
    got = Counter(norm(t) for t in backend.dump_parsed())
    want = Counter(norm(t) for t in expected[0])
    assert got == want


def test_totals_and_conservation(engine, expected):
    name, cold, warm, _ = engine
    total = sum(len(oracle.records(d)) for d in fixture.build().values())
    for rid in (cold, warm):
        st, t, m, v, nb = one("SELECT status, total_records, malformed_records, valid_records, num_batches "
                              "FROM runs WHERE run_id=%s", (rid,))
        assert (st, t, m, v) == ("success", total, len(expected[1]), len(expected[0]))
        assert nb == 3
        assert one("SELECT sum(records_in_batch), sum(malformed_records) FROM batches WHERE run_id=%s",
                   (rid,)) == (t, m)
        assert one("SELECT sum(request_count) FROM q1_daily_traffic WHERE run_id=%s AND scope='global'",
                   (rid,))[0] == v
        assert one("SELECT sum(total_request_count) FROM q3_hourly_errors WHERE run_id=%s AND scope='global'",
                   (rid,))[0] == v


def test_global_results_match_the_oracle(engine, expected):
    name, cold, _, _ = engine
    q1, q2, q3 = oracle.queries(expected[0])
    got = global_rows(cold)
    assert got["q1"] == sorted((datetime.date.fromisoformat(d), s, c, b) for (d, s), (c, b) in q1.items())
    assert {r[0]: r[1:] for r in got["q2"]} == q2
    assert {(str(r[0]), r[1]): (r[2], r[3], int(r[4] * 1000000), r[5]) for r in got["q3"]} == q3


def test_q2_keeps_the_tied_paths(engine):
    _, cold, _, _ = engine
    with db.connect() as con, con.cursor() as cur:
        cur.execute("SELECT resource_path FROM q2_top_resources WHERE run_id=%s AND scope='global' "
                    "AND resource_path LIKE '/tie/%%'", (cold,))
        tied = [r[0] for r in cur.fetchall()]
    assert set(tied) >= {"/tie/a", "/tie/z", "/tie/～", "/tie/\U00010000"}


def test_per_batch_results_sum_to_the_global_ones(engine):
    _, cold, _, _ = engine
    assert one("SELECT count(DISTINCT batch_id) FROM q1_daily_traffic WHERE run_id=%s AND scope='batch'",
               (cold,))[0] == 3
    glob = dict(((r[0], r[1]), (r[2], r[3])) for r in global_rows(cold)["q1"])
    with db.connect() as con, con.cursor() as cur:
        cur.execute("SELECT log_date, status_code, sum(request_count), sum(total_bytes) FROM "
                    "q1_daily_traffic WHERE run_id=%s AND scope='batch' GROUP BY 1,2", (cold,))
        per = {(r[0], r[1]): (r[2], r[3]) for r in cur.fetchall()}
    assert per == glob


def test_warm_equals_cold_and_parses_nothing(engine):
    _, cold, warm, _ = engine
    assert global_rows(cold) == global_rows(warm)
    mode, parsed, raw = one("SELECT mode, parser_invocations, raw_bytes_read FROM runs WHERE run_id=%s", (warm,))
    assert (mode, parsed, raw) == ("warm", 0, 0)
    assert one("SELECT parser_invocations FROM runs WHERE run_id=%s", (cold,))[0] > 0
    with db.connect() as con, con.cursor() as cur:
        for q, (table, cols) in db.RESULT_TABLES.items():
            sel = f"SELECT batch_id, {', '.join(cols)} FROM {table} WHERE run_id=%s AND scope='batch' ORDER BY 1,2,3"
            cur.execute(sel, (cold,))
            a = cur.fetchall()
            cur.execute(sel, (warm,))
            assert a == cur.fetchall() and a


def test_engines_agree(request):
    if len(RUNS) < len(ENGINES):
        pytest.skip("needs all four engines to have run")
    colds = [RUNS[e][0] for e in ENGINES]
    assert cmp.compare(run_ids=colds) is True
    assert cmp.compare(run_ids=[RUNS[e][1] for e in ENGINES]) is True

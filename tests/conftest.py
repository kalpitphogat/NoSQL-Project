import os
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(Path(__file__).resolve().parent))

# the tests write to their own database, never to the one that holds the benchmark results
os.environ["ET_PG_DB"] = os.environ.get("ET_TEST_PG_DB", "etl_test")


@pytest.fixture(scope="session")
def pg():
    """Creates the test database if needed and the schema; skips the test when PostgreSQL is down."""
    import psycopg2
    from logetl import config, db
    try:
        try:
            db.connect().close()
        except psycopg2.OperationalError:
            con = psycopg2.connect(host=config.PG_HOST, port=config.PG_PORT, dbname="postgres",
                                   user=config.PG_USER)
            con.autocommit = True
            con.cursor().execute(f'CREATE DATABASE "{config.PG_DB}"')
            con.close()
        db.init_schema()
        with db.connect() as con, con.cursor() as cur:
            # run ids far above the benchmark ids: engine work directories are named after the run id
            cur.execute("SELECT setval('runs_run_id_seq', GREATEST((SELECT last_value FROM "
                        "runs_run_id_seq), 900000))")
    except psycopg2.OperationalError as exc:
        pytest.skip(f"PostgreSQL not reachable: {exc}")
    return db

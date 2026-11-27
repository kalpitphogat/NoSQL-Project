"""Environment check (python -m logetl doctor): read-only, starts and changes nothing.

Prints OK or FAIL per line and returns 1 when anything failed.
"""
import importlib
import os
import shutil
import socket
import subprocess
from pathlib import Path

from . import config, db

# sizes of the unpacked NASA files
DATASETS = {"NASA_access_log_Jul95": 205242368, "NASA_access_log_Aug95": 167813770}
MIN_FREE_GB = 5
MODULES = ["psycopg2", "pymongo", "tabulate", "pytest", "matplotlib"]


def _home_name(env_name):
    home = os.environ.get(env_name)
    return Path(home).resolve().name if home and Path(home).exists() else None


def _first_line(cmd):
    out = subprocess.run(cmd, capture_output=True, text=True, timeout=30)
    lines = (out.stdout + out.stderr).strip().splitlines()
    return lines[0] if lines else "?"


def _binaries():
    for name, home in (("hadoop", "HADOOP_HOME"), ("pig", "PIG_HOME"), ("hive", "HIVE_HOME")):
        path, ver = shutil.which(name), _home_name(home)
        yield f"{name} binary", bool(path and ver), f"{ver} ({path})" if path and ver else "not found"
    for name, cmd in (("java", ["java", "-version"]), ("mongod", ["mongod", "--version"]),
                      ("psql", ["psql", "--version"])):
        path = shutil.which(name)
        try:
            yield f"{name} binary", bool(path), f"{_first_line(cmd)} ({path})" if path else "not found"
        except (OSError, subprocess.SubprocessError) as exc:
            yield f"{name} binary", False, str(exc)


def _port(name, port):
    try:
        with socket.create_connection(("127.0.0.1", port), timeout=3):
            return f"{name} port {port}", True, "reachable"
    except OSError as exc:
        return f"{name} port {port}", False, f"not reachable ({exc})"


def _postgres_query():
    try:
        with db.connect() as con, con.cursor() as cur:
            cur.execute("SELECT count(*) FROM runs")
            return f"PostgreSQL database {config.PG_DB}", True, f"{cur.fetchone()[0]} runs stored"
    except Exception as exc:
        return f"PostgreSQL database {config.PG_DB}", False, str(exc).strip().splitlines()[0]


def _checks():
    yield from _binaries()
    yield _port("HDFS namenode", int(os.environ.get("ET_HDFS_PORT", "19000")))
    yield _port("YARN resourcemanager", int(os.environ.get("ET_YARN_PORT", "18032")))
    yield _port("PostgreSQL", config.PG_PORT)
    yield _postgres_query()
    yield _port("MongoDB", config.MONGO_PORT)
    for name, size in DATASETS.items():
        path = config.DATA_DIR / name
        have = path.stat().st_size if path.exists() else None
        yield f"dataset {name}", have == size, (f"{have} bytes" if have == size else
                                                "missing" if have is None else
                                                f"{have} bytes, expected {size}")
    yield "MapReduce jar", config.MR_JAR.exists(), str(config.MR_JAR)
    free = shutil.disk_usage(config.ET_HOME).free / 2**30
    yield f"free disk in {config.ET_HOME}", free >= MIN_FREE_GB, f"{free:.0f} GB free (need {MIN_FREE_GB})"
    for mod in MODULES:
        try:
            importlib.import_module(mod)
            yield f"python module {mod}", True, getattr(importlib.import_module(mod), "__version__", "")
        except ImportError as exc:
            yield f"python module {mod}", False, str(exc)


def run():
    failed = 0
    for name, ok, detail in _checks():
        failed += not ok
        print(f"{'OK  ' if ok else 'FAIL'}  {name}: {detail}")
    print(f"\n{failed} check(s) failed" if failed else "\nall checks passed")
    return 1 if failed else 0

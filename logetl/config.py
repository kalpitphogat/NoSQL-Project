"""Runtime configuration, taken from the environment set by conf/env.sh."""
import os
import getpass
from pathlib import Path

APP_DIR = Path(__file__).resolve().parent.parent
ET_HOME = Path(os.environ.get("ET_HOME", APP_DIR.parent))

DATA_DIR = ET_HOME / "data"
DEFAULT_INPUTS = [str(DATA_DIR / "NASA_access_log_Jul95"), str(DATA_DIR / "NASA_access_log_Aug95")]
TMP_DIR = ET_HOME / "tmp"            # batch files are staged here before they go to the engine
LOG_DIR = ET_HOME / "logs"

PG_PORT = int(os.environ.get("ET_PG_PORT", "55432"))
PG_DB = os.environ.get("ET_PG_DB", "etl_reports")
PG_HOST = os.environ.get("ET_PG_HOST", "127.0.0.1")
PG_USER = os.environ.get("ET_PG_USER", getpass.getuser())

MONGO_PORT = int(os.environ.get("ET_MONGO_PORT", "27717"))
MONGO_URI = os.environ.get("ET_MONGO_URI", f"mongodb://127.0.0.1:{MONGO_PORT}")

HDFS_BASE = os.environ.get("ET_HDFS_BASE", f"/user/{getpass.getuser()}/et")
MR_JAR = APP_DIR / "pipelines" / "mapreduce" / "build" / "logetl-mr.jar"
MR_REDUCERS = int(os.environ.get("ET_MR_REDUCERS", "4"))

DEFAULT_BATCH_SIZE = 500_000
PIPELINES = ["pig", "mapreduce", "mongodb", "hive"]

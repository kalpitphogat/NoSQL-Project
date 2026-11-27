"""Hive backend: all parsing and aggregation run as HiveQL statements (MapReduce engine on YARN)."""
from .. import config
from .base import HadoopBackend

SCRIPTS = config.APP_DIR / "pipelines" / "hive"


class HiveBackend(HadoopBackend):
    name = "hive"

    def __init__(self, run_id, log_path, snapshot=None):
        super().__init__(run_id, log_path, snapshot)
        self.db = f"logetl_snap_{snapshot}" if snapshot else f"logetl_run_{run_id}"

    def _hive(self, script):
        self.sh(["hive", "--hiveconf", "hive.cli.print.header=false", "-f", script])

    def prepare(self):
        self.reset_base()
        self._hive(self.render(SCRIPTS / "setup.hql", DB=self.db, BASE=self.base, RAW=self.raw))

    def process_batch(self, batch) -> int:
        self.put_batch(batch)
        b = batch.batch_id
        with self.stage("parse"):
            self._hive(self.render(SCRIPTS / "parse_batch.hql", TAG=f"_{b}", DB=self.db,
                                   BATCH_ID=b, RAW=self.raw))
        rows = self.cat_rows(f"{self.base}/warehouse/batch_stats/batch_id={b}/*")
        records, malformed = rows[0]
        if int(records) != batch.records:
            raise RuntimeError(f"hive: engine saw {records} records, batch has {batch.records}")
        self.parser_invocations += int(records)
        return int(malformed)

    def run_query(self, query, batch_id=None):
        tag = "" if batch_id is None else f"_b{batch_id}"
        out = f"{self.out}/{query}{tag}"
        where = "" if batch_id is None else f"WHERE batch_id = {batch_id}"
        self._hive(self.render(SCRIPTS / f"{query}.hql", TAG=tag, DB=self.db, OUT=out, FILTER=where))
        return self.cat_rows(f"{out}/*", right_fields=3 if query == "q2" else None)

    def parsed_glob(self):
        # same column order as the Pig and MapReduce files; NULL is written as \N
        dump = f"{self.base}/dump"
        self.work.mkdir(parents=True, exist_ok=True)
        script = self.work / "dump.hql"
        script.write_text(
            f"USE {self.db};\nINSERT OVERWRITE DIRECTORY '{dump}' ROW FORMAT DELIMITED "
            "FIELDS TERMINATED BY '\\t' NULL DEFINED AS '\\\\N' SELECT host, ts, log_date, log_hour, "
            "http_method, protocol_version, status_code, bytes_transferred, resource_path "
            "FROM parsed_logs;\n")
        self._hive(script)
        return f"{dump}/*"

    def _drop_db(self):
        self.work.mkdir(parents=True, exist_ok=True)
        script = self.work / "drop.hql"
        script.write_text(f"DROP DATABASE IF EXISTS {self.db} CASCADE;\n")
        self.sh(["hive", "-f", script], check=False)

    def delete_snapshot(self):
        self._drop_db()
        super().delete_snapshot()

    def cleanup(self):
        if not self.snapshot:
            self._drop_db()
        super().cleanup()

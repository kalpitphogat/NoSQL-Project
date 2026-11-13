"""Hive backend: all parsing and aggregation run as HiveQL statements (MapReduce engine on YARN)."""
from .. import config
from .base import HadoopBackend

SCRIPTS = config.APP_DIR / "pipelines" / "hive"


class HiveBackend(HadoopBackend):
    name = "hive"

    def __init__(self, run_id, log_path):
        super().__init__(run_id, log_path)
        self.db = f"logetl_run_{run_id}"

    def _hive(self, script):
        self.sh(["hive", "--hiveconf", "hive.cli.print.header=false", "-f", script])

    def prepare(self):
        self.reset_base()
        self._hive(self.render(SCRIPTS / "setup.hql", DB=self.db, BASE=self.base, RAW=self.raw))

    def process_batch(self, batch) -> int:
        self.put_batch(batch)
        b = batch.batch_id
        self._hive(self.render(SCRIPTS / "parse_batch.hql", TAG=f"_{b}", DB=self.db, BATCH_ID=b,
                               RAW=self.raw))
        rows = self.cat_rows(f"{self.base}/warehouse/batch_stats/batch_id={b}/*")
        records, malformed = rows[0]
        if int(records) != batch.records:
            raise RuntimeError(f"hive: engine saw {records} records, batch has {batch.records}")
        return int(malformed)

    def run_query(self, query):
        out = f"{self.out}/{query}"
        self._hive(self.render(SCRIPTS / f"{query}.hql", DB=self.db, OUT=out))
        return self.cat_rows(f"{out}/*", right_fields=3 if query == "q2" else None)

    def cleanup(self):
        script = self.work / "drop.hql"
        script.write_text(f"DROP DATABASE IF EXISTS {self.db} CASCADE;\n")
        self.sh(["hive", "-f", script], check=False)
        super().cleanup()

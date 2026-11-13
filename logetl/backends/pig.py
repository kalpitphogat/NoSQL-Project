"""Pig backend: all parsing and aggregation run as Pig Latin scripts (MapReduce mode on YARN)."""
from .. import config
from .base import HadoopBackend

SCRIPTS = config.APP_DIR / "pipelines" / "pig"


class PigBackend(HadoopBackend):
    name = "pig"

    def _pig(self, script):
        self.sh(["pig", "-x", "mapreduce", "-f", script])

    def prepare(self):
        self.reset_base()

    def process_batch(self, batch) -> int:
        raw_dir = self.put_batch(batch)
        b = batch.batch_id
        stats = f"{self.stats}/batch_id={b}"
        script = self.render(SCRIPTS / "parse_batch.pig", TAG=f"_{b}", BATCH_ID=b, RAW=raw_dir,
                             PARSED=f"{self.parsed}/batch_id={b}",
                             MALFORMED=f"{self.malformed}/batch_id={b}", STATS=stats)
        self._pig(script)
        records, malformed = self.cat_rows(f"{stats}/part-*")[0]
        if int(records) != batch.records:
            raise RuntimeError(f"pig: engine saw {records} records, batch has {batch.records}")
        return int(malformed)

    def run_query(self, query):
        out = f"{self.out}/{query}"
        load = (SCRIPTS / "load_parsed.pig").read_text()
        script = self.render(SCRIPTS / f"{query}.pig", LOAD_PARSED=load,
                             PARSED=f"{self.parsed}/*/part-*", OUT=out)
        self._pig(script)
        return self.cat_rows(f"{out}/part-*", right_fields=3 if query == "q2" else None)

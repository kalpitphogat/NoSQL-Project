"""MapReduce backend: all parsing and aggregation run as Hadoop MapReduce jobs (Java)."""
import re

from .. import config, spec
from .base import HadoopBackend


class MapReduceBackend(HadoopBackend):
    name = "mapreduce"

    def _job(self, *args):
        return self.sh(["hadoop", "jar", config.MR_JAR, "logetl.Main",
                        "-D", f"logetl.line.regex={spec.LINE_RE_FULL}",
                        "-D", f"logetl.request.regex={spec.REQ_RE_FULL}",
                        "-D", f"mapreduce.job.reduces={config.MR_REDUCERS}",
                        *args])

    def prepare(self):
        if not config.MR_JAR.exists():
            raise RuntimeError("MapReduce jar missing: run pipelines/mapreduce/build.sh")
        self.reset_base()

    def process_batch(self, batch) -> int:
        raw_dir = self.put_batch(batch)
        with self.stage("parse"):
            out = self._job("parse", raw_dir, f"{self.parsed}/batch_id={batch.batch_id}")
        m = re.search(r"LOGETL_STATS records=(\d+) malformed=(\d+)", out)
        if not m:
            raise RuntimeError("mapreduce: parse job did not report its counters")
        if int(m.group(1)) != batch.records:
            raise RuntimeError(f"mapreduce: engine saw {m.group(1)} records, batch has {batch.records}")
        self.parser_invocations += int(m.group(1))
        return int(m.group(2))

    def run_query(self, query, batch_id=None):
        where = "*" if batch_id is None else f"batch_id={batch_id}"
        tag = "" if batch_id is None else f"_b{batch_id}"
        parsed = f"{self.parsed}/{where}/part-m-*"
        out = f"{self.out}/{query}{tag}"
        if query == "q1":
            self._job("q1", parsed, out)
            return self.cat_rows(f"{out}/part-r-*")
        if query == "q2":
            self._job("q2", parsed, f"{self.out}/q2_stage1{tag}", out)
            return self.cat_rows(f"{out}/part-r-*", right_fields=3)
        self._job("q3", parsed, out)
        return self.cat_rows(f"{out}/part-r-*")

"""Common interface of the four execution backends.

The controller (logetl/runner.py) drives every backend through exactly these calls, in this order:

    prepare()                       create the per-run stores inside the engine
    process_batch(batch) -> int     E + T for one batch: ingest the raw lines, parse them inside the
                                    engine into the structured store; returns the malformed count
    run_query("q1"|"q2"|"q3")       run one analytical query inside the engine over the structured
                                    store; returns the result rows (lists of strings)
    cleanup()                       remove the per-run working data from the engine
"""
import subprocess
from pathlib import Path

from .. import config, spec


class Backend:
    name = "base"

    def __init__(self, run_id: int, log_path: Path):
        self.run_id = run_id
        self.log_path = log_path

    # ---- interface -------------------------------------------------------------------------
    def prepare(self):
        raise NotImplementedError

    def process_batch(self, batch) -> int:
        raise NotImplementedError

    def run_query(self, query: str):
        raise NotImplementedError

    def cleanup(self):
        pass

    # ---- helpers ---------------------------------------------------------------------------
    def log(self, text: str):
        with open(self.log_path, "a") as f:
            f.write(text.rstrip("\n") + "\n")

    def sh(self, cmd, check=True) -> str:
        """Run an external command; stderr goes to the run log, stdout is returned."""
        self.log("$ " + " ".join(str(c) for c in cmd))
        with open(self.log_path, "ab") as logf:
            p = subprocess.run([str(c) for c in cmd], stdout=subprocess.PIPE, stderr=logf)
        out = p.stdout.decode("utf-8", errors="replace")
        if check and p.returncode != 0:
            self.log(out)
            raise RuntimeError(f"{self.name}: command failed (exit {p.returncode}): "
                               f"{' '.join(str(c) for c in cmd[:4])} ... see {self.log_path}")
        return out


class HadoopBackend(Backend):
    """Shared HDFS plumbing for the three Hadoop-based pipelines (file transport only)."""

    def __init__(self, run_id, log_path):
        super().__init__(run_id, log_path)
        self.base = f"{config.HDFS_BASE}/{self.name}/run_{run_id}"
        self.raw = f"{self.base}/raw"
        self.parsed = f"{self.base}/parsed"
        self.malformed = f"{self.base}/malformed"
        self.stats = f"{self.base}/stats"
        self.out = f"{self.base}/out"
        self.work = config.TMP_DIR / f"run_{run_id}" / "scripts"

    def hdfs(self, *args, check=True):
        return self.sh(["hdfs", "dfs", *args], check=check)

    def reset_base(self):
        self.hdfs("-rm", "-r", "-f", "-skipTrash", self.base)
        self.hdfs("-mkdir", "-p", self.raw)
        self.work.mkdir(parents=True, exist_ok=True)

    def put_batch(self, batch) -> str:
        """Copy the raw batch file, unchanged, into HDFS; returns its directory."""
        d = f"{self.raw}/batch_id={batch.batch_id}"
        self.hdfs("-mkdir", "-p", d)
        self.hdfs("-put", str(batch.path), d + "/")
        return d

    def cat_rows(self, pattern, sep="\t", right_fields=None):
        """Read small result files from HDFS as rows.

        right_fields: number of trailing fields; everything before them is one leading field
        (used for resource paths, which could themselves contain the separator)."""
        rows = []
        for line in self.hdfs("-cat", pattern).split("\n"):
            if line == "":
                continue
            rows.append(line.rsplit(sep, right_fields) if right_fields else line.split(sep))
        return rows

    def render(self, template: Path, **params) -> Path:
        """Fill @NAME@ placeholders of a Pig / Hive script template."""
        text = template.read_text()
        params.setdefault("LINE_RE_FULL", spec.sql_escape(spec.LINE_RE_FULL))
        params.setdefault("REQ_RE_FULL", spec.sql_escape(spec.REQ_RE_FULL))
        params.setdefault("LINE_RE_ANCHORED", spec.sql_escape(spec.LINE_RE_ANCHORED))
        params.setdefault("REQ_RE_ANCHORED", spec.sql_escape(spec.REQ_RE_ANCHORED))
        params.setdefault("TOP_N", spec.TOP_N)
        params.setdefault("ERROR_MIN", spec.ERROR_MIN)
        params.setdefault("ERROR_MAX", spec.ERROR_MAX)
        for k, v in params.items():
            text = text.replace(f"@{k}@", str(v))
        self.work.mkdir(parents=True, exist_ok=True)
        tag = params.get("TAG", "")
        out = self.work / f"{template.stem}{tag}{template.suffix}"
        out.write_text(text)
        return out

    def cleanup(self):
        self.hdfs("-rm", "-r", "-f", "-skipTrash", self.base, check=False)

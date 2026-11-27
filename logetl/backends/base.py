"""Common interface of the four execution backends.

The controller (logetl/runner.py) drives every backend through exactly these calls, in this order:

    prepare()                       create the per-run stores inside the engine (cold mode)
    open_snapshot()                 reopen the engine's own persistent parsed snapshot (warm mode)
    process_batch(batch) -> int     E + T for one batch: ingest the raw lines, parse them inside the
                                    engine into the structured store; returns the malformed count
    run_query("q1"|"q2"|"q3", batch_id=None)
                                    run one analytical query inside the engine over the structured
                                    store (all batches, or only the given batch); returns the
                                    result rows (lists of strings)
    publish_snapshot()              mark the parsed store as a complete, reusable snapshot
    delete_snapshot()               remove a snapshot from the engine
    cleanup()                       remove the per-run working data from the engine

A backend built with a snapshot key keeps its parsed store under that key (cold run that saves a
snapshot, or warm run that reuses one); without a key everything is per run and removed at the end.
"""
import subprocess
import time
from contextlib import contextmanager
from pathlib import Path

from .. import config, spec


class Backend:
    name = "base"

    def __init__(self, run_id: int, log_path: Path, snapshot=None):
        self.run_id = run_id
        self.log_path = log_path
        self.snapshot = snapshot            # snapshot key, or None for a plain per-run store
        self.published = False
        self.warm = False                   # True: reusing an existing snapshot, nothing is parsed
        self.seconds = {"transfer": 0.0, "parse": 0.0}
        self.parser_invocations = 0         # records the engine's parser worked through in this run

    # ---- interface -------------------------------------------------------------------------
    def prepare(self):
        raise NotImplementedError

    def process_batch(self, batch) -> int:
        raise NotImplementedError

    def open_snapshot(self):
        raise NotImplementedError

    def base_location(self):
        return self.base

    def run_query(self, query: str, batch_id=None):
        raise NotImplementedError

    def dump_parsed(self):
        """Testing only: every parsed record of the engine's store as a tuple of the nine fields
        (host, timestamp, log_date, log_hour, http_method, resource_path, protocol_version,
        status_code, bytes_transferred), None for a missing method or protocol."""
        raise NotImplementedError

    def publish_snapshot(self):
        raise NotImplementedError

    def delete_snapshot(self):
        raise NotImplementedError

    def cleanup(self):
        pass

    @contextmanager
    def stage(self, name):
        """Adds the time spent in the block to the 'transfer' or 'parse' total of this run."""
        t = time.perf_counter()
        try:
            yield
        finally:
            self.seconds[name] += time.perf_counter() - t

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

    def __init__(self, run_id, log_path, snapshot=None):
        super().__init__(run_id, log_path, snapshot)
        if snapshot:
            self.base = f"{config.HDFS_BASE}/snapshots/{self.name}/{snapshot}"
            self.out = f"{self.base}/out_{run_id}"
        else:
            self.base = f"{config.HDFS_BASE}/{self.name}/run_{run_id}"
            self.out = f"{self.base}/out"
        self.raw = f"{self.base}/raw"
        self.parsed = f"{self.base}/parsed"
        self.malformed = f"{self.base}/malformed"
        self.stats = f"{self.base}/stats"
        self.work = config.TMP_DIR / f"run_{run_id}" / "scripts"

    def hdfs(self, *args, check=True):
        return self.sh(["hdfs", "dfs", *args], check=check)

    def reset_base(self):
        self.hdfs("-rm", "-r", "-f", "-skipTrash", self.base)
        self.hdfs("-mkdir", "-p", self.raw)
        self.work.mkdir(parents=True, exist_ok=True)

    def put_batch(self, batch) -> str:
        """Copy the raw batch pieces, unchanged, into HDFS; returns their directory."""
        d = f"{self.raw}/batch_id={batch.batch_id}"
        self.hdfs("-mkdir", "-p", d)
        with self.stage("transfer"):
            self.hdfs("-put", *[str(p) for p in batch.paths], d + "/")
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

    def dump_parsed(self):
        """Pig, MapReduce and Hive write the same layout: tab separated, resource path last."""
        out = []
        for line in self.hdfs("-cat", self.parsed_glob()).split("\n"):
            if line == "":
                continue
            f = [None if v in ("", "\\N") else v for v in line.split("\t", 8)]
            f[8] = f[8] or ""                                  # an empty path is the empty string
            out.append((f[0], f[1], f[2], int(f[3]), f[4], f[8], f[5], int(f[6]), int(f[7])))
        return out

    def parsed_glob(self):
        return f"{self.parsed}/batch_id=*/part-*"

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

    def open_snapshot(self):
        self.warm = True
        probe = subprocess.run(["hdfs", "dfs", "-test", "-e", f"{self.base}/_COMPLETE"],
                               stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        if probe.returncode != 0:
            raise RuntimeError(f"{self.name}: snapshot {self.snapshot} has no completion marker")
        self.hdfs("-mkdir", "-p", self.out)

    def publish_snapshot(self):
        self.hdfs("-rm", "-r", "-f", "-skipTrash", self.raw, self.out)
        self.hdfs("-touchz", f"{self.base}/_COMPLETE")
        self.published = True

    def delete_snapshot(self):
        self.hdfs("-rm", "-r", "-f", "-skipTrash", self.base, check=False)

    def cleanup(self):
        if not self.snapshot:
            self.hdfs("-rm", "-r", "-f", "-skipTrash", self.base, check=False)
        elif self.warm:
            self.hdfs("-rm", "-r", "-f", "-skipTrash", self.out, check=False)
        elif not self.published:               # a snapshot build that did not finish
            self.delete_snapshot()

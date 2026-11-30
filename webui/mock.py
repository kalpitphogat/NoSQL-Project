"""Offline preview for the LogETL Console: recorded benchmark runs from the repository, replayed.

Nothing here touches Hadoop, MongoDB or PostgreSQL.  The UI shows a "MOCK DATA" banner in this
mode.  Use it only to rehearse clicking through the UI, never in the recorded demo.
"""
import csv
import random
import re
import shutil
import threading
import time
from datetime import datetime, timedelta, timezone

PIPES = ["pig", "mapreduce", "mongodb", "hive"]
TEMPLATE = {"mapreduce": 18, "pig": 19, "hive": 20, "mongodb": 21}      # cold 500000, repeat 1
SPEED = {"mongodb": 0.12, "mapreduce": 0.06, "pig": 0.035, "hive": 0.035}  # fraction of real time


def _num(v):
    if v in ("", None):
        return None
    try:
        return int(v)
    except ValueError:
        try:
            return float(v)
        except ValueError:
            return v


def _tables(text):
    """tabulate psql-style tables of a text report -> {section title: [row dicts]}."""
    out, title, header = {}, None, None
    for line in text.splitlines():
        m = re.match(r"^(?:===|---) (.+?) (?:===|---)$", line.strip())
        if m:
            title, header = m.group(1).split("  (")[0], None
            out[title] = []
            continue
        if not line.startswith("|") or title is None or re.match(r"^\|[-+|]+\|?$", line):
            continue
        cells = [c.strip() for c in line.strip().strip("|").split("|")]
        if header is None:
            header = cells
        else:
            out[title].append(dict(zip(header, (_num(c) for c in cells))))
    return out


class MockData:
    mock = True

    def __init__(self, repo):
        self.repo = repo
        self.lock = threading.Lock()
        self.runs_ = {}
        for r in csv.DictReader(open(repo / "evidence" / "runs_cold_warm_final.csv", encoding="utf-8")):
            row = {k: (v if k in ("git_sha", "parser_version", "input_files", "experiment_id") else _num(v))
                   for k, v in r.items()}
            row["experiment_id"] = row["experiment_id"] or None
            self.runs_[row["run_id"]] = row
        self.qruns = {}
        for r in csv.DictReader(open(repo / "evidence" / "query_runs_cold_warm_final.csv", encoding="utf-8")):
            self.qruns.setdefault(int(r["run_id"]), []).append(
                {"query_name": r["query_name"], "runtime_seconds": float(r["runtime_seconds"]),
                 "row_count": int(r["row_count"]), "started_at": r["started_at"],
                 "finished_at": r["finished_at"]})
        self.tpl = {}
        for p, rid in TEMPLATE.items():
            t = _tables((repo / "sample_outputs" / f"report_{p}_run{rid}.txt").read_text(encoding="utf-8"))
            self.tpl[p] = t

    # -- the same interface as PgData ---------------------------------------------------------
    def ping(self):
        return True, "MOCK DATA: recorded benchmark runs, nothing is executed"

    def runs(self, limit):
        keys = ["run_id", "pipeline_name", "mode", "status", "batch_size", "num_batches", "total_records",
                "malformed_records", "runtime_seconds", "started_at", "finished_at", "experiment_id",
                "repeat_no", "snapshot_id"]
        with self.lock:
            rows = sorted(self.runs_.values(), key=lambda r: -r["run_id"])[:limit]
        return [{k: r.get(k) for k in keys} for r in rows]

    def run(self, rid):
        with self.lock:
            r = self.runs_.get(rid)
        if not r:
            return None
        t = self.tpl[r["pipeline_name"]]
        if r["batch_size"] == 500000 and r["mode"] == "cold":
            batches = [{"batch_id": b["batch_id"], "records_in_batch": b["batch_size (records)"],
                        "malformed_records": b["malformed"], "seconds": b["seconds"],
                        "executed_at": b["executed_at"]} for b in t["Batches of this run"]]
        else:
            n, total, bs = r["num_batches"], r["total_records"], r["batch_size"]
            per = (r.get("parse_seconds") or 0) / max(n, 1) if r["mode"] == "cold" else None
            batches = [{"batch_id": i + 1, "records_in_batch": min(bs, total - i * bs),
                        "malformed_records": 1 if i * bs < 1891715 <= (i + 1) * bs else 0,
                        "seconds": round(per, 2) if per else None, "executed_at": r["finished_at"]}
                       for i in range(n)]
        out = {"run": dict(r, scope="global"), "batches": batches,
               "queries": self.qruns.get(rid) or self.qruns.get(TEMPLATE[r["pipeline_name"]]),
               "q1": [self._strip(x) for x in t["Q1 Daily Traffic Summary"]],
               "q2": [self._strip(x) for x in t["Q2 Top Requested Resources"]],
               "q3": [self._strip(x) for x in t["Q3 Hourly Error Analysis"]],
               "sql": {"note": "MOCK DATA: the real UI shows the SQL it ran against PostgreSQL here"},
               "mock_partial": True}
        return out

    @staticmethod
    def _strip(row):
        return {k: v for k, v in row.items() if k not in ("pipeline", "run_id", "batch_id", "executed_at")}

    def snapshots(self):
        out = []
        for sid, p, built in ((7, "mapreduce", 70), (8, "pig", 74), (9, "hive", 78), (12, "mongodb", 86)):
            r = self.runs_[built]
            out.append({"snapshot_id": sid, "pipeline_name": p, "batch_size": 500000, "status": "complete",
                        "num_batches": 7, "total_records": 3461613, "malformed_records": 1,
                        "built_by_run": built, "created_at": r["started_at"], "completed_at": r["finished_at"]})
        return out

    def latest_cold(self, bs):
        best = {}
        with self.lock:
            for r in self.runs_.values():
                if r["status"] == "success" and r["mode"] == "cold" and r["batch_size"] == bs:
                    if r["run_id"] > best.get(r["pipeline_name"], {}).get("run_id", 0):
                        best[r["pipeline_name"]] = r
        return [{k: best[p][k] for k in ("pipeline_name", "run_id", "runtime_seconds", "total_records",
                                          "malformed_records", "finished_at")} for p in sorted(best)]

    def active(self):
        with self.lock:
            return [{k: r[k] for k in ("run_id", "pipeline_name", "mode", "batch_size", "started_at")}
                    for r in self.runs_.values() if r["status"] == "running"]

    def add_run(self, pipeline, bs, mode):
        with self.lock:
            rid = max(self.runs_) + 1
            src = dict(self.runs_[TEMPLATE[pipeline] if mode == "cold" else
                                  {"mapreduce": 71, "pig": 75, "hive": 79, "mongodb": 87}[pipeline]])
            src["template_runtime"] = src["runtime_seconds"]
            src.update(run_id=rid, status="running", experiment_id="demo" if mode == "warm" else None,
                       repeat_no=None, started_at=datetime.now(timezone.utc).isoformat(), finished_at=None,
                       runtime_seconds=None)
            self.runs_[rid] = src
            return rid, src

    def finish_run(self, rid, runtime):
        with self.lock:
            r = self.runs_[rid]
            r.update(status="success", runtime_seconds=runtime,
                     finished_at=datetime.now(timezone.utc).isoformat())


class MockExecutor:
    def __init__(self, data):
        self.data = data

    def run(self, job):
        try:
            getattr(self, "_" + job.kind)(job)
            job.done(0 if not job.cancel_requested else 130)
        except KeyboardInterrupt:
            rid = job.meta.get("run_id")
            if rid in self.data.runs_:
                self.data.runs_[rid]["status"] = "failed"
            job.add(f"run {rid} FAILED: KeyboardInterrupt" if rid else "interrupted")
            job.done(130)
        except Exception as exc:              # noqa: BLE001
            job.add(f"mock error: {exc}")
            job.done(1)

    def cancel(self, job):
        job.cancel_requested = True

    def _sleep(self, job, s):
        end = time.time() + s
        while time.time() < end:
            if job.cancel_requested:
                raise KeyboardInterrupt
            time.sleep(0.05)

    def _doctor(self, job):
        checks = [("python", "3.11.10"), ("java", "1.8.0_412"), ("hadoop", "hadoop-3.3.6"),
                  ("pig", "pig-0.18.0"), ("hive", "apache-hive-3.1.3-bin"), ("mongod", "7.0.14"),
                  ("postgres", "16.4"), ("port hdfs 19000", "listening"), ("port yarn 18032", "listening"),
                  ("port postgresql 55432", "listening"), ("port mongodb 27717", "listening"),
                  ("data NASA_access_log_Jul95", "205,242,368 bytes"),
                  ("data NASA_access_log_Aug95", "167,813,770 bytes"), ("disk", "412 GB free"),
                  ("python modules", "psycopg2, pymongo, tabulate, pytest, matplotlib")]
        for name, detail in checks:
            self._sleep(job, 0.12)
            job.add(f"OK    {name}: {detail}")
        job.add("")
        job.add("all checks passed")

    def _tests(self, job):
        for i in range(5):
            self._sleep(job, 0.25)
            job.add("." * 54 + f" [{(i + 1) * 20:3d}%]")
        job.add("268 passed in 0.81s")

    def _run(self, job):
        p, bs, mode = job.meta["pipeline"], job.meta["batch_size"], job.meta["mode"]
        total, nb = 3461613, -(-3461613 // bs)
        job.add(f"input: {total} records in 2 file(s), manifest 3f0c9a1e27b4, {nb} batch(es) of up to {bs}")
        rid, src = self.data.add_run(p, bs, mode)
        job.meta["run_id"] = rid
        job.add(f"run {rid}: pipeline={p} mode={mode} batch_size={bs} scope=global  "
                f"(engine log: /home/demo/nosql_et/logs/run_{rid}_{p}.log)")
        sp = SPEED[p]
        t0 = time.time()
        if mode == "cold":
            per = (src.get("parse_seconds") or 30) / nb + (src.get("transfer_seconds") or 7) / nb
            for b in range(1, nb + 1):
                recs = min(bs, total - (b - 1) * bs)
                secs = per * random.uniform(0.97, 1.03)
                self._sleep(job, secs * sp)
                mal = 1 if (b - 1) * bs < 1891715 <= b * bs else 0
                job.add(f"  batch {b}: {recs} records, {mal} malformed, {secs:.1f} s")
        else:
            self._sleep(job, 0.6)
            job.add(f"  snapshot {src['snapshot_id']}: {nb} batches, {total} records, parser not invoked")
        names = {"q1": ("Q1 Daily Traffic Summary", 295), "q2": ("Q2 Top Requested Resources", 20),
                 "q3": ("Q3 Hourly Error Analysis", 1369)}
        qs = {q["query_name"]: q["runtime_seconds"] for q in self.data.qruns.get(src["run_id"], [])} or \
            {q["query_name"]: q["runtime_seconds"] for q in self.data.qruns[TEMPLATE[p]]}
        for q, (name, rows) in names.items():
            self._sleep(job, qs[q] * sp)
            job.add(f"  {name}: {rows} rows, {qs[q]:.1f} s")
        self._sleep(job, 0.3)
        runtime = float(src.get("template_runtime") or 0) or (time.time() - t0)
        self.data.finish_run(rid, runtime)
        job.add(f"run {rid} finished: runtime {runtime:.1f} s, results stored in PostgreSQL")

    def _compare(self, job):
        text = (self.data.repo / "evidence" / "compare_cold_final.txt").read_text(encoding="utf-8")
        block = text.split("##### exit=0")[0].splitlines()[1:]
        for line in block:
            self._sleep(job, 0.02)
            job.add(line)

    def _equivalence(self, job):
        for line in (self.data.repo / "evidence" / "equivalence_cold_final.md").read_text(
                encoding="utf-8").splitlines():
            job.add(line)
        self._sleep(job, 0.4)

    def _snapshots(self, job):
        job.add("+-------------+------------+--------------+----------+-----------+-----------+")
        job.add("| snapshot_id | pipeline   | batch_size   | status   | batches   | built_by  |")
        job.add("|-------------+------------+--------------+----------+-----------+-----------|")
        for s in self.data.snapshots():
            job.add(f"| {s['snapshot_id']:>11} | {s['pipeline_name']:<10} | {s['batch_size']:>12} | "
                    f"{s['status']:<8} | {s['num_batches']:>9} | {s['built_by_run']:>9} |")
        job.add("+-------------+------------+--------------+----------+-----------+-----------+")

    def _html(self, job):
        rid = job.meta["run_id"]
        r = self.data.runs_.get(rid)
        p = r["pipeline_name"] if r else "mongodb"
        src = self.data.repo / "sample_outputs" / f"report_{p}_run{TEMPLATE[p]}.html"
        from server import HERE                      # noqa: E402
        dst = HERE / "_mock_reports" / f"report_run{rid}.html"
        self._sleep(job, 0.5)
        shutil.copyfile(src, dst)
        job.add(f"HTML report written to {dst}")

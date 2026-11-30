"""LogETL Console: a small web UI over the logetl tool, for the live demo.

It runs the same commands as the terminal (python -m logetl ...), streams their output to the
browser, and reads the stored results straight from PostgreSQL (read-only).  Only fixed commands
can be started; every parameter is validated.  Standard library only, plus psycopg2 (already
installed for logetl).

Run it on the machine that runs logetl, from the app folder, after `source conf/env.sh`:

    python ~/nosql_et/webui/server.py                 # http://127.0.0.1:8765
    python ~/nosql_et/webui/server.py --port 8780

The folder is committed in the repository as webui/, so a checkout that contains this commit can
run it in place (python webui/server.py).  An uncommitted copy inside app/ would make the code
version of every new run read "-dirty"; then run the copy next to app/ instead (~/nosql_et/webui).

Offline preview without Hadoop/PostgreSQL (for rehearsing the UI only, clearly marked):

    python webui/server.py --mock            (from the repository root)
"""
import argparse
import getpass
import json
import os
import re
import signal
import socket
import subprocess
import sys
import threading
import time
from datetime import date, datetime
from decimal import Decimal
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlparse

HERE = Path(__file__).resolve().parent
STATIC = HERE / "static"
PIPELINES = ["pig", "mapreduce", "mongodb", "hive"]
QUICK_TESTS = ["tests/test_oracle.py", "tests/test_spec_regex.py", "tests/test_batcher.py",
               "tests/test_checks.py", "tests/test_report_html.py"]
MAX_BATCH = 50_000_000


# ----------------------------------------------------------------------------------------------
# jobs: one command at a time, output kept in memory and streamed to any number of viewers
# ----------------------------------------------------------------------------------------------
class Job:
    def __init__(self, jid, kind, title, argv, meta):
        self.id, self.kind, self.title, self.argv, self.meta = jid, kind, title, argv, meta
        self.lines, self.status, self.exit_code = [], "running", None
        self.started, self.finished = time.time(), None
        self.cond = threading.Condition()
        self.proc = None
        self.cancel_requested = False

    def add(self, line):
        m = re.match(r"^run (\d+): pipeline=", line)
        if m and "run_id" not in self.meta:
            self.meta["run_id"] = int(m.group(1))
        with self.cond:
            self.lines.append(line)
            self.cond.notify_all()

    def done(self, code):
        with self.cond:
            self.exit_code = code
            self.status = "cancelled" if self.cancel_requested else ("succeeded" if code == 0 else "failed")
            self.finished = time.time()
            self.cond.notify_all()

    def public(self):
        return {"id": self.id, "kind": self.kind, "title": self.title, "status": self.status,
                "exit_code": self.exit_code, "started": self.started, "finished": self.finished,
                "command": " ".join(Path(a).name if i == 0 else a for i, a in enumerate(self.argv)), "meta": self.meta, "lines": len(self.lines),
                "now": time.time()}


class Jobs:
    def __init__(self, executor):
        self.executor, self.lock, self.items, self.next_id = executor, threading.Lock(), {}, 1

    def current(self):
        with self.lock:
            return next((j for j in self.items.values() if j.status == "running"), None)

    def start(self, kind, title, argv, meta):
        with self.lock:
            busy = next((j for j in self.items.values() if j.status == "running"), None)
            if busy:
                raise RuntimeError(f"\"{busy.title}\" is still running")
            job = Job(self.next_id, kind, title, argv, meta)
            self.items[job.id] = job
            self.next_id += 1
            for old in sorted(self.items)[:-40]:
                self.items.pop(old, None)
        threading.Thread(target=self.executor.run, args=(job,), daemon=True).start()
        return job

    def get(self, jid):
        with self.lock:
            return self.items.get(jid)


class RealExecutor:
    def __init__(self, app_dir):
        self.app_dir = app_dir

    def run(self, job):
        env = dict(os.environ, PYTHONUNBUFFERED="1")
        try:
            job.proc = subprocess.Popen(job.argv, cwd=str(self.app_dir), env=env, stdin=subprocess.DEVNULL,
                                        stdout=subprocess.PIPE,
                                        stderr=subprocess.STDOUT, text=True, bufsize=1,
                                        errors="replace", start_new_session=True)
        except OSError as exc:
            job.add(f"could not start: {exc}")
            job.done(127)
            return
        for line in job.proc.stdout:
            job.add(line.rstrip("\n"))
        job.done(job.proc.wait())

    @staticmethod
    def cancel(job):
        """Same as Ctrl+C in the terminal: SIGINT to the command's process group."""
        if job.proc and job.proc.poll() is None:
            job.cancel_requested = True
            os.killpg(os.getpgid(job.proc.pid), signal.SIGINT)


# ----------------------------------------------------------------------------------------------
# PostgreSQL (read-only)
# ----------------------------------------------------------------------------------------------
SQL = {
    "runs": """SELECT run_id, pipeline_name, mode, status, batch_size, num_batches, total_records,
                      malformed_records, runtime_seconds, started_at, finished_at, experiment_id,
                      repeat_no, snapshot_id
               FROM runs ORDER BY run_id DESC LIMIT %(limit)s""",
    "run": """SELECT run_id, pipeline_name, mode, scope, status, experiment_id, repeat_no, batch_size,
                     input_files, num_batches, total_records, valid_records, malformed_records,
                     avg_batch_size, parser_invocations, raw_bytes_read, runtime_seconds,
                     setup_seconds, read_seconds, transfer_seconds, parse_seconds, load_seconds,
                     started_at, finished_at, snapshot_id, parser_version, git_sha, error_message
              FROM runs WHERE run_id = %(rid)s""",
    "batches": """SELECT batch_id, records_in_batch, malformed_records, seconds, executed_at
                  FROM batches WHERE run_id = %(rid)s ORDER BY batch_id""",
    "queries": """SELECT query_name, runtime_seconds, row_count, started_at, finished_at
                  FROM query_runs WHERE run_id = %(rid)s ORDER BY query_name""",
    "q1": """SELECT log_date, status_code, request_count, total_bytes
             FROM q1_daily_traffic WHERE run_id = %(rid)s AND scope = 'global'
             ORDER BY log_date, status_code""",
    "q2": """SELECT resource_path, request_count, total_bytes, distinct_host_count
             FROM q2_top_resources WHERE run_id = %(rid)s AND scope = 'global'
             ORDER BY request_count DESC, resource_path""",
    "q3": """SELECT log_date, log_hour, error_request_count, total_request_count, error_rate,
                    distinct_error_hosts
             FROM q3_hourly_errors WHERE run_id = %(rid)s AND scope = 'global'
             ORDER BY log_date, log_hour""",
    "snapshots": """SELECT snapshot_id, pipeline_name, batch_size, status, num_batches, total_records,
                           malformed_records, built_by_run, created_at, completed_at
                    FROM snapshots ORDER BY snapshot_id""",
    "latest_cold": """SELECT DISTINCT ON (pipeline_name) pipeline_name, run_id, runtime_seconds,
                             total_records, malformed_records, finished_at
                      FROM runs WHERE status = 'success' AND mode = 'cold' AND batch_size = %(bs)s
                      ORDER BY pipeline_name, run_id DESC""",
    "active": """SELECT run_id, pipeline_name, mode, batch_size, started_at FROM runs
                 WHERE status = 'running'
                   AND coalesce(started_at, now()) > now() - interval '30 minutes'
                 ORDER BY run_id DESC""",
}


class PgData:
    mock = False

    def __init__(self):
        import psycopg2           # imported here so --mock works without it
        import psycopg2.extras
        self.pg, self.extras = psycopg2, psycopg2.extras
        self.params = dict(host=os.environ.get("ET_PG_HOST", "127.0.0.1"),
                           port=int(os.environ.get("ET_PG_PORT", "55432")),
                           dbname=os.environ.get("ET_PG_DB", "etl_reports"),
                           user=os.environ.get("ET_PG_USER", getpass.getuser()),
                           connect_timeout=5)

    def _q(self, name, **args):
        con = self.pg.connect(**self.params)
        try:
            con.set_session(readonly=True, autocommit=True)
            with con.cursor(cursor_factory=self.extras.RealDictCursor) as cur:
                cur.execute(SQL[name], args)
                return [dict(r) for r in cur.fetchall()]
        finally:
            con.close()

    def ping(self):
        try:
            self._q("active")
            return True, f"PostgreSQL {self.params['host']}:{self.params['port']}/{self.params['dbname']}"
        except Exception as exc:              # noqa: BLE001 - shown in the UI
            return False, str(exc).strip().splitlines()[0]

    def runs(self, limit):
        return self._q("runs", limit=limit)

    def run(self, rid):
        rows = self._q("run", rid=rid)
        if not rows:
            return None
        out = {"run": rows[0], "batches": self._q("batches", rid=rid), "queries": self._q("queries", rid=rid)}
        for q in ("q1", "q2", "q3"):
            out[q] = self._q(q, rid=rid)
        out["sql"] = {k: " ".join(SQL[k].replace("%(rid)s", str(rid)).split())
                      for k in ("run", "batches", "queries", "q1", "q2", "q3")}
        return out

    def snapshots(self):
        return self._q("snapshots")

    def latest_cold(self, bs):
        return self._q("latest_cold", bs=bs)

    def active(self):
        return self._q("active")


# ----------------------------------------------------------------------------------------------
# HTTP
# ----------------------------------------------------------------------------------------------
def jdefault(o):
    if isinstance(o, Decimal):
        return float(o)
    if isinstance(o, (datetime, date)):
        return o.isoformat()
    return str(o)


class App:
    def __init__(self, data, jobs, executor, app_dir, report_dir, python):
        self.data, self.jobs, self.executor = data, jobs, executor
        self.app_dir, self.report_dir, self.python = app_dir, report_dir, python
        self._code = (0, None)

    def code_version(self):
        if self.data.mock:
            return "mock"
        if time.time() - self._code[0] < 30:
            return self._code[1]
        try:
            run = lambda *a: subprocess.run(["git", "-C", str(self.app_dir), *a], capture_output=True,
                                            text=True, timeout=10).stdout.strip()
            sha = run("rev-parse", "--short", "HEAD") or "unknown"
            v = sha + ("-dirty" if run("status", "--porcelain") else "")
        except Exception:                     # noqa: BLE001
            v = "unknown"
        self._code = (time.time(), v)
        return v

    # -- command builders: the only commands the UI can start ----------------------------------
    def build(self, kind, p):
        py, logetl = self.python, [self.python, "-m", "logetl"]
        if kind == "doctor":
            return "Environment check", logetl + ["doctor"], {}
        if kind == "tests":
            return "Quick test suite", [py, "-m", "pytest", *QUICK_TESTS, "-q"], {}
        if kind == "run":
            pipe = p.get("pipeline")
            if pipe not in PIPELINES:
                raise ValueError("unknown pipeline")
            bs = int(p.get("batch_size", 500000))
            if not 0 < bs <= MAX_BATCH:
                raise ValueError("batch size must be between 1 and 50,000,000")
            mode = p.get("mode", "cold")
            argv = logetl + ["run", "--pipeline", pipe, "--batch-size", str(bs)]
            if mode == "warm":
                argv += ["--mode", "warm", "--experiment-id", "demo"]
            elif mode != "cold":
                raise ValueError("mode must be cold or warm")
            return f"{pipe} {mode} run, batch size {bs:,}", argv, {"pipeline": pipe, "batch_size": bs,
                                                                   "mode": mode}
        if kind == "compare":
            ids = p.get("run_ids")
            if ids:
                ids = [int(x) for x in ids]
                if not 2 <= len(ids) <= 4:
                    raise ValueError("give 2 to 4 run ids")
                return "Compare runs " + ", ".join(map(str, ids)), \
                    logetl + ["compare", "--run-ids", *map(str, ids)], {"run_ids": ids}
            bs = int(p.get("batch_size", 500000))
            return f"Compare at batch size {bs:,}", logetl + ["compare", "--batch-size", str(bs)], \
                {"batch_size": bs}
        if kind == "equivalence":
            return "Benchmark equivalence table (cold_final)", \
                [py, "scripts/equivalence_table.py", "--experiment-id", "cold_final"], {}
        if kind == "snapshots":
            return "Snapshot list", logetl + ["snapshot", "list"], {}
        if kind == "html":
            rid = int(p["run_id"])
            path = self.report_dir / f"report_run{rid}.html"
            return f"HTML report of run {rid}", logetl + ["report", "--run-id", str(rid), "--html", str(path)], \
                {"run_id": rid, "url": f"/reports/report_run{rid}.html"}
        raise ValueError("unknown job kind")


def make_handler(app):
    class H(BaseHTTPRequestHandler):
        server_version = "LogETLConsole/1.0"

        def log_message(self, fmt, *args):  # quiet
            pass

        def send_json(self, obj, code=200):
            body = json.dumps(obj, default=jdefault).encode()
            self.send_response(code)
            self.send_header("Content-Type", "application/json")
            self.send_header("Cache-Control", "no-store")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def send_file(self, path, ctype):
            data = path.read_bytes()
            self.send_response(200)
            self.send_header("Content-Type", ctype)
            self.send_header("Cache-Control", "no-store")
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)

        def do_GET(self):
            u = urlparse(self.path)
            q = parse_qs(u.query)
            path = u.path
            try:
                if path == "/favicon.ico":
                    self.send_response(204); self.end_headers(); return
                if path in ("/", "/index.html"):
                    return self.send_file(STATIC / "index.html", "text/html; charset=utf-8")
                m = re.fullmatch(r"/static/(app\.css|app\.js)", path)
                if m:
                    ctype = "text/css" if m.group(1).endswith("css") else "application/javascript"
                    return self.send_file(STATIC / m.group(1), ctype + "; charset=utf-8")
                m = re.fullmatch(r"/reports/(report_run\d+\.html)", path)
                if m:
                    f = app.report_dir / m.group(1)
                    if f.is_file():
                        return self.send_file(f, "text/html; charset=utf-8")
                    return self.send_json({"error": "report not found"}, 404)
                if path == "/api/status":
                    ok, detail = app.data.ping()
                    active = []
                    if ok:
                        try:
                            active = app.data.active()
                        except Exception:     # noqa: BLE001
                            pass
                    cur = app.jobs.current()
                    return self.send_json({"db_ok": ok, "db": detail, "host": socket.gethostname(),
                                           "code_version": app.code_version(), "mock": app.data.mock,
                                           "pipelines": PIPELINES, "active_runs": active,
                                           "job": cur.public() if cur else None,
                                           "now": time.time()})
                if path == "/api/runs":
                    return self.send_json(app.data.runs(min(int(q.get("limit", ["200"])[0]), 1000)))
                m = re.fullmatch(r"/api/runs/(\d+)", path)
                if m:
                    r = app.data.run(int(m.group(1)))
                    return self.send_json(r if r else {"error": "no such run"}, 200 if r else 404)
                if path == "/api/snapshots":
                    return self.send_json(app.data.snapshots())
                if path == "/api/latest-cold":
                    return self.send_json(app.data.latest_cold(int(q.get("batch_size", ["500000"])[0])))
                m = re.fullmatch(r"/api/jobs/(\d+)", path)
                if m:
                    j = app.jobs.get(int(m.group(1)))
                    if not j:
                        return self.send_json({"error": "no such job"}, 404)
                    d = j.public()
                    d["output"] = j.lines
                    return self.send_json(d)
                m = re.fullmatch(r"/api/jobs/(\d+)/events", path)
                if m:
                    return self.stream(int(m.group(1)), int(q.get("from", ["0"])[0]))
                return self.send_json({"error": "not found"}, 404)
            except (BrokenPipeError, ConnectionResetError):
                pass
            except Exception as exc:          # noqa: BLE001
                try:
                    self.send_json({"error": f"{type(exc).__name__}: {exc}"}, 500)
                except Exception:             # noqa: BLE001
                    pass

        def do_POST(self):
            u = urlparse(self.path)
            try:
                n = int(self.headers.get("Content-Length") or 0)
                body = json.loads(self.rfile.read(n) or b"{}") if n else {}
                if u.path == "/api/jobs":
                    title, argv, meta = app.build(body.get("kind"), body.get("params") or {})
                    job = app.jobs.start(body.get("kind"), title, argv, meta)
                    return self.send_json(job.public(), 201)
                m = re.fullmatch(r"/api/jobs/(\d+)/cancel", u.path)
                if m:
                    j = app.jobs.get(int(m.group(1)))
                    if not j:
                        return self.send_json({"error": "no such job"}, 404)
                    app.executor.cancel(j)
                    return self.send_json(j.public())
                return self.send_json({"error": "not found"}, 404)
            except (ValueError, KeyError, TypeError) as exc:
                return self.send_json({"error": str(exc)}, 400)
            except RuntimeError as exc:
                return self.send_json({"error": str(exc)}, 409)

        def stream(self, jid, start):
            job = app.jobs.get(jid)
            if not job:
                return self.send_json({"error": "no such job"}, 404)
            self.send_response(200)
            self.send_header("Content-Type", "text/event-stream")
            self.send_header("Cache-Control", "no-store")
            self.send_header("X-Accel-Buffering", "no")
            self.end_headers()
            i = max(0, start)
            while True:
                with job.cond:
                    if i >= len(job.lines) and job.status == "running":
                        job.cond.wait(timeout=15)
                    new = job.lines[i:]
                    finished = job.status != "running"
                if new:
                    payload = "".join(f"data: {json.dumps({'n': i + k, 'line': ln})}\n\n"
                                      for k, ln in enumerate(new))
                    self.wfile.write(payload.encode())
                    i += len(new)
                elif not finished:
                    self.wfile.write(b": keep-alive\n\n")
                if finished and i >= len(job.lines):
                    self.wfile.write(("event: end\ndata: " + json.dumps(job.public()) + "\n\n").encode())
                    self.wfile.flush()
                    return
                self.wfile.flush()

    return H


def untracked_inside(app_dir):
    """True when this folder sits inside the logetl git checkout without being committed there."""
    try:
        HERE.relative_to(app_dir)
    except ValueError:
        return False
    try:
        out = subprocess.run(["git", "-C", str(app_dir), "status", "--porcelain", "--", str(HERE)],
                             capture_output=True, text=True, timeout=10).stdout
        return bool(out.strip())
    except Exception:                         # noqa: BLE001
        return True


def main(argv=None):
    ap = argparse.ArgumentParser(description="LogETL Console (web UI for the live demo)")
    ap.add_argument("--host", default="127.0.0.1", help="bind address (default 127.0.0.1; use an SSH tunnel)")
    ap.add_argument("--port", type=int, default=8765)
    ap.add_argument("--app", help="the logetl checkout (default: $ET_APP, else the current folder)")
    ap.add_argument("--mock", action="store_true", help="offline preview with recorded data, runs nothing")
    ap.add_argument("--repo", help="with --mock: a checkout of the repository (evidence/ and sample_outputs/)")
    a = ap.parse_args(argv)

    if a.mock:
        sys.path.insert(0, str(HERE))
        from mock import MockData, MockExecutor   # noqa: E402 (same folder)
        repo = Path(a.repo or os.environ.get("ET_APP") or HERE.parent).resolve()
        data = MockData(repo)
        executor = MockExecutor(data)
        app_dir = repo
        report_dir = HERE / "_mock_reports"
    else:
        app_dir = Path(a.app or os.environ.get("ET_APP") or os.getcwd()).resolve()
        if not (app_dir / "logetl" / "__main__.py").is_file():
            sys.exit(f"{app_dir} is not the logetl folder: run from ~/nosql_et/app after "
                     f"`source conf/env.sh`, or pass --app")
        if untracked_inside(app_dir):
            print("warning: this web UI folder is inside the git checkout but not committed there; "
                  "new runs would record a '-dirty' code version. Pull the commit that contains webui/, "
                  "or run a copy next to app/, e.g. ~/nosql_et/webui", file=sys.stderr)
        data = PgData()
        executor = RealExecutor(app_dir)
        home = Path(os.environ.get("ET_HOME", app_dir.parent))
        report_dir = home / "tmp" / "webui_reports"
    report_dir.mkdir(parents=True, exist_ok=True)
    app = App(data, Jobs(executor), executor, app_dir, report_dir, sys.executable)
    srv = ThreadingHTTPServer((a.host, a.port), make_handler(app))
    srv.daemon_threads = True
    print(f"LogETL Console on http://{a.host}:{a.port}  (app: {app_dir}{', MOCK DATA' if a.mock else ''})")
    print("from your laptop:  ssh -N -L {0}:127.0.0.1:{0} <user>@<server>   then open http://localhost:{0}"
          .format(a.port))
    try:
        srv.serve_forever()
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()

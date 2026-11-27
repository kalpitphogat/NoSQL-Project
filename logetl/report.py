"""Reporting module: reads ONLY the relational database and displays results + execution metadata.

It is separate from the ETL run; the time it takes is not part of any measured runtime.
"""
import html
import json
from decimal import Decimal

from tabulate import tabulate

from . import db, spec

ORDER = {
    "q1": "log_date, status_code",
    "q2": 'request_count DESC, resource_path COLLATE "C"',
    "q3": "log_date, log_hour",
}


def _fetch(cur, sql, args=()):
    cur.execute(sql, args)
    return cur.fetchall()


def latest_run(cur, pipeline=None):
    sql = "SELECT max(run_id) FROM runs WHERE status='success'"
    rows = _fetch(cur, sql + (" AND pipeline_name=%s" if pipeline else ""), (pipeline,) if pipeline else ())
    return rows[0][0]


def list_runs():
    with db.connect() as con, con.cursor() as cur:
        rows = _fetch(cur, "SELECT run_id, pipeline_name, mode, status, batch_size, num_batches, "
                           "total_records, malformed_records, avg_batch_size, runtime_seconds, "
                           "experiment_id, to_char(started_at, 'YYYY-MM-DD HH24:MI:SS') "
                           "FROM runs ORDER BY run_id")
    print(tabulate(rows, headers=["run_id", "pipeline", "mode", "status", "batch_size", "batches",
                                  "records", "malformed", "avg_batch_size", "runtime_s", "experiment",
                                  "started_at"], tablefmt="psql", floatfmt=".2f"))


def _section(heading, headers, rows, floatfmt="g", before=None, after=None, html_only=False):
    return {"heading": heading, "headers": headers, "rows": rows, "floatfmt": floatfmt,
            "before": before, "after": after, "html_only": html_only}


def _load(cur, run_id, limit, queries, scope):
    """Reads one run from the database; returns the sections that both the text and the HTML
    report are drawn from."""
    run = _fetch(cur, "SELECT pipeline_name, status, batch_size, num_batches, total_records, "
                      "malformed_records, avg_batch_size, runtime_seconds, started_at, finished_at, "
                      "input_files, mode, scope, experiment_id, repeat_no, snapshot_id, git_sha, "
                      "parser_version, valid_records, parser_invocations, setup_seconds, "
                      "read_seconds, transfer_seconds, parse_seconds, load_seconds, environment "
                      "FROM runs WHERE run_id=%s", (run_id,))
    if not run:
        return None
    (pipe, status, bsize, nb, total, bad, avg, runtime, started, finished, inputs, mode, rscope,
     exp, rep, snap, sha, pver, valid, calls, setup, rd, tr, pa, ld, env) = run[0]
    sections = [_section(f"=== EXECUTION METADATA  (run {run_id}) ===", [], [
        ["Selected pipeline", pipe], ["Run ID", run_id], ["Status", status],
        ["Mode", mode + (f" (snapshot {snap}, parser not invoked)" if mode == "warm" else "")],
        ["Experiment / repeat", f"{exp or '-'} / {rep if rep is not None else '-'}"],
        ["Input files", ", ".join(p.strip().rsplit("/", 1)[-1] for p in inputs.split(","))],
        ["Batch size (records per batch)", bsize],
        ["Number of non-empty batches", nb],
        ["Batch IDs", f"1 .. {nb}" if nb else "-"],
        ["Total records processed", total],
        ["Valid records / malformed records", f"{valid} / {bad}  (malformed are counted, not dropped)"],
        ["Average batch size (total records / batches)", f"{avg:.2f}" if avg is not None else "-"],
        ["Result scope", rscope],
        ["Records through the parser in this run", calls],
        ["Runtime (start of reading input -> results in PostgreSQL)",
         f"{runtime:.2f} s" if runtime is not None else "-"],
        ["  read+batch / transfer / parse (engine) / PG load",
         " / ".join("-" if v is None else f"{v:.2f}" for v in (rd, tr, pa, ld)) + " s"],
        ["Setup before the timer (not in runtime)", f"{setup:.2f} s" if setup is not None else "-"],
        ["Started at", started], ["Finished at", finished],
        ["Code version / parser version", f"{sha} / {pver}"],
    ])]
    if env:
        sections.append(_section("Environment", ["item", "value"],
                                 [[k, json.dumps(v) if isinstance(v, (dict, list)) else v]
                                  for k, v in sorted(env.items())], html_only=True))
    if status != "success":
        return sections

    sections.append(_section("--- Queries of this run ---", [
        "query", "pipeline", "query_runtime_s", "rows", "batch_id (last)", "batch_size",
        "avg_batch_size"], _fetch(cur, """
        SELECT q.query_name, q.pipeline_name, q.runtime_seconds, q.row_count,
               (SELECT max(batch_id) FROM batches b WHERE b.run_id = q.run_id), r.batch_size,
               r.avg_batch_size
        FROM query_runs q JOIN runs r USING (run_id) WHERE q.run_id=%s ORDER BY q.query_name""",
                                  (run_id,)), floatfmt=".2f"))

    batches = _fetch(cur, "SELECT batch_id, records_in_batch, malformed_records, seconds, "
                          "to_char(executed_at, 'YYYY-MM-DD HH24:MI:SS') FROM batches "
                          "WHERE run_id=%s ORDER BY batch_id", (run_id,))
    shown = batches if limit is None or len(batches) <= limit else batches[:limit]
    sections.append(_section(
        "--- Batches of this run ---",
        ["batch_id", "batch_size (records)", "malformed", "seconds", "executed_at"], shown,
        floatfmt=".2f",
        before=("(warm run: batch rows come from the snapshot, seconds are empty because no batch "
                "was parsed)") if mode == "warm" else None,
        after=f"... {len(batches) - len(shown)} more batches (use --full)"
        if len(shown) < len(batches) else None))

    for q in (queries or spec.QUERIES):
        title, cols = spec.QUERIES[q]
        table = db.RESULT_TABLES[q][0]
        n = _fetch(cur, f"SELECT count(*) FROM {table} WHERE run_id=%s AND scope=%s",
                   (run_id, scope))[0][0]
        lim = "" if limit is None or q == "q2" else f" LIMIT {int(limit)}"
        rows = _fetch(cur, f"SELECT pipeline_name, run_id, batch_id, "
                           f"to_char(executed_at, 'YYYY-MM-DD HH24:MI:SS'), {', '.join(cols)} "
                           f"FROM {table} WHERE run_id=%s AND scope=%s ORDER BY batch_id, {ORDER[q]}{lim}",
                     (run_id, scope))
        sections.append(_section(
            f"=== {title}  ({n} rows, scope {scope}) ===",
            ["pipeline", "run_id", "batch_id", "executed_at"] + cols, rows,
            after=f"... {n - len(rows)} more rows (use --full)" if len(rows) < n else None))
    return sections


def _text(sections):
    for s in sections:
        if s["html_only"]:
            continue
        print("\n" + s["heading"])
        if s["before"]:
            print(s["before"])
        print(tabulate(s["rows"], headers=s["headers"], tablefmt="psql", floatfmt=s["floatfmt"]))
        if s["after"]:
            print(s["after"])


CSS = """body{font-family:Arial,Helvetica,sans-serif;margin:24px;color:#222}
h1{font-size:22px}h2{font-size:17px;margin-top:28px;border-bottom:1px solid #ccc}
table{border-collapse:collapse;font-size:13px}th,td{border:1px solid #bbb;padding:3px 8px;text-align:left}
th{background:#eee}tr:nth-child(even) td{background:#f8f8f8}p.note{color:#666;font-size:13px}"""


def _fmt(v, floatfmt):
    if isinstance(v, (float, Decimal)) and floatfmt == ".2f":
        return f"{v:.2f}"
    return "" if v is None else str(v)


def to_html(sections, title):
    """One self-contained page (inline CSS, no scripts) with the same tables as the text report."""
    out = ["<!DOCTYPE html>", '<html lang="en"><head><meta charset="utf-8">',
           f"<title>{html.escape(title)}</title>", f"<style>{CSS}</style></head><body>",
           f"<h1>{html.escape(title)}</h1>"]
    for s in sections:
        out.append(f"<h2>{html.escape(s['heading'].strip('=- '))}</h2>")
        if s["before"]:
            out.append(f"<p class=\"note\">{html.escape(s['before'])}</p>")
        out.append("<table>")
        if s["headers"]:
            out.append("<tr>" + "".join(f"<th>{html.escape(str(h))}</th>" for h in s["headers"]) + "</tr>")
        for row in s["rows"]:
            out.append("<tr>" + "".join(f"<td>{html.escape(_fmt(v, s['floatfmt']))}</td>"
                                        for v in row) + "</tr>")
        out.append("</table>")
        if s["after"]:
            out.append(f"<p class=\"note\">{html.escape(s['after'])}</p>")
    out.append("</body></html>")
    return "\n".join(out) + "\n"


def show(run_id=None, pipeline=None, limit=15, queries=None, scope="global", html_path=None):
    with db.connect() as con, con.cursor() as cur:
        run_id = run_id or latest_run(cur, pipeline)
        if run_id is None:
            print("no successful run found")
            return
        sections = _load(cur, run_id, limit, queries, scope)
    if sections is None:
        print(f"run {run_id} does not exist")
        return
    _text(sections)
    if html_path:
        with open(html_path, "w", encoding="utf-8") as f:
            f.write(to_html(sections, f"ETL report - run {run_id}"))
        print(f"\nHTML report written to {html_path}")

"""Command-line interface of the tool.

    python -m logetl                      interactive menu (pipeline selection)
    python -m logetl run --pipeline hive [--batch-size N] [--input FILE ...] [--keep]
                         [--mode cold|warm] [--scope global|both] [--save-snapshot] [--refresh]
                         [--experiment-id ID] [--repeat-no N] [--dry-run]
    python -m logetl report [--run-id N | --pipeline P] [--full] [--query q1|q2|q3] [--scope batch]
                         [--html PATH]
    python -m logetl runs                 list all runs
    python -m logetl compare (--run-ids A B C D | --experiment-id ID [--repeat-no N] | --batch-size N)
    python -m logetl snapshot list | delete ID
    python -m logetl recover              close runs whose results were committed but not finished
    python -m logetl init-db              create the PostgreSQL schema
    python -m logetl doctor               read-only check of binaries, services, data, disk, python modules
"""
import argparse
import sys

from tabulate import tabulate

from . import config, db, doctor, report, runner
from .compare import compare


def menu():
    print("\n==============================================================")
    print(" Multi-Pipeline ETL and Reporting Tool - NASA HTTP log analytics")
    print("==============================================================")
    while True:
        print("\nSelect the execution pipeline:")
        for i, p in enumerate(config.PIPELINES, 1):
            print(f"  {i}) {p}")
        print("  r) report of a stored run     l) list runs     c) compare pipelines     q) quit")
        choice = input("> ").strip().lower()
        if choice == "q":
            return
        if choice == "l":
            report.list_runs()
        elif choice == "c":
            size = input(f"batch size to compare [{config.DEFAULT_BATCH_SIZE}]: ").strip()
            compare(batch_size=int(size) if size else config.DEFAULT_BATCH_SIZE)
        elif choice == "r":
            rid = input("run id (empty = latest successful run): ").strip()
            report.show(run_id=int(rid) if rid else None)
        elif choice in ("1", "2", "3", "4") or choice in config.PIPELINES:
            pipeline = config.PIPELINES[int(choice) - 1] if choice.isdigit() else choice
            size = input(f"batch size in records [{config.DEFAULT_BATCH_SIZE}]: ").strip()
            try:
                run_id = runner.run(pipeline, int(size) if size else config.DEFAULT_BATCH_SIZE)
            except (ValueError, RuntimeError) as exc:
                print(f"error: {exc}")
                continue
            if input("show the report of this run now? [Y/n] ").strip().lower() != "n":
                report.show(run_id=run_id)
        else:
            print("unknown choice")


def main(argv=None):
    ap = argparse.ArgumentParser(prog="logetl", description=__doc__,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = ap.add_subparsers(dest="cmd")
    r = sub.add_parser("run", help="execute the complete ETL flow with one pipeline")
    r.add_argument("--pipeline", "-p", required=True, choices=config.PIPELINES)
    r.add_argument("--batch-size", "-b", type=int, default=config.DEFAULT_BATCH_SIZE)
    r.add_argument("--input", "-i", nargs="+", help="raw log files (default: NASA Jul95 + Aug95)")
    r.add_argument("--keep", action="store_true", help="keep the working data inside the engine")
    r.add_argument("--mode", choices=["cold", "warm"], default="cold",
                   help="cold: full ETL from the raw files; warm: reuse the engine's snapshot")
    r.add_argument("--scope", choices=["global", "both"], default="global",
                   help="both: also store the Q1-Q3 results of every single batch")
    r.add_argument("--save-snapshot", action="store_true",
                   help="keep the parsed data inside the engine as a snapshot for warm runs")
    r.add_argument("--refresh", action="store_true", help="rebuild an existing snapshot")
    r.add_argument("--experiment-id", help="label that groups the runs of one experiment")
    r.add_argument("--repeat-no", type=int, help="repeat number inside the experiment")
    r.add_argument("--dry-run", action="store_true", help="check the arguments and the input, run nothing")
    r.add_argument("--report", action="store_true", help="show the report after the run")
    p = sub.add_parser("report", help="display stored results and execution metadata")
    p.add_argument("--run-id", type=int)
    p.add_argument("--pipeline", "-p", choices=config.PIPELINES)
    p.add_argument("--query", "-q", choices=["q1", "q2", "q3"], action="append")
    p.add_argument("--full", action="store_true", help="print every row")
    p.add_argument("--scope", choices=["global", "batch"], default="global")
    p.add_argument("--html", metavar="PATH", help="also write the report as one self-contained HTML page")
    sub.add_parser("runs", help="list all runs")
    c = sub.add_parser("compare", help="compare the pipelines (runtime + result equivalence)")
    c.add_argument("--batch-size", "-b", type=int)
    c.add_argument("--run-ids", type=int, nargs="+")
    c.add_argument("--experiment-id")
    c.add_argument("--repeat-no", type=int)
    c.add_argument("--pipelines", nargs="+", choices=config.PIPELINES,
                   help="pipelines that must be present (default: all four)")
    sn = sub.add_parser("snapshot", help="list or delete the engines' parsed snapshots")
    sn.add_argument("action", choices=["list", "delete"])
    sn.add_argument("snapshot_id", nargs="?", type=int)
    sub.add_parser("recover", help="close runs left in status 'loaded' by a crash")
    sub.add_parser("init-db", help="create the PostgreSQL schema")
    sub.add_parser("doctor", help="check binaries, services, data files, disk and python modules (read-only)")
    a = ap.parse_args(argv)

    try:
        return dispatch(a)
    except ValueError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 2
    except RuntimeError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 1


def dispatch(a):
    if a.cmd is None:
        menu()
    elif a.cmd == "run":
        run_id = runner.run(a.pipeline, a.batch_size, a.input, keep=a.keep, mode=a.mode,
                            scope=a.scope, experiment_id=a.experiment_id, repeat_no=a.repeat_no,
                            save_snapshot=a.save_snapshot, refresh=a.refresh, dry_run=a.dry_run)
        if a.report and run_id:
            report.show(run_id=run_id)
    elif a.cmd == "report":
        report.show(run_id=a.run_id, pipeline=a.pipeline, limit=None if a.full else 15,
                    queries=a.query, scope=a.scope, html_path=a.html)
    elif a.cmd == "runs":
        report.list_runs()
    elif a.cmd == "compare":
        return 0 if compare(a.run_ids, a.experiment_id, a.repeat_no, a.batch_size, a.pipelines) else 1
    elif a.cmd == "snapshot":
        if a.action == "list":
            print(tabulate(db.list_snapshots(), headers=["id", "pipeline", "key", "status", "batch_size",
                                                         "records", "batches", "parser", "manifest",
                                                         "location", "completed"], tablefmt="psql"))
        else:
            if a.snapshot_id is None:
                raise ValueError("snapshot delete needs the snapshot id")
            runner.delete_snapshot(a.snapshot_id)
    elif a.cmd == "recover":
        ids = db.recover()
        print(f"closed {len(ids)} interrupted run(s): {ids}")
    elif a.cmd == "doctor":
        return doctor.run()
    elif a.cmd == "init-db":
        db.init_schema()
        print("schema ready")
    return 0


if __name__ == "__main__":
    sys.exit(main())

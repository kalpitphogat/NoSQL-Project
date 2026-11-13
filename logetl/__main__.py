"""Command-line interface of the tool.

    python -m logetl                      interactive menu (pipeline selection)
    python -m logetl run --pipeline hive [--batch-size N] [--input FILE ...] [--keep]
    python -m logetl report [--run-id N | --pipeline P] [--full] [--query q1|q2|q3]
    python -m logetl runs                 list all runs
    python -m logetl compare [--batch-size N]
    python -m logetl init-db              create the PostgreSQL schema
"""
import argparse
import sys

from . import config, db, report, runner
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
            compare()
        elif choice == "r":
            rid = input("run id (empty = latest successful run): ").strip()
            report.show(run_id=int(rid) if rid else None)
        elif choice in ("1", "2", "3", "4") or choice in config.PIPELINES:
            pipeline = config.PIPELINES[int(choice) - 1] if choice.isdigit() else choice
            size = input(f"batch size in records [{config.DEFAULT_BATCH_SIZE}]: ").strip()
            run_id = runner.run(pipeline, int(size) if size else config.DEFAULT_BATCH_SIZE)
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
    r.add_argument("--report", action="store_true", help="show the report after the run")
    p = sub.add_parser("report", help="display stored results and execution metadata")
    p.add_argument("--run-id", type=int)
    p.add_argument("--pipeline", "-p", choices=config.PIPELINES)
    p.add_argument("--query", "-q", choices=["q1", "q2", "q3"], action="append")
    p.add_argument("--full", action="store_true", help="print every row")
    sub.add_parser("runs", help="list all runs")
    c = sub.add_parser("compare", help="compare the pipelines (runtime + result equivalence)")
    c.add_argument("--batch-size", "-b", type=int)
    sub.add_parser("init-db", help="create the PostgreSQL schema")
    a = ap.parse_args(argv)

    if a.cmd is None:
        menu()
    elif a.cmd == "run":
        run_id = runner.run(a.pipeline, a.batch_size, a.input, keep=a.keep)
        if a.report:
            report.show(run_id=run_id)
    elif a.cmd == "report":
        report.show(run_id=a.run_id, pipeline=a.pipeline, limit=None if a.full else 15, queries=a.query)
    elif a.cmd == "runs":
        report.list_runs()
    elif a.cmd == "compare":
        sys.exit(0 if compare(a.batch_size) else 1)
    elif a.cmd == "init-db":
        db.init_schema()
        print("schema ready")


if __name__ == "__main__":
    main()

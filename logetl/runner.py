"""The controller: one ETL run = batches -> engine parse -> engine queries -> PostgreSQL load.

The flow is identical for every pipeline; only the Backend object differs.

Modes
  cold  full ETL from the raw files (default; this is what the benchmarks compare)
  warm  reopen the engine's own parsed snapshot (built by an earlier cold run with --save-snapshot)
        and run the queries only; the parser is not invoked

Timing boundary (runs.runtime_seconds): starts when the tool reads its first input record (cold) or
opens the snapshot data (warm) and stops when the PostgreSQL transaction that holds the results is
committed.  Hashing the input files, the empty-store setup of the engine, snapshot publishing and
the engine cleanup are outside it; setup is stored separately as runs.setup_seconds.
"""
import shutil
import time
from datetime import datetime, timezone

from . import checks, config, db, envinfo, spec
from .backends import get_backend
from .batcher import file_manifest, iter_batches


def now():
    return datetime.now(timezone.utc)


def validate(pipeline, batch_size, inputs, mode, scope):
    """Argument checks that run before anything is created in an engine or in PostgreSQL."""
    if pipeline not in config.PIPELINES:
        raise ValueError(f"unknown pipeline: {pipeline}")
    if not isinstance(batch_size, int) or batch_size <= 0:
        raise ValueError(f"batch size must be a positive whole number of records, got {batch_size!r}")
    if mode not in ("cold", "warm"):
        raise ValueError(f"unknown mode: {mode}")
    if scope not in ("global", "both"):
        raise ValueError(f"unknown scope: {scope}")
    for name in inputs:
        try:
            open(name, "rb").close()
        except OSError as exc:
            raise ValueError(f"cannot read input file {name}: {exc.strerror}")


def run(pipeline, batch_size=config.DEFAULT_BATCH_SIZE, inputs=None, keep=False, say=print,
        mode="cold", scope="global", experiment_id=None, repeat_no=None, save_snapshot=False,
        refresh=False, dry_run=False):
    inputs = inputs or config.DEFAULT_INPUTS
    validate(pipeline, batch_size, inputs, mode, scope)
    if mode == "warm" and (save_snapshot or refresh):
        raise ValueError("--save-snapshot and --refresh belong to cold runs")
    db.init_schema()

    files = file_manifest(inputs)                           # hashing happens before the timer
    manifest_id, msha = db.upsert_manifest(files)
    total_in = sum(f["records"] for f in files)
    key = db.snapshot_key(pipeline, msha, spec.fingerprint(), batch_size)
    snap = db.find_snapshot(pipeline, key)
    if mode == "warm" and (snap is None or snap["status"] != "complete"):
        raise RuntimeError(f"no complete {pipeline} snapshot for this input and batch size "
                           f"{batch_size}; run once with --save-snapshot first")
    if save_snapshot and snap is not None and not refresh and snap["status"] == "complete":
        raise RuntimeError(f"{pipeline} snapshot {snap['snapshot_id']} already exists; "
                           f"use --refresh to rebuild it")
    say(f"input: {total_in} records in {len(files)} file(s), manifest {msha[:12]}, "
        f"{-(-total_in // batch_size)} batch(es) of up to {batch_size}")
    if dry_run:
        say(f"dry run: {pipeline} {mode} scope={scope} snapshot key {key}: nothing was started")
        return None

    use_snapshot = key if (mode == "warm" or save_snapshot) else None
    config.LOG_DIR.mkdir(parents=True, exist_ok=True)
    run_id = db.create_run(pipeline, batch_size, inputs, mode=mode, scope=scope,
                           experiment_id=experiment_id, repeat_no=repeat_no, manifest_id=manifest_id,
                           parser_version=spec.PARSER_VERSION, git_sha=envinfo.git_sha(),
                           environment=envinfo.collect(),
                           snapshot_id=snap["snapshot_id"] if mode == "warm" else None)
    log_path = config.LOG_DIR / f"run_{run_id}_{pipeline}.log"
    stage_dir = config.TMP_DIR / f"run_{run_id}"
    backend = get_backend(pipeline, run_id, log_path, use_snapshot)
    say(f"run {run_id}: pipeline={pipeline} mode={mode} batch_size={batch_size} scope={scope}"
        f"  (engine log: {log_path})")

    snapshot_id = None
    try:
        # ---- setup: empty stores / snapshot check; timed on its own, not part of the runtime ----
        ts = time.perf_counter()
        if mode == "warm":
            backend.open_snapshot()
        else:
            if save_snapshot and snap is not None:                  # refresh or unfinished build
                backend.delete_snapshot()
                db.delete_snapshot_row(snap["snapshot_id"])
            backend.prepare()
            if save_snapshot:
                snapshot_id = db.begin_snapshot(pipeline, key, manifest_id, spec.PARSER_VERSION,
                                                batch_size, backend.base_location(), run_id)
                db.set_snapshot(run_id, snapshot_id)
        setup_seconds = round(time.perf_counter() - ts, 3)

        # ---- runtime clock starts: from here the tool reads its input -------------------------
        started_at, t0 = now(), time.perf_counter()
        db.mark_started(run_id, started_at, setup_seconds)

        batch_stats, pieces, read_seconds, raw_bytes = [], [], 0.0, 0
        if mode == "cold":
            it = iter_batches(inputs, batch_size, stage_dir)
            while True:
                tr = time.perf_counter()
                batch = next(it, None)
                read_seconds += time.perf_counter() - tr
                if batch is None:
                    break
                tb = time.perf_counter()
                malformed = backend.process_batch(batch)
                secs = round(time.perf_counter() - tb, 3)
                batch_stats.append((batch.batch_id, batch.records, malformed, secs, now()))
                for n, p in enumerate(batch.pieces, 1):
                    pieces.append((batch.batch_id, n, p.source, p.first_line, p.last_line,
                                   p.records, p.nbytes, p.unterminated))
                    raw_bytes += p.nbytes
                for p in batch.paths:
                    p.unlink()
                say(f"  batch {batch.batch_id}: {batch.records} records, {malformed} malformed, "
                    f"{secs:.1f} s")
            if not batch_stats:
                raise RuntimeError("the input contains no records")
            if sum(b[1] for b in batch_stats) != total_in:
                raise RuntimeError("the batches do not add up to the number of input records")
        else:
            batch_stats = [(b[0], b[1], b[2], None, now()) for b in snap["batch_stats"]]
            say(f"  snapshot {snap['snapshot_id']}: {len(batch_stats)} batches, "
                f"{snap['total_records']} records, parser not invoked")

        results, query_stats = {}, {}
        for q in spec.QUERIES:
            qs, tq = now(), time.perf_counter()
            results[q] = backend.run_query(q)
            secs = round(time.perf_counter() - tq, 3)
            query_stats[q] = (secs, qs, now())
            say(f"  {spec.QUERIES[q][0]}: {len(results[q])} rows, {secs:.1f} s")

        batch_results = {}
        if scope == "both":
            for b in batch_stats:
                batch_results[b[0]] = {q: backend.run_query(q, b[0]) for q in spec.QUERIES}
            say(f"  per-batch results for {len(batch_results)} batches")

        valid = sum(b[1] - b[2] for b in batch_stats)
        checks.conservation(results, valid)
        for b in batch_stats:
            if b[0] in batch_results:
                checks.conservation(batch_results[b[0]], b[1] - b[2], f"batch {b[0]}")

        tl = time.perf_counter()
        timings = {"read": round(read_seconds, 3), "transfer": round(backend.seconds["transfer"], 3),
                   "parse": round(backend.seconds["parse"], 3)}
        counters = {"parser_invocations": backend.parser_invocations, "raw_bytes_read": raw_bytes}
        db.load_results(run_id, pipeline, batch_stats, pieces, query_stats, results, batch_results,
                        now(), timings, counters)
        # ---- runtime clock stops: the results are committed in PostgreSQL ----------------------
        t1 = time.perf_counter()
        runtime = round(t1 - t0, 3)
        db.mark_finished(run_id, now(), runtime, round(t1 - tl, 3))
        say(f"run {run_id} finished: runtime {runtime:.1f} s, results stored in PostgreSQL")

        if save_snapshot:                                           # outside the timer
            backend.publish_snapshot()
            db.complete_snapshot(snapshot_id, batch_stats)
            say(f"snapshot {snapshot_id} saved ({pipeline}, key {key})")
    except BaseException as exc:
        db.mark_failed(run_id, f"{type(exc).__name__}: {exc}")
        say(f"run {run_id} FAILED: {exc}")
        raise
    finally:
        if not keep:
            try:
                backend.cleanup()
            except Exception as exc:          # cleanup problems must not hide the run result
                say(f"  (cleanup warning: {exc})")
        shutil.rmtree(stage_dir, ignore_errors=True)
    return run_id


def delete_snapshot(snapshot_id, say=print):
    """Removes a snapshot from its engine and from the catalog."""
    row = db.get_snapshot(snapshot_id)
    if row is None:
        raise ValueError(f"no snapshot with id {snapshot_id}")
    pipeline, key, _ = row
    get_backend(pipeline, 0, config.LOG_DIR / "snapshot_delete.log", key).delete_snapshot()
    db.delete_snapshot_row(snapshot_id)
    say(f"snapshot {snapshot_id} ({pipeline}) deleted")

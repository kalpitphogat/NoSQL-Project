"""The controller: one ETL run = batches -> engine parse -> engine queries -> PostgreSQL load.

The flow is identical for every pipeline; only the Backend object differs.
"""
import shutil
import time
from datetime import datetime, timezone

from . import config, db, spec
from .backends import get_backend
from .batcher import iter_batches


def now():
    return datetime.now(timezone.utc)


def run(pipeline, batch_size=config.DEFAULT_BATCH_SIZE, inputs=None, keep=False, say=print):
    inputs = inputs or config.DEFAULT_INPUTS
    db.init_schema()
    run_id = db.create_run(pipeline, batch_size, inputs)
    config.LOG_DIR.mkdir(parents=True, exist_ok=True)
    log_path = config.LOG_DIR / f"run_{run_id}_{pipeline}.log"
    stage_dir = config.TMP_DIR / f"run_{run_id}"
    backend = get_backend(pipeline, run_id, log_path)
    say(f"run {run_id}: pipeline={pipeline} batch_size={batch_size}  (engine log: {log_path})")

    try:
        # ---- runtime clock starts: from here the tool reads the input files ------------------
        started_at, t0 = now(), time.perf_counter()
        db.mark_started(run_id, started_at)
        backend.prepare()

        batch_stats = []
        for batch in iter_batches(inputs, batch_size, stage_dir):
            tb = time.perf_counter()
            malformed = backend.process_batch(batch)
            secs = round(time.perf_counter() - tb, 3)
            batch_stats.append((batch.batch_id, batch.records, malformed, secs, now()))
            batch.path.unlink()
            say(f"  batch {batch.batch_id}: {batch.records} records, {malformed} malformed, {secs:.1f} s")
        if not batch_stats:
            raise RuntimeError("the input contains no records")

        results, query_stats = {}, {}
        for q in spec.QUERIES:
            tq = time.perf_counter()
            results[q] = backend.run_query(q)
            query_stats[q] = round(time.perf_counter() - tq, 3)
            say(f"  {spec.QUERIES[q][0]}: {len(results[q])} rows, {query_stats[q]:.1f} s")

        db.load_results(run_id, pipeline, batch_stats, query_stats, results, now())
        # ---- runtime clock stops: the aggregated results are committed in PostgreSQL ---------
        runtime = round(time.perf_counter() - t0, 3)
        db.mark_finished(run_id, now(), runtime)
        say(f"run {run_id} finished: runtime {runtime:.1f} s, results stored in PostgreSQL")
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

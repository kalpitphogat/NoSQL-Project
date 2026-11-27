#!/bin/bash
# Full benchmark matrix as used for the report.
#   usage: scripts/run_matrix.sh [repeats] [cold_experiment_id] [warm_experiment_id]
# Cold phase: every repeat runs the four pipelines at every batch size, one run after another; the
# engine order rotates with the repeat and the batch size.  Each (repeat, batch size) group ends with
# compare --experiment-id.  Warm phase: per pipeline one cold run at 500000 that saves the snapshot
# (--refresh rebuilds an existing one), then <repeats> warm runs on it.
# Run logs go to logs/; the script stops when less than 30 GB of disk is free.
source "$(dirname "${BASH_SOURCE[0]}")/../conf/env.sh"
cd "$ET_APP" || exit 1
mkdir -p logs

REPS="${1:-3}"
COLD="${2:-cold_final}"
WARM="${3:-warm_final}"
ENG=(mongodb mapreduce pig hive)
SIZES=(500000 100000 1000000 3461613)
FAILED=0

say() { echo "[$(date '+%F %T')] $*"; }
diskok() { [ "$(df -BG --output=avail . | tail -1 | tr -dc 0-9)" -ge 30 ] || { say "STOP low disk"; exit 1; }; }
run() {  # log name, then the arguments of logetl run
  local log="logs/$1.out"; shift
  python -m logetl run "$@" > "$log" 2>&1
  local rc=$?
  say "  $* exit=$rc $(grep -m1 -E 'finished|FAILED' "$log")"
  [ $rc -eq 0 ] || FAILED=1
}

for rep in $(seq 1 "$REPS"); do
  for si in "${!SIZES[@]}"; do
    b=${SIZES[$si]}
    for k in 0 1 2 3; do
      diskok
      p=${ENG[$(( (k + rep + si) % 4 ))]}
      run "cold_${p}_${b}_r${rep}" -p "$p" -b "$b" --experiment-id "$COLD" --repeat-no "$rep"
    done
    python -m logetl compare --experiment-id "$COLD" --repeat-no "$rep" --batch-size "$b" \
      > "logs/cmp_${b}_r${rep}.out" 2>&1
    rc=$?; say "compare b=$b rep=$rep exit=$rc"; [ $rc -eq 0 ] || FAILED=1
  done
done

for p in "${ENG[@]}"; do
  diskok
  run "warmsrc_${p}" -p "$p" -b 500000 --save-snapshot --refresh --experiment-id "$WARM" --repeat-no 0
  for rep in $(seq 1 "$REPS"); do
    run "warm_${p}_r${rep}" -p "$p" -b 500000 --mode warm --experiment-id "$WARM" --repeat-no "$rep"
  done
done
for rep in $(seq 1 "$REPS"); do
  python -m logetl compare --experiment-id "$WARM" --repeat-no "$rep" > "logs/cmp_warm_r${rep}.out" 2>&1
  rc=$?; say "compare warm rep=$rep exit=$rc"; [ $rc -eq 0 ] || FAILED=1
done
say "matrix done, failures: $FAILED"
exit $FAILED

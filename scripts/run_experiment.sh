#!/bin/bash
# Runs the pipelines one after the other with the SAME batch size as one experiment, then compares
# exactly these runs.
#   usage: scripts/run_experiment.sh <batch_size> [experiment_id] [pipelines...]
# The pipeline order can be rotated by passing the names in another order.
source "$(dirname "${BASH_SOURCE[0]}")/../conf/env.sh"
cd "$ET_APP" || exit 1

BATCH="${1:-500000}"
if ! [[ "$BATCH" =~ ^[1-9][0-9]*$ ]]; then
  echo "batch size must be a positive whole number, got '$BATCH'" >&2
  exit 2
fi
shift || true
EXP="${1:-exp_$(date +%Y%m%d_%H%M%S)}"
shift || true
PIPES=("$@")
[ ${#PIPES[@]} -eq 0 ] && PIPES=(mongodb mapreduce hive pig)

IDS=()
FAILED=0
for p in "${PIPES[@]}"; do
  out=$(python -m logetl run --pipeline "$p" --batch-size "$BATCH" --experiment-id "$EXP" --repeat-no 1 | tee /dev/stderr)
  rid=$(echo "$out" | sed -n 's/^run \([0-9]*\) finished.*/\1/p')
  if [ -z "$rid" ]; then
    echo "pipeline $p failed" >&2
    FAILED=1
  else
    IDS+=("$rid")
  fi
done
[ "$FAILED" -ne 0 ] && exit 1
python -m logetl compare --run-ids "${IDS[@]}"

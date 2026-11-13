#!/bin/bash
# Runs all four pipelines one after the other with the SAME batch size (one experiment),
# then prints the comparison.   usage: scripts/run_experiment.sh [batch_size] [pipelines...]
source "$(dirname "${BASH_SOURCE[0]}")/../conf/env.sh"
cd "$ET_APP" || exit 1
BATCH="${1:-500000}"; shift
PIPES="${*:-mongodb mapreduce hive pig}"
for p in $PIPES; do
  python -m logetl run --pipeline "$p" --batch-size "$BATCH" || echo "pipeline $p failed"
done
python -m logetl compare --batch-size "$BATCH"

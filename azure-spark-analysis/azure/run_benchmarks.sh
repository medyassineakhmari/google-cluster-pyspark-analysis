#!/usr/bin/env bash
set -euo pipefail
PY=${PYTHON:-python}
CSV_REPS=${1:-2}
PARQUET_REPS=${2:-4}

# Read the inputs once so that every run starts with a warm OS page cache.
cat azure_data/vm_cpu/*.csv.gz azure_data/vm_cpu_parquet/*.parquet azure_data/vm_metadata/vmtable.csv.gz > /dev/null

run_matrix() {  # $1 = format
  for cores in 8 4 2 1; do
    "$PY" azure/benchmark.py "local[$cores]" 32 1 "$1"         # core scaling
  done
  "$PY" azure/benchmark.py "local[8]" 32 0 "$1"                # no cache
}

for _ in $(seq 1 "$PARQUET_REPS"); do
  run_matrix parquet
  "$PY" azure/benchmark.py "local[8]" 8 1 parquet              # shuffle partitions
  "$PY" azure/benchmark.py "local[8]" 200 1 parquet
done
for _ in $(seq 1 "$CSV_REPS"); do
  run_matrix csv
done

#!/bin/bash
#SBATCH --job-name=duck-batched-scaling
#SBATCH --partition=cpu
#SBATCH --time=02:30:00
#SBATCH --output=results/duck-batched-scaling-%j.out

set -euo pipefail

export PATH=/data/software/envs/ospc/bin:$PATH
export OMP_NUM_THREADS=1
export OPENBLAS_NUM_THREADS=1
export MKL_NUM_THREADS=1
export NUMEXPR_NUM_THREADS=1

export DUCKDB_BATCH_SIZE=66
export DUCKDB_FILE_ORDER=chronological

cd "$SLURM_SUBMIT_DIR"

DATA="data/OSPC_Flight_Data/raw"
MONTHS=132
REPETITIONS=5
MEMORY_LIMIT="24576MiB"

RESULTS="results/duckdb_batched_scaling/${SLURM_JOB_ID}"
mkdir -p "$RESULTS"

source jobs/log_conditions.sh

echo "DuckDB version: $(python -c 'import duckdb; print(duckdb.__version__)')"
echo "Batch size: $DUCKDB_BATCH_SIZE"
echo "Memory limit: $MEMORY_LIMIT"

command -v fincore >/dev/null

DATASET_BYTES=$(find "$DATA/" -name 'BTS_Flights_*.csv' \
    -printf '%s\n' | awk '{s+=$1} END {printf "%.0f",s}')

[[ "$DATASET_BYTES" -gt 0 ]]

echo "threads,repetition,cached_bytes,dataset_bytes,date" \
    > "$RESULTS/cache_residency.csv"

for ((rep=1; rep<=REPETITIONS; rep++)); do

    if (( rep % 2 == 1 )); then
        THREAD_COUNTS=(1 2 4 8 16 32)
    else
        THREAD_COUNTS=(32 16 8 4 2 1)
    fi

    for THREADS in "${THREAD_COUNTS[@]}"; do

        echo "======================================"
        echo "Threads: $THREADS | Repetition: $rep"

        source jobs/warm_cache.sh

        CACHED=$(find "$DATA/" -name 'BTS_Flights_*.csv' -print0 |
            xargs -0 -r fincore -b -n -o RES |
            awk '{s+=$1} END {printf "%.0f",s}')

        echo "$THREADS,$rep,$CACHED,$DATASET_BYTES,$(date --iso-8601=seconds)" \
            >> "$RESULTS/cache_residency.csv"

        python -c "print('Cache residency: %.2f%%' % (100*$CACHED/$DATASET_BYTES))"

        python jobs/duckdb_batched.py \
            --data-dir "$DATA" \
            --months "$MONTHS" \
            --threads "$THREADS" \
            --memory-limit "$MEMORY_LIMIT" \
            --results-dir "$RESULTS/threads_$THREADS" \
            --repetition "$rep"

    done
done

echo "Load at the end: $(cut -d' ' -f1-3 /proc/loadavg)"
echo "SUCCESS: Batched DuckDB strong scaling completed"


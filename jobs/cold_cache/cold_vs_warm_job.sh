#!/bin/bash
#SBATCH --job-name=cold-vs-warm
#SBATCH --partition=cpu
#SBATCH --time=02:00:00
#SBATCH --output=results/cold_cache/cold-vs-warm-%j.out

# Cold vs warm page cache IN THE SAME JOB, so that both modes run under
# the same conditions (same node, same allocation, same moment).
#
#   cold: the dataset files are evicted from the page cache right before
#         the run (jobs/cold_cache/cold_cache.sh, posix_fadvise DONTNEED,
#         no administrator rights needed; affects only our files).
#   warm: every CSV is read once right before the run (cat > /dev/null).
#
# The order alternates: odd repetitions run cold first, even ones warm
# first, so that neither mode always runs first.
#
# Before every run, the number of dataset bytes in the page cache is
# measured with fincore. This shows how much of the 13.157 GB a "warm"
# run really finds in memory: the page cache counts against the job's
# memory limit, so with 1 GiB only about 0.7 GB of it fits (cold-cache
# baseline, job 44056), while with 32 GiB all of it can.
#
# Usage (from the repository root):
#   Baseline, same resources as the main series (1 physical core, 1 GiB):
#     sbatch --nodelist=haskell --cpus-per-task=2 --mem=1G \
#            jobs/cold_cache/cold_vs_warm_job.sh baseline
#   Process pool with 32 workers (2 CPUs and 1 GiB per worker):
#     sbatch --nodelist=haskell --cpus-per-task=64 --mem=32G \
#            jobs/cold_cache/cold_vs_warm_job.sh pool 32
#   Dask (processes scheduler) with 32 workers, same resources:
#     sbatch --nodelist=haskell --cpus-per-task=64 --mem=32G \
#            jobs/cold_cache/cold_vs_warm_job.sh dask 32
#   DuckDB with 32 threads (2 CPUs and 1 GiB per thread):
#     sbatch --nodelist=haskell --cpus-per-task=64 --mem=32G \
#            jobs/cold_cache/cold_vs_warm_job.sh duckdb 32
#
# Results: results/cold_cache/cold_vs_warm/<JOB_ID>/{cold,warm}/timings*.csv
# and, per run, the cached bytes in results/cold_cache/cold_vs_warm/<JOB_ID>/cache_residency.csv

set -euo pipefail

export PATH=/data/software/envs/ospc/bin:$PATH
export OMP_NUM_THREADS=1 OPENBLAS_NUM_THREADS=1 MKL_NUM_THREADS=1 NUMEXPR_NUM_THREADS=1

cd "$SLURM_SUBMIT_DIR"

VERSION="${1:?Usage: cold_vs_warm_job.sh baseline | pool|dask|duckdb <WORKERS> [REPETITIONS]}"
if [[ "$VERSION" == "pool" || "$VERSION" == "dask" || "$VERSION" == "duckdb" ]]; then
    WORKERS="${2:?$VERSION needs the number of workers (DuckDB: threads)}"
    REPETITIONS="${3:-5}"
elif [[ "$VERSION" == "baseline" ]]; then
    WORKERS=1
    REPETITIONS="${2:-5}"
else
    echo "Error: version must be 'baseline', 'pool', 'dask' or 'duckdb'"
    exit 1
fi
MONTHS=132
DATA=data/OSPC_Flight_Data/raw

# Same resources as the main series: 2 Slurm CPUs and 1 GiB per worker
if (( SLURM_CPUS_PER_TASK != 2 * WORKERS )) || (( SLURM_MEM_PER_NODE != 1024 * WORKERS )); then
    echo "Error: expected $((2 * WORKERS)) CPUs and $((1024 * WORKERS)) MiB, got" \
         "$SLURM_CPUS_PER_TASK CPUs and $SLURM_MEM_PER_NODE MiB"
    exit 1
fi
if ! command -v fincore > /dev/null; then
    echo "Error: fincore is needed to verify the cache state"
    exit 1
fi

RESULTS="results/cold_cache/cold_vs_warm/${SLURM_JOB_ID}"
mkdir -p "$RESULTS/cold" "$RESULTS/warm"
RESIDENCY="$RESULTS/cache_residency.csv"
echo "version,workers,repetition,mode,cached_bytes_before_run,dataset_bytes,load_1min,date" > "$RESIDENCY"

source jobs/log_conditions.sh
echo "Version: $VERSION, workers: $WORKERS, repetitions: $REPETITIONS"

# "$DATA/" with a trailing slash: find also enters it if it is a symlink
DATASET_BYTES=$(find "$DATA/" -name 'BTS_Flights_*.csv' -printf '%s\n' | awk '{s += $1} END {printf "%.0f", s}')
if (( DATASET_BYTES == 0 )); then
    echo "Error: no CSV files found in $DATA"
    exit 1
fi

cached_bytes() {
    find "$DATA/" -name 'BTS_Flights_*.csv' -print0 |
        xargs -0 -r fincore -b -n -o RES | awk '{s += $1} END {printf "%.0f", s}'
}

prepare() {   # prepare <cold|warm>
    if [[ "$1" == "cold" ]]; then
        source jobs/cold_cache/cold_cache.sh > /dev/null
    else
        find "$DATA/" -name 'BTS_Flights_*.csv' -print0 | xargs -0 -r cat > /dev/null
    fi
}

run() {   # run <cold|warm> <repetition>
    local mode="$1" rep="$2"
    prepare "$mode"
    local cached
    cached=$(cached_bytes)
    echo "$VERSION,$WORKERS,$rep,$mode,$cached,$DATASET_BYTES,$(cut -d' ' -f1 /proc/loadavg),$(date --iso-8601=seconds)" >> "$RESIDENCY"
    printf "  %-4s rep %s: %5.1f%% of the dataset in cache before the run\n" \
        "$mode" "$rep" "$(python -c "print(100 * $cached / $DATASET_BYTES)")"
    case "$VERSION" in
        baseline)
            python jobs/baseline_congestion2.py --data-dir "$DATA" --months "$MONTHS" \
                --repetition "$rep" --results-dir "$RESULTS/$mode" > /dev/null
            tail -n 1 "$RESULTS/$mode/timings.csv" ;;
        pool)
            python jobs/parallel_pool.py --data-dir "$DATA" --months "$MONTHS" \
                --workers "$WORKERS" --repetition "$rep" --results-dir "$RESULTS/$mode" ;;
        dask)
            # Same settings as jobs/dask_job.sh (processes scheduler)
            python jobs/dask_congestion.py --data-dir "$DATA" --months "$MONTHS" \
                --workers "$WORKERS" --scheduler processes \
                --repetition "$rep" --results-dir "$RESULTS/$mode" > /dev/null
            tail -n 1 "$RESULTS/$mode/timings_dask.csv" ;;
        duckdb)
            # Same settings as jobs/duckdb_job.sh (memory limit: 75% of the job)
            python jobs/duckdb_congestion.py --data-dir "$DATA" --months "$MONTHS" \
                --threads "$WORKERS" \
                --repetition "$rep" --results-dir "$RESULTS/$mode" > /dev/null
            tail -n 1 "$RESULTS/$mode/timings_duckdb.csv" ;;
    esac
}

for ((rep=1; rep<=REPETITIONS; rep++)); do
    echo "Repetition $rep"
    if (( rep % 2 == 1 )); then
        run cold "$rep"; run warm "$rep"
    else
        run warm "$rep"; run cold "$rep"
    fi
done

echo "Load at the end (1/5/15m): $(cut -d' ' -f1-3 /proc/loadavg)"

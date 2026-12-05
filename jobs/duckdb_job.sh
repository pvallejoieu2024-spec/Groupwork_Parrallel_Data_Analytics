#!/bin/bash
#SBATCH --job-name=congestion-duckdb
#SBATCH --partition=cpu
#SBATCH --time=02:30:00
#SBATCH --output=results/congestion-duckdb-%j.out

# DuckDB version of the analysis: T DuckDB threads, 5 repetitions by default.
# CPUs and memory are given at submission (jobs/submit_duckdb_scaling.sh):
#   - 2 Slurm CPUs per thread: Slurm counts each hardware thread as a CPU,
#     so 2 CPUs = one full physical core per DuckDB thread (as for the pool)
#   - 1 GiB per thread (DuckDB itself is limited to 75% of it, the rest is
#     for Python and pandas; see jobs/duckdb_congestion.py)
#
# Usage (from the repository root):
#   sbatch --nodelist=haskell --cpus-per-task=<2*T> --mem=<T>G \
#       jobs/duckdb_job.sh <T> [REPETITIONS] [MONTHS]

set -euo pipefail

export PATH=/data/software/envs/ospc/bin:$PATH

# DuckDB uses exactly --threads threads; these stop numpy/pandas from
# starting extra threads of their own
export OMP_NUM_THREADS=1
export OPENBLAS_NUM_THREADS=1
export MKL_NUM_THREADS=1
export NUMEXPR_NUM_THREADS=1

cd "$SLURM_SUBMIT_DIR"

DATA="data/OSPC_Flight_Data/raw"
THREADS="${1:?Please specify the number of DuckDB threads}"
REPETITIONS="${2:-5}"
MONTHS="${3:-132}"   # problem size; weak scaling passes a different value

for value in "$THREADS" "$REPETITIONS" "$MONTHS"; do
    if [[ ! "$value" =~ ^[1-9][0-9]*$ ]]; then
        echo "Error: threads, repetitions and months must be positive integers."
        exit 1
    fi
done

if [[ ! -d "$DATA" ]]; then
    echo "Error: dataset directory not found: $DATA"
    exit 1
fi

# Check the allocation: 2 CPUs and 1 GiB per thread by default
CPUS_PER_THREAD="${CPUS_PER_THREAD:-2}"
MEM_PER_THREAD_MIB="${MEM_PER_THREAD_MIB:-1024}"

if (( SLURM_CPUS_PER_TASK != THREADS * CPUS_PER_THREAD )); then
    echo "Error: expected $((THREADS * CPUS_PER_THREAD)) CPUs, got $SLURM_CPUS_PER_TASK."
    exit 1
fi

if (( SLURM_MEM_PER_NODE != THREADS * MEM_PER_THREAD_MIB )); then
    echo "Error: expected $((THREADS * MEM_PER_THREAD_MIB)) MiB, got $SLURM_MEM_PER_NODE MiB."
    exit 1
fi

RESULTS="results/duckdb/${SLURM_JOB_ID}"
mkdir -p "$RESULTS"

source jobs/log_conditions.sh
echo "DuckDB version:  $(python -c 'import duckdb; print(duckdb.__version__)')"
source jobs/warm_cache.sh

for ((rep=1; rep<=REPETITIONS; rep++)); do
    echo "Repetition: $rep"
    python jobs/duckdb_congestion.py \
        --data-dir "$DATA" \
        --months "$MONTHS" \
        --threads "$THREADS" \
        --results-dir "$RESULTS" \
        --repetition "$rep"
done
#!/bin/bash
#SBATCH --job-name=congestion-dask
#SBATCH --partition=cpu
#SBATCH --time=02:30:00
#SBATCH --output=results/congestion-dask-%j.out

# Dask version of the analysis: W Dask workers, 5 repetitions by default.
# Same rules as the process pool and DuckDB (agreed with the instructor):
#   - 2 Slurm CPUs per worker = one full physical core per worker
#   - 1 GiB per worker (each Dask worker is limited to 768 MiB, the rest is
#     for the scheduler and the main process)
# SCHEDULER=processes  one process per worker (default)
# SCHEDULER=threads    all workers are threads of one process (they share the GIL)

set -euo pipefail

export PATH=/data/software/envs/ospc/bin:$PATH

# Each Dask worker runs one task at a time; stop numpy/pandas from
# starting extra threads of their own (no nested parallelism)
export OMP_NUM_THREADS=1
export OPENBLAS_NUM_THREADS=1
export MKL_NUM_THREADS=1
export NUMEXPR_NUM_THREADS=1

cd "$SLURM_SUBMIT_DIR"

DATA="data/OSPC_Flight_Data/raw"
WORKERS="${1:?Please specify the number of Dask workers}"
REPETITIONS="${2:-5}"
MONTHS="${3:-132}"   # problem size; weak scaling passes a different value
SCHEDULER="${SCHEDULER:-processes}"

for value in "$WORKERS" "$REPETITIONS" "$MONTHS"; do
    if [[ ! "$value" =~ ^[1-9][0-9]*$ ]]; then
        echo "Error: workers, repetitions and months must be positive integers."
        exit 1
    fi
done

if [[ "$SCHEDULER" != "processes" && "$SCHEDULER" != "threads" ]]; then
    echo "Error: SCHEDULER must be processes or threads, not $SCHEDULER."
    exit 1
fi

if [[ ! -d "$DATA" ]]; then
    echo "Error: dataset directory not found: $DATA"
    exit 1
fi

# Check the allocation: 2 CPUs and 1 GiB per worker
CPUS_PER_WORKER="${CPUS_PER_WORKER:-2}"
MEM_PER_WORKER_MIB="${MEM_PER_WORKER_MIB:-1024}"

if (( SLURM_CPUS_PER_TASK != WORKERS * CPUS_PER_WORKER )); then
    echo "Error: expected $((WORKERS * CPUS_PER_WORKER)) CPUs, got $SLURM_CPUS_PER_TASK."
    exit 1
fi

if (( SLURM_MEM_PER_NODE != WORKERS * MEM_PER_WORKER_MIB )); then
    echo "Error: expected $((WORKERS * MEM_PER_WORKER_MIB)) MiB, got $SLURM_MEM_PER_NODE MiB."
    exit 1
fi

RESULTS="results/dask/${SLURM_JOB_ID}"
mkdir -p "$RESULTS"

source jobs/log_conditions.sh
echo "Dask version:    $(python -c 'import dask; print(dask.__version__)')"
echo "Scheduler:       $SCHEDULER"
source jobs/warm_cache.sh

for ((rep=1; rep<=REPETITIONS; rep++)); do
    echo "Repetition: $rep"
    python jobs/dask_congestion.py \
        --data-dir "$DATA" \
        --months "$MONTHS" \
        --workers "$WORKERS" \
        --scheduler "$SCHEDULER" \
        --results-dir "$RESULTS" \
        --repetition "$rep"
done
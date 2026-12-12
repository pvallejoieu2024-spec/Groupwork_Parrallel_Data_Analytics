#!/bin/bash
#SBATCH --job-name=file-order
#SBATCH --partition=cpu
#SBATCH --time=01:00:00
#SBATCH --output=results/file_order/file-order-%j.out

# Process pool: months in date order vs largest months first, IN THE SAME
# JOB, so both orders run under the same conditions (same node, same
# allocation, same moment).
#
# Why: with chunksize=1 each worker takes the next month when it finishes.
# In date order, a big month can be handed out last, and one worker then
# works alone while the others wait. Largest first gives out the big months
# early and leaves the small ones for the end (instructor's suggestion).
#
# The order alternates: odd repetitions run date order first, even ones
# largest first, so that neither always runs first.
#
# Usage (from the repository root), same resources as the main series
# (2 CPUs and 1 GiB per worker):
#   sbatch --nodelist=haskell --cpus-per-task=64 --mem=32G jobs/file_order_job.sh 32
#   sbatch --nodelist=haskell --cpus-per-task=32 --mem=16G jobs/file_order_job.sh 16
#
# Results: results/file_order/<JOB_ID>/{chronological,largest-first}/timings_pool.csv

set -euo pipefail

export PATH=/data/software/envs/ospc/bin:$PATH
export OMP_NUM_THREADS=1 OPENBLAS_NUM_THREADS=1 MKL_NUM_THREADS=1 NUMEXPR_NUM_THREADS=1

cd "$SLURM_SUBMIT_DIR"

WORKERS="${1:?Usage: file_order_job.sh <WORKERS> [REPETITIONS]}"
REPETITIONS="${2:-5}"
MONTHS=132
DATA=data/OSPC_Flight_Data/raw

# Same resources as the main series: 2 Slurm CPUs and 1 GiB per worker
if (( SLURM_CPUS_PER_TASK != 2 * WORKERS )) || (( SLURM_MEM_PER_NODE != 1024 * WORKERS )); then
    echo "Error: expected $((2 * WORKERS)) CPUs and $((1024 * WORKERS)) MiB, got" \
         "$SLURM_CPUS_PER_TASK CPUs and $SLURM_MEM_PER_NODE MiB"
    exit 1
fi

RESULTS="results/file_order/${SLURM_JOB_ID}"
mkdir -p "$RESULTS/chronological" "$RESULTS/largest-first"

source jobs/log_conditions.sh
source jobs/warm_cache.sh
echo "Workers: $WORKERS, repetitions: $REPETITIONS"

run() {   # run <order> <repetition>
    python jobs/parallel_pool.py --data-dir "$DATA" --months "$MONTHS" \
        --workers "$WORKERS" --order "$1" --repetition "$2" \
        --results-dir "$RESULTS/$1"
}

for ((rep=1; rep<=REPETITIONS; rep++)); do
    echo "Repetition $rep"
    if (( rep % 2 == 1 )); then
        run chronological "$rep"; run largest-first "$rep"
    else
        run largest-first "$rep"; run chronological "$rep"
    fi
done

# Largest first must give exactly the same tables as the baseline
python tests/compare_outputs.py \
    --baseline-dir results/single_worker/41765 \
    --pool-dir "$RESULTS/largest-first" --months "$MONTHS"

echo "Load at the end (1/5/15m): $(cut -d' ' -f1-3 /proc/loadavg)"
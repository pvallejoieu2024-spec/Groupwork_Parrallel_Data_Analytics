#!/bin/bash
# Submit the Dask experiment as a CHAIN of Slurm jobs on ONE node:
#   1. jobs/dask_check_job.sh     correctness on all 132 months
#   2. jobs/dask_job.sh W         for W = 1 2 4 8 16 32 Dask workers
# Same rules as the pool and DuckDB: 2 Slurm CPUs and 1 GiB per worker,
# one node, each job starts after the previous one. Job IDs and the git
# commit are saved in results/submissions/.
#
# Usage:  bash jobs/submit_dask_scaling.sh <NODE> [REPETITIONS]
# Options (environment variables):
#     SCHEDULER=processes            processes (default) or threads
#     WORKERS_LIST="1 2 4 8 16 32"   worker counts to run
#     MONTHS_PER_WORKER=4            WEAK SCALING: W x 4 months per run
#     INCLUDE_CHECK=1                0 = skip the 132-month check
#     BEGIN=03:00                    start the chain at this time

set -euo pipefail

NODE="${1:?Usage: bash jobs/submit_dask_scaling.sh <NODE> [REPETITIONS]}"
REPETITIONS="${2:-5}"
SCHEDULER="${SCHEDULER:-processes}"
WORKERS_LIST="${WORKERS_LIST:-1 2 4 8 16 32}"
CPUS_PER_WORKER=2
MEM_PER_WORKER_GB=1
INCLUDE_CHECK="${INCLUDE_CHECK:-1}"
BEGIN="${BEGIN:-}"
MONTHS_PER_WORKER="${MONTHS_PER_WORKER:-}"

if [[ "$SCHEDULER" != "processes" && "$SCHEDULER" != "threads" ]]; then
    echo "Error: SCHEDULER must be processes or threads."
    exit 1
fi

KIND="dask"
if [[ -n "$MONTHS_PER_WORKER" ]]; then
    KIND="dask_weak"
    INCLUDE_CHECK=0
fi

cd "$(dirname "$0")/.."

if [[ ! -d data/OSPC_Flight_Data/raw ]]; then
    echo "Error: data/OSPC_Flight_Data/raw not found. See the README (Dataset)."
    exit 1
fi

if [[ -n "$(git status --porcelain --untracked-files=no 2>/dev/null)" ]]; then
    echo "Warning: the repository has uncommitted changes."
    echo "         The results will not match a commit on GitHub exactly."
fi

mkdir -p results/submissions
STAMP="$(date +%Y%m%d-%H%M%S)"
WEAK_TAG="${MONTHS_PER_WORKER:+_weak${MONTHS_PER_WORKER}}"
LOG="results/submissions/${STAMP}_${NODE}_r${REPETITIONS}_dask_${SCHEDULER}${WEAK_TAG}.csv"
echo "kind,workers,months,cpus,mem_gb,repetitions,node,job_id,commit,submitted,scheduler" > "$LOG"
COMMIT="$(git rev-parse --short HEAD 2>/dev/null || echo unknown)"

PREVIOUS=""

submit() {
    # submit <kind> <workers> <months> <cpus> <mem_gb> <script> [script args...]
    local kind="$1" workers="$2" months="$3" cpus="$4" mem="$5"
    shift 5
    local dependency=()
    if [[ -n "$PREVIOUS" ]]; then
        dependency=(--dependency="afterany:${PREVIOUS}")
    elif [[ -n "$BEGIN" ]]; then
        dependency=(--begin="$BEGIN")
    fi
    local job_id
    job_id=$(sbatch --parsable \
        --nodelist="$NODE" \
        --cpus-per-task="$cpus" \
        --mem="${mem}G" \
        "${dependency[@]}" \
        --export=ALL,SCHEDULER=$SCHEDULER,CPUS_PER_WORKER=$CPUS_PER_WORKER,MEM_PER_WORKER_MIB=$((MEM_PER_WORKER_GB * 1024)) \
        "$@")
    job_id="${job_id%%;*}"
    echo "$kind,$workers,$months,$cpus,$mem,$REPETITIONS,$NODE,$job_id,$COMMIT,$(date --iso-8601=seconds),$SCHEDULER" >> "$LOG"
    printf "  %-10s %-9s workers=%-3s months=%-4s cpus=%-3s mem=%3sG  job %s\n" \
        "$kind" "$SCHEDULER" "$workers" "$months" "$cpus" "$mem" "$job_id"
    PREVIOUS="$job_id"
}

echo "Submitting Dask ($SCHEDULER) to node $NODE, $REPETITIONS repetition(s) per configuration:"

if [[ "$INCLUDE_CHECK" == "1" ]]; then
    submit dask_check 2 132 4 3 jobs/dask_check_job.sh
fi

for workers in $WORKERS_LIST; do
    months=132
    if [[ -n "$MONTHS_PER_WORKER" ]]; then
        months=$((workers * MONTHS_PER_WORKER))
        if (( months > 132 )); then
            echo "Skipping $workers workers: $months months > 132 available."
            continue
        fi
    fi
    submit "$KIND" "$workers" "$months" $((workers * CPUS_PER_WORKER)) \
        $((workers * MEM_PER_WORKER_GB)) \
        jobs/dask_job.sh "$workers" "$REPETITIONS" "$months"
done

echo
echo "Job IDs saved in $LOG"
echo "Check progress with:  squeue --me"
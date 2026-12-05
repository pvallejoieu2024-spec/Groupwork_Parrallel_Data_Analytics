#!/bin/bash
# Submit the DuckDB experiment as a CHAIN of Slurm jobs on ONE node:
#
#   1. jobs/duckdb_check_job.sh     correctness on all 132 months
#   2. jobs/duckdb_job.sh T         for T = 1 2 4 8 16 32 DuckDB threads
#
# - Same rules as the process pool (jobs/submit_pool_scaling.sh):
#   2 Slurm CPUs (one physical core) and 1 GiB per thread, all jobs on the
#   same node, each job starts after the previous one (--dependency=afterany)
#   so they never compete for the node.
# - The job IDs and the git commit are saved in results/submissions/.
#
# Usage (from the repository root, in the cluster terminal):
#     bash jobs/submit_duckdb_scaling.sh <NODE> [REPETITIONS]
#
# Optional settings (environment variables):
#     THREADS_LIST="1 2 4 8 16 32"   thread counts to run
#     MONTHS_PER_THREAD=4            WEAK SCALING: T x 4 months per run
#                                    (not set = strong scaling, 132 months)
#     INCLUDE_CHECK=1                0 = skip the 132-month correctness check
#     BEGIN=03:00                    start the chain at this time

set -euo pipefail

NODE="${1:?Usage: bash jobs/submit_duckdb_scaling.sh <NODE> [REPETITIONS]}"
REPETITIONS="${2:-5}"
THREADS_LIST="${THREADS_LIST:-1 2 4 8 16 32}"
CPUS_PER_THREAD=2
MEM_PER_THREAD_GB=1
INCLUDE_CHECK="${INCLUDE_CHECK:-1}"
BEGIN="${BEGIN:-}"
MONTHS_PER_THREAD="${MONTHS_PER_THREAD:-}"

KIND="duckdb"
if [[ -n "$MONTHS_PER_THREAD" ]]; then
    KIND="duckdb_weak"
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
WEAK_TAG="${MONTHS_PER_THREAD:+_weak${MONTHS_PER_THREAD}}"
LOG="results/submissions/${STAMP}_${NODE}_r${REPETITIONS}_duckdb${WEAK_TAG}.csv"
echo "kind,threads,months,cpus,mem_gb,repetitions,node,job_id,commit,submitted" > "$LOG"
COMMIT="$(git rev-parse --short HEAD 2>/dev/null || echo unknown)"

PREVIOUS=""

submit() {
    # submit <kind> <threads> <months> <cpus> <mem_gb> <script> [script args...]
    local kind="$1" threads="$2" months="$3" cpus="$4" mem="$5"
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
        --export=ALL,CPUS_PER_THREAD=$CPUS_PER_THREAD,MEM_PER_THREAD_MIB=$((MEM_PER_THREAD_GB * 1024)) \
        "$@")
    job_id="${job_id%%;*}"
    echo "$kind,$threads,$months,$cpus,$mem,$REPETITIONS,$NODE,$job_id,$COMMIT,$(date --iso-8601=seconds)" >> "$LOG"
    printf "  %-12s threads=%-3s months=%-4s cpus=%-3s mem=%3sG  job %s\n" \
        "$kind" "$threads" "$months" "$cpus" "$mem" "$job_id"
    PREVIOUS="$job_id"
}

echo "Submitting to node $NODE, $REPETITIONS repetition(s) per configuration:"

if [[ "$INCLUDE_CHECK" == "1" ]]; then
    submit check 1 132 2 2 jobs/duckdb_check_job.sh
fi

for threads in $THREADS_LIST; do
    months=132
    if [[ -n "$MONTHS_PER_THREAD" ]]; then
        months=$((threads * MONTHS_PER_THREAD))
        if (( months > 132 )); then
            echo "Skipping $threads threads: $months months > 132 available."
            continue
        fi
    fi
    submit "$KIND" "$threads" "$months" $((threads * CPUS_PER_THREAD)) \
        $((threads * MEM_PER_THREAD_GB)) \
        jobs/duckdb_job.sh "$threads" "$REPETITIONS" "$months"
done

echo
echo "Job IDs saved in $LOG"
echo "Check progress with:  squeue --me"
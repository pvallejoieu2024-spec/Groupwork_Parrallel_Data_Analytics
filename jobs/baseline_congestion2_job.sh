
#!/bin/bash
#SBATCH --job-name=congestion-baseline2
#SBATCH --partition=cpu
#SBATCH --cpus-per-task=2
#SBATCH --mem=1G
#SBATCH --time=01:30:00
#SBATCH --output=results/congestion-baseline2-%j.out

# CPU allocation: 2 Slurm CPUs (one physical core).
# The baseline remains sequential and uses one execution thread.
# instructor's feedback (1 December 2026) --> 2 cpus

# Memory allocation: 1 GiB per worker.
# The full dataset contains 132 monthly CSV files (2015-2025),
# with a total size of 13.157 GB (12.253 GiB).
# The dataset exceeds the allocated job memory, satisfying
# the memory-based workload size criterion if the job completes.

set -euo pipefail

# Use the Python environment provided for the course
export PATH=/data/software/envs/ospc/bin:$PATH

# Restrict numerical libraries to one thread
export OMP_NUM_THREADS=1
export OPENBLAS_NUM_THREADS=1
export MKL_NUM_THREADS=1
export NUMEXPR_NUM_THREADS=1

# Go to the repository root
cd "$SLURM_SUBMIT_DIR"

# Create a separate results directory for each job
RESULTS="results/baseline/${SLURM_JOB_ID}"
mkdir -p "$RESULTS"

# Report experimental conditions (node, CPUs, memory, topology, load)
source jobs/log_conditions.sh

# Warm up the page cache before measuring execution times
DATA=data/OSPC_Flight_Data/raw
source jobs/warm_cache.sh

# Run the sequential baseline 5 times
for rep in 1 2 3 4 5; do
    echo "Repetition: $rep"

    python jobs/baseline_congestion2.py \
        --data-dir data/OSPC_Flight_Data/raw \
        --months 132 \
        --results-dir "$RESULTS" \
        --repetition "$rep"
done


#!/bin/bash
#SBATCH --job-name=baseline-cold
#SBATCH --partition=cpu
#SBATCH --cpus-per-task=2
#SBATCH --mem=1G
#SBATCH --time=01:30:00
#SBATCH --output=results/cold_cache/baseline-%j.out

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

# Separate results from warm-cache experiments
RESULTS="results/cold_cache/baseline/${SLURM_JOB_ID}"
mkdir -p "$RESULTS"

# Report experimental conditions
source jobs/log_conditions.sh

DATA=data/OSPC_Flight_Data/raw
REPETITIONS="${REPETITIONS:-5}"

echo "Cache mode: best-effort cold"

# Report cached dataset bytes when fincore is available
report_cache() {
    local cached
    if command -v fincore >/dev/null 2>&1; then
        if cached=$(find "$DATA" -name 'BTS_Flights_*.csv' -print0 |
            xargs -0 fincore -b -n -o RES |
            awk '{s += $1} END {printf "%.0f", s}'); then
            echo "Reported cached bytes: $cached"
        else
            echo "Cache residency check failed"
        fi
    else
        echo "Cache residency not verified: fincore unavailable"
    fi
}

# Run the sequential baseline
for ((rep=1; rep<=REPETITIONS; rep++)); do

    echo "Repetition: $rep"

    echo "Cache before eviction:"
    report_cache

    # Request cache eviction before every repetition
    source jobs/cold_cache/cold_cache.sh

    echo "Cache after eviction:"
    report_cache

    python jobs/baseline_congestion2.py \
        --data-dir "$DATA" \
        --months 132 \
        --results-dir "$RESULTS" \
        --repetition "$rep"

done


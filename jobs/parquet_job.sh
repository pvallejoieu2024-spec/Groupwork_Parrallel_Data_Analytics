#!/bin/bash
#SBATCH --job-name=csv-parquet
#SBATCH --partition=cpu
#SBATCH --cpus-per-task=2
#SBATCH --mem=1G
#SBATCH --time=03:00:00
#SBATCH --output=results/csv-parquet-%j.out

# One sequential CSV/Parquet comparison, matching the baseline allocation.
# Submit from the project root after the team's other experiments finish.
set -euo pipefail
export PATH=/data/software/envs/ospc/bin:$PATH
export OMP_NUM_THREADS=1 OPENBLAS_NUM_THREADS=1 MKL_NUM_THREADS=1 NUMEXPR_NUM_THREADS=1
: "${SLURM_JOB_ID:?Submit this script with sbatch, not bash.}"
: "${SLURM_SUBMIT_DIR:?Submit from the project root.}"
cd "$SLURM_SUBMIT_DIR"

DATA="${FLIGHT_DATA_DIR:-data/OSPC_Flight_Data/raw}"
if [[ ! -d "$DATA" || ! -f jobs/parquet_benchmark.py ]]; then
    echo "Error: flight data or jobs/parquet_benchmark.py is missing."
    exit 1
fi
if (( ${SLURM_CPUS_PER_TASK:-0} != 2 || ${SLURM_MEM_PER_NODE:-0} != 1024 )); then
    echo "Error: the sequential format comparison expects 2 CPUs and 1024 MiB."
    exit 1
fi
if ! python -c 'import pandas, pyarrow'; then
    echo "Error: pandas and pyarrow must be available in the course environment."
    exit 1
fi

RESULTS="results/parquet/${SLURM_JOB_ID}"
PARQUET="data/OSPC_Flight_Data/parquet/${SLURM_JOB_ID}"
mkdir -p "$RESULTS"
source jobs/log_conditions.sh
python -c 'import pyarrow; print("PyArrow:", pyarrow.__version__)'
# The sourced helper uses this shell's DATA, including FLIGHT_DATA_DIR overrides.
source jobs/warm_cache.sh

# The script uses the same 14 analysis columns and checks analytical tables.
# Conversion is charged separately. Each job writes its own Parquet directory
# so a new experiment cannot overwrite another teammate's converted files.
python jobs/parquet_benchmark.py \
    --data-dir "$DATA" --months 132 --repetitions 5 \
    --parquet-dir "$PARQUET" --results-dir "$RESULTS"

echo "Results: $RESULTS"
echo "Converted 14-column data: $PARQUET"

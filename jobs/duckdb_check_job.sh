#!/bin/bash
#SBATCH --job-name=duckdb-check
#SBATCH --partition=cpu
#SBATCH --cpus-per-task=2
#SBATCH --mem=2G
#SBATCH --time=01:00:00
#SBATCH --output=results/duckdb-check-%j.out

# Correctness of the DuckDB version on the FULL dataset (132 months):
# runs the baseline and DuckDB (1 thread) and compares all result tables
# (integers exact, floats within 1e-9). Same resources as one DuckDB thread
# plus room for both versions in one process.
#
# Usage: sbatch --nodelist=haskell jobs/duckdb_check_job.sh

set -euo pipefail

export PATH=/data/software/envs/ospc/bin:$PATH
export OMP_NUM_THREADS=1
export OPENBLAS_NUM_THREADS=1
export MKL_NUM_THREADS=1
export NUMEXPR_NUM_THREADS=1

cd "$SLURM_SUBMIT_DIR"
DATA="data/OSPC_Flight_Data/raw"

source jobs/log_conditions.sh

python tests/check_duckdb.py --data-dir "$DATA" --months 132 \
    --threads 1 --memory-limit 1GB \
    | tee "results/duckdb_check_132m_${SLURM_JOB_ID}.txt"
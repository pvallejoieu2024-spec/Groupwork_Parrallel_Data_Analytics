#!/bin/bash
#SBATCH --job-name=dask-check
#SBATCH --partition=cpu
#SBATCH --cpus-per-task=4
#SBATCH --mem=3G
#SBATCH --time=01:00:00
#SBATCH --output=results/dask-check-%j.out

# Correctness of the Dask version on the FULL dataset (132 months):
# baseline and Dask (2 workers) in one job, all tables compared
# (integers exact, floats within 1e-9). Not a timing run.

set -euo pipefail

export PATH=/data/software/envs/ospc/bin:$PATH
export OMP_NUM_THREADS=1
export OPENBLAS_NUM_THREADS=1
export MKL_NUM_THREADS=1
export NUMEXPR_NUM_THREADS=1

cd "$SLURM_SUBMIT_DIR"
DATA="data/OSPC_Flight_Data/raw"
SCHEDULER="${SCHEDULER:-processes}"

source jobs/log_conditions.sh

python tests/check_dask.py --data-dir "$DATA" --months 132 \
    --workers 2 --scheduler "$SCHEDULER" \
    | tee "results/dask_check_132m_${SCHEDULER}_${SLURM_JOB_ID}.txt"
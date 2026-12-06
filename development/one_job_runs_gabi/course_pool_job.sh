#!/bin/bash
#SBATCH --job-name=course-pool-weak
#SBATCH --partition=cpu
#SBATCH --nodelist=haskell
#SBATCH --nodes=1
#SBATCH --ntasks=1
#SBATCH --cpus-per-task=64
#SBATCH --mem=32G
#SBATCH --time=03:00:00
#SBATCH --output=results/course-pool-%j.out

set -euo pipefail
cd "${SLURM_SUBMIT_DIR:?Submit with sbatch from the project root}"
: "${SLURM_JOB_ID:?Submit with sbatch, not bash}"
export PATH=/data/software/envs/ospc/bin:$PATH
export OMP_NUM_THREADS=1 OPENBLAS_NUM_THREADS=1 MKL_NUM_THREADS=1 NUMEXPR_NUM_THREADS=1
read -r -a workers <<< "${WORKERS_LIST:-1 2 4 8 16 32}"
args=(--workers "${workers[@]}" --months-per-worker "${MONTHS_PER_WORKER:-4}"
      --repetitions "${REPETITIONS:-5}"
      --data-dir "${FLIGHT_DATA_DIR:-data/OSPC_Flight_Data/raw}"
      --results-dir "results/course_pool/${SLURM_JOB_ID}")
source jobs/log_conditions.sh
python jobs/course_pool_benchmark.py "${args[@]}"

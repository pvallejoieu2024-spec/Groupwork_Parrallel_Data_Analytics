#!/bin/bash
#SBATCH --job-name=profile-baseline
#SBATCH --partition=cpu
#SBATCH --cpus-per-task=2
#SBATCH --mem=1G
#SBATCH --time=01:30:00
#SBATCH --output=results/profile-baseline-%j.out

# Workload characterisation of the sequential baseline (brief, Section 3.2),
# with the same resources as the main experiment (2 CPUs = 1 physical core,
# 1 GiB). Everything is printed in results/profile-baseline-<JOB_ID>.out.
#
#   1. /usr/bin/time -v on the full dataset (132 months): user time, system
#      time, elapsed time, CPU %, maximum resident memory, page faults,
#      voluntary context switches (waiting, e.g. for I/O) and involuntary
#      ones (preempted by other processes).
#      If user + system time is close to the elapsed time, the process was
#      busy on the CPU (parsing included); if it is much smaller, it was
#      waiting, typically for the disk.
#   2. The same with a cold page cache is not possible (we cannot drop the
#      cache on a shared node), so the first, untimed read of jobs/warm_cache.sh
#      is reported as the cold-read time, and step 1 runs with a warm cache.
#   3. cProfile (12 months): which functions take the time. Separates CSV
#      parsing (pandas read_csv) from the grouping and aggregation.
#   4. strace -c -f (12 months): count and time of system calls (read,
#      openat, mmap, ...). strace slows the program down, so only its counts
#      and relative shares are meaningful, not its times.
#
# Submit from the repository root (same node as the experiments):
#     sbatch --nodelist=<NODE> jobs/profile_baseline_job.sh
# After it ends, the peak memory and CPU time measured by Slurm:
#     sacct -j <JOB_ID> --format=JobID,Elapsed,TotalCPU,UserCPU,SystemCPU,MaxRSS,State

set -euo pipefail
export PATH=/data/software/envs/ospc/bin:$PATH
export OMP_NUM_THREADS=1 OPENBLAS_NUM_THREADS=1 MKL_NUM_THREADS=1 NUMEXPR_NUM_THREADS=1
cd "$SLURM_SUBMIT_DIR"

DATA=data/OSPC_Flight_Data/raw
OUT="results/profile/${SLURM_JOB_ID}"
mkdir -p "$OUT"

source jobs/log_conditions.sh
source jobs/warm_cache.sh

echo
echo "================ 1. /usr/bin/time -v, 132 months ================"
/usr/bin/time -v python jobs/baseline_congestion2.py \
    --data-dir "$DATA" --months 132 --results-dir "$OUT/time" > "$OUT/time_stdout.txt"
grep -A4 "EXECUTION TIMES" "$OUT/time_stdout.txt" || true
tail -n 1 "$OUT/time/timings.csv"

echo
echo "================ 3. cProfile, 12 months (top 25 by cumulative time) ================"
python -m cProfile -o "$OUT/baseline_12m.prof" jobs/baseline_congestion2.py \
    --data-dir "$DATA" --months 12 --results-dir "$OUT/cprofile" > /dev/null
python - "$OUT/baseline_12m.prof" <<'PY'
import pstats, sys
stats = pstats.Stats(sys.argv[1])
total = stats.total_tt
stats.sort_stats("cumulative").print_stats(25)
# Share of the time inside pandas' CSV reader (reading + parsing)
read = sum(v[3] for k, v in stats.stats.items()
           if k[2] == "read_csv" and "pandas" in k[0])
print(f"Time inside pandas.read_csv (reading + parsing): {read:.1f} s "
      f"of {total:.1f} s profiled ({read / total:.0%})")
PY

echo
echo "================ 4. strace -c -f, 12 months ================"
if command -v strace > /dev/null; then
    strace -c -f -o "$OUT/strace_12m.txt" python jobs/baseline_congestion2.py \
        --data-dir "$DATA" --months 12 --results-dir "$OUT/strace" > /dev/null
    head -n 25 "$OUT/strace_12m.txt"
else
    echo "strace is not installed on $(hostname)"
fi

echo
echo "Load at the end (1/5/15m): $(cut -d' ' -f1-3 /proc/loadavg)"

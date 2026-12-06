# Reproducing Gabi's verified contribution

## Recorded experiments

The completed measurements are in
[`results/gabi_20261206`](../results/gabi_20261206/README.md). Every
configuration has five repetitions. All four jobs completed on `haskell`;
all 165 timing rows record `PASS`.

| Job | Workload | Parallel units | Allocation for the entire job |
|---|---|---|---|
| 43119 | Strong, 132 months | 1, 2, 4, 8, 16, 32 Dask task threads | 64 logical CPUs, 32 GiB |
| 43132 | Weak, four months/thread | 1, 2, 4, 8, 16, 32 Dask task threads | 64 logical CPUs, 32 GiB |
| 43186 | Weak, four months/process | 1, 2, 4, 8, 16, 32 spawned pool processes | 64 logical CPUs, 32 GiB |
| 43153 | Paired sequential formats, 132 months | One analytical execution at a time | 2 logical CPUs, 1 GiB |

Each scaling sweep is one batch job on one node with a fixed maximum
allocation. Active core counts change within that allocation. Linux CPU
affinity selects distinct physical cores; the pool additionally pins each
worker to its own CPU and records its placement. Numerical-library and
Arrow pools are limited to one thread. Reserved CPUs and active units are
recorded separately.

The experiments were executed from an archive snapshot. Their original
`git_commit` fields are preserved, and recorded Python source hashes match
the code imported in this contribution. Publishing the code does not change
the historical measurement metadata.

## Environment

On the course cluster, start from this repository's root:

```bash
export PATH=/data/software/envs/ospc/bin:$PATH
export OMP_NUM_THREADS=1 OPENBLAS_NUM_THREADS=1 MKL_NUM_THREADS=1 NUMEXPR_NUM_THREADS=1
```

The measured environment used Python 3.12.15, pandas 3.0.6, Dask and
distributed 2026.8.0, and PyArrow 25.0.0. `threadpoolctl` is also required.
For a separate personal Python environment, dependencies are listed in
[`requirements-catchup.txt`](../requirements-catchup.txt). Batch wrappers
explicitly use the shared course environment above; activating a different
environment does not replace that setting.

## Small fresh-clone check

Clone this contribution branch before it is merged, or clone `main` after
merge:

```bash
git clone --branch gabi/verified-dask-weak-parquet-2026-12-06 --single-branch \
  https://github.com/pvallejoieu2024-spec/Groupwork_Parrallel_Data_Analytics.git group8-gabi
cd group8-gabi
export PATH=/data/software/envs/ospc/bin:$PATH
export OMP_NUM_THREADS=1 OPENBLAS_NUM_THREADS=1 MKL_NUM_THREADS=1 NUMEXPR_NUM_THREADS=1

python -m pytest -q \
  tests/test_known_answer.py tests/test_course_dask.py \
  tests/test_course_pool.py tests/test_parquet_benchmark.py \
  tests/test_weak_scaling.py tests/test_dask_scaling.py
```

These 80 small checks use generated fixtures and are intended to finish
within five minutes. The 396 dataset-dependent checks are a separate step
already completed on the original cluster working directory.

For a small end-to-end Dask run, point to the existing shared data rather
than copying the complete dataset into the fresh clone:

```bash
export FLIGHT_DATA_DIR=/home/pc90/Groupwork_Parrallel_Data_Analytics-main/data/OSPC_Flight_Data/raw
python jobs/course_dask_benchmark.py --allow-local --workers 1 2 --months 2 \
  --repetitions 1 --data-dir "$FLIGHT_DATA_DIR" \
  --results-dir "/tmp/gabi-dask-smoke-$(date +%Y%m%d-%H%M%S)"
```

`--allow-local` labels this as a correctness check. Its timings are excluded
from the published performance figures. Data-free pool known-answer checks
are included in the test command above. The separate
`tests/test_dask_known_answer.py` suite validates the process-based Dask
prototype, which starts a local scheduler socket.

## Rebuild figures from the recorded measurements

```bash
python results/gabi_20261206/build_benchmark_figures.py
```

The builder reads the adjacent `cluster-evidence/results` folder, verifies
the saved medians, minima and maxima, and regenerates the three figures and
aggregate CSV/JSON. It reads recorded measurements; it does not launch a new
performance experiment. Whiskers represent the five observed runs'
minimum and maximum.

The active course drivers also generate their own `scaling.png` alongside
their raw timings. `plot_dask_scaling.py` and `plot_weak_scaling.py` are
alternative manifest-format plotting helpers and are covered by tests;
their input format differs from the course drivers' timing CSVs.

## Run a new batch experiment if needed

Coordinate timing with the team. Submit each full sweep separately. The
64-CPU scaling jobs need the entire account allowance, so stop the current
2-CPU Jupyter allocation after submission when the queue reports
`QOSMaxCpuPerUserLimit`. Closing a browser tab alone does not release it.

```bash
# Full Dask strong scaling, fixed 132 months
sbatch jobs/course_dask_job.sh

# Full Dask weak scaling, four months per task thread
MONTHS_PER_WORKER=4 sbatch jobs/course_dask_job.sh

# Full process-pool weak scaling, four months per process
sbatch jobs/course_pool_job.sh

# Paired CSV/Parquet; can run alongside a small Jupyter allocation
sbatch --nodes=1 --ntasks=1 --nodelist=haskell jobs/parquet_job.sh
```

Every new job uses a new result directory. Parquet conversion also uses a
job-specific directory, preserving the original CSVs and other conversions.
The older per-worker pool chains and their recorded results remain a
separate historical series.

## Interpretation limits

- Strong speedup uses the fresh same-job sequential reference. Dask's own
  one-thread reference is also reported.
- Weak efficiency is `T(1) / T(W)`. Four months per unit is approximate:
  source GB per unit grows from 0.354 to 0.397.
- Weak methods ran in separate jobs under different node loads; their
  cross-method differences are descriptive.
- Parallel `read_s` and `compute_s` are task elapsed-time sums. They are
  distinct from wall stages and CPU-time accounting.
- The first one-process pool observation remains in the data. Its startup
  was 9.353 seconds; later one-process startups were 0.937-0.983 seconds.
  The underlying startup subcomponent was not profiled.
- Parquet contains 14 analysis columns; source CSVs have 36. Storage savings
  include projection, encoding and compression. Median-based break-even is
  an estimate for repeated use under these conditions.
- Pre-reading does not establish a cold cache or guarantee cache residency.
- The 13.157-GB CSV dataset fits the new 32-GiB scaling allocations. The
  original workload qualification uses the separate 1-GiB sequential job.

The short `COURSE_GUIDELINES_CHECK.txt` and `COURSE_POOL_UPDATE.txt` files
retain the earlier preparation notes. This guide and the dated result
folder document the completed experiments and current entry points.

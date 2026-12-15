# Experimental Documentation and Reproducibility

[Back to the main README](README.md)

This guide indexes the recorded experiments for Group 8, Airport Congestion and Flight Delay Analysis. Run commands from the repository root on the course cluster, after preparing the dataset as described in the main README. Use the course Python environment (`export PATH=/data/software/envs/ospc/bin:$PATH`). The full dataset contains 132 monthly CSV files (2015–2025), 13.157 GB. Submit one experiment chain at a time; wait for completion before plotting. New jobs receive new IDs; the links and plotting commands below refer to historical results, not future job IDs. Use the new manifests to analyse new runs. The node is shared, so exact runtimes are not guaranteed. Main scaling series use warm-cache methodology, two logical CPUs and 1 GiB per worker/thread unless noted. Speedup uses the recorded sequential median of 102.759 s unless otherwise stated. CPU allocation is not proof of individual worker affinity.

## Contents

- Overview of the repository
- How to download the data
- [1. Sequential baseline](#1-sequential-baseline)
- [2. Baseline profiling](#2-baseline-profiling)
- [3. Single-worker comparison](#3-single-worker-comparison)
- [4. Process Pool strong scaling](#4-process-pool-strong-scaling)
- [5. Process Pool weak scaling](#5-process-pool-weak-scaling)
- [6. Hyperthreading](#6-hyperthreading)
- [7. Dask strong scaling](#7-dask-strong-scaling)
- [8. Dask weak scaling](#8-dask-weak-scaling)
- [9. Original DuckDB strong scaling](#9-original-duckdb-strong-scaling)
- [10. Original DuckDB weak scaling](#10-original-duckdb-weak-scaling)
- [11. CSV versus Parquet](#11-csv-versus-parquet)
- [12. Cold versus warm cache](#12-cold-versus-warm-cache)
- [13. Largest-first file ordering](#13-largest-first-file-ordering)
- [14. DuckDB batch optimisation](#14-duckdb-batch-optimisation)
- [15. Batched DuckDB strong scaling](#15-batched-duckdb-strong-scaling)
- [16. Amdahl and Karp-Flatt analysis](#16-amdahl-and-karp-flatt-analysis)
- [17. Final comparisons](#17-final-comparisons)
- [18. Correctness verification](#18-correctness-verification)
- [Earlier and alternative experiments](#earlier-and-alternative-experiments)
- Generative AI

## Overview of the repository

### Contributor Account Mapping

| Git account | Team member |
|---|---|
| pc04 | Nour Ben Haj Hassine |
| pc21 | Patricia Vallejo |
| pc82 | Sofia Olenick |
| pc37 | Cristina García del Valle |
| pc90 | Gabriela García-Yanes |
| pc34 | Mateo Trujillo |

### Project Organisation

| Folder / File | Purpose |
|---|---|
| [`data/`](data/) | Contains dataset preparation and download scripts. Large datasets are stored locally or on the HPC cluster rather than uploaded to GitHub. |
| [`jobs/`](jobs/) | Contains Python implementations, SLURM batch scripts, experiment submission scripts, and performance analysis tools. |
| [`results/`](results/) | Stores experimental outputs, including execution times, memory usage, benchmark results, performance comparisons, and graphs. |
| [`tests/`](tests/) | Contains tests for dataset validation, correctness verification, and equivalence between implementations. |
| [`development/`](development/) | Contains development materials and preliminary experiments. |
| [`members/`](members/) | Contains team member-related documentation. |
| [`README.md`](README.md) | Provides the project overview, research question, dataset description, setup instructions, and main findings. |
| [`README_experiments.md`](README_experiments.md) | Provides detailed experimental documentation, including implementation scripts, SLURM jobs, execution commands, configurations, results, and reproducibility instructions. |

## How to download the dataset

## Dataset

This project uses the **Bureau of Transportation Statistics (BTS)
Reporting Carrier On-Time Performance dataset**.

- **Source:** [Bureau of Transportation Statistics](https://www.transtats.bts.gov/DL_SelectFields.aspx?gnoyr_VQ=FGJ)
- **Period:** January 2015 – December 2025
- **Files:** 132 monthly CSV files
- **Variables:** 36 selected flight-related variables
- **Format:** CSV

### Option 1: Download the prepared dataset (Recommended)

To avoid downloading each monthly file individually, we provide
the complete dataset as a compressed ZIP file.

https://drive.google.com/file/d/17y1GW_BVLtHeb0Dhkov_tGOPv0usQ9xG/view?usp=sharing

Download and extract the ZIP file into the `data/` directory
of the cloned repository.

The resulting directory structure should look like:

```text
Groupwork_Parrallel_Data_Analytics/
│
├── data/
│   ├── download_flights.py
│   └── OSPC_Flight_Data/
│       └── raw/
│           ├── 2015/
│           ├── 2016/
│           ├── ...
│           └── 2025/
├── jobs/
├── tests/
├── .gitignore
└── README.md
```

### Option 2: Download the data automatically

Alternatively, reproduce the data collection process directly
from the official BTS website:

```bash
python data/download_flights.py
```

## 1. Sequential baseline

**Objective:** Process the dataset sequentially, one month at a time.

**Code and job scripts**

- [jobs/baseline_congestion2.py](jobs/baseline_congestion2.py)
- [jobs/baseline_congestion2_job.sh](jobs/baseline_congestion2_job.sh)

**How to run**

```bash
sbatch --nodelist=haskell jobs/baseline_congestion2_job.sh
```

**Recorded evidence**

- [results/single_worker/41765/timings.csv](results/single_worker/41765/timings.csv)
- [results/single_worker/41765/congestion_summary_132m.csv](results/single_worker/41765/congestion_summary_132m.csv)
- [results/single_worker/41765/congestion_airport_hour_132m.csv](results/single_worker/41765/congestion_airport_hour_132m.csv)

**Key findings:** Reference median 102.759 s comes from the paired job 41765 (section 3), not the standalone submission above.

## 2. Baseline profiling

**Objective:** Characterise CPU, parsing and memory costs.

**Code and job scripts**

- [jobs/profile_baseline_job.sh](jobs/profile_baseline_job.sh)
- [jobs/baseline_congestion2.py](jobs/baseline_congestion2.py)

**How to run**

```bash
sbatch --nodelist=haskell jobs/profile_baseline_job.sh
```

**Recorded evidence**

- [results/profile-baseline-44036.out](results/profile-baseline-44036.out)
- [results/profile/44036](results/profile/44036)

**Key findings:** Full run 88.6 s, 97% CPU utilisation, approximately 371 MiB peak RSS. Separate 12-month profile attributes 57% to pandas.read_csv. strace reports syscall CPU time, not elapsed I/O wait. Primarily CPU-bound under measured conditions.

## 3. Single-worker comparison

**Objective:** Measure process-pool overhead against the sequential baseline in the same allocation.

**Code and job scripts**

- [jobs/parallel_pool.py](jobs/parallel_pool.py)
- [jobs/compare_single_worker_job.sh](jobs/compare_single_worker_job.sh)

**How to run**

```bash
sbatch --nodelist=haskell --cpus-per-task=2 --mem=1G jobs/compare_single_worker_job.sh 5
```

**Recorded evidence**

- [results/single_worker/41765/timings.csv](results/single_worker/41765/timings.csv)
- [results/single_worker/41765/timings_pool.csv](results/single_worker/41765/timings_pool.csv)
- [results/single-worker-41765.out](results/single-worker-41765.out)
- [results/single_worker/41765](results/single_worker/41765)

**Key findings:** Job 41765: 102.76 s sequential vs 102.61 s pool; negligible observed overhead. The separate strong-scaling one-worker result is 106.873 s.

## 4. Process Pool strong scaling

**Objective:** Keep 132 months fixed and vary workers from 1 to 32.

**Code and job scripts**

- [jobs/parallel_pool.py](jobs/parallel_pool.py)
- [jobs/parallel_pool_job.sh](jobs/parallel_pool_job.sh)
- [jobs/submit_pool_scaling.sh](jobs/submit_pool_scaling.sh)
- [jobs/plot_scaling.py](jobs/plot_scaling.py)

**How to run**

```bash
CPUS_PER_WORKER=2 bash jobs/submit_pool_scaling.sh haskell 5
# Regenerate recorded plot after jobs complete
python jobs/plot_scaling.py --submission results/submissions/20261202-170502_haskell_r5_c2.csv
```

**Recorded evidence**

- [results/submissions/20261202-170502_haskell_r5_c2.csv](results/submissions/20261202-170502_haskell_r5_c2.csv)
- [results/scaling/20261202-170502_haskell_r5_c2_summary.csv](results/scaling/20261202-170502_haskell_r5_c2_summary.csv)
- [results/scaling/20261202-170502_haskell_r5_c2.png](results/scaling/20261202-170502_haskell_r5_c2.png)
- [results/scaling/20261202-170502_haskell_r5_c2_correctness.txt](results/scaling/20261202-170502_haskell_r5_c2_correctness.txt)

| Workers | Job ID | Results |
|---:|---:|---|
| 1 | 41766 | [Results](results/pool/41766) |
| 2 | 41767 | [Results](results/pool/41767) |
| 4 | 41768 | [Results](results/pool/41768) |
| 8 | 41769 | [Results](results/pool/41769) |
| 16 | 41770 | [Results](results/pool/41770) |
| 32 | 41771 | [Results](results/pool/41771) |

**Key findings:** Jobs 41766–41771; five repetitions each. 32 workers: 8.431 s, 12.19x speedup, 38.1% efficiency. Two-worker superlinear point should not be attributed to a specific cause without further evidence.

## 5. Process Pool weak scaling

**Objective:** Increase workload proportionally: four months per worker.

**Code and job scripts**

- [jobs/parallel_pool.py](jobs/parallel_pool.py)
- [jobs/parallel_pool_job.sh](jobs/parallel_pool_job.sh)
- [jobs/submit_pool_scaling.sh](jobs/submit_pool_scaling.sh)
- [jobs/plot_weak_scaling.py](jobs/plot_weak_scaling.py)

**How to run**

```bash
MONTHS_PER_WORKER=4 CPUS_PER_WORKER=2 bash jobs/submit_pool_scaling.sh haskell 5
python jobs/plot_weak_scaling.py --submission results/submissions/20261206-194925_haskell_r5_c2_weak4.csv --output-dir results/weak_scaling/
```

**Recorded evidence**

- [results/submissions/20261206-194925_haskell_r5_c2_weak4.csv](results/submissions/20261206-194925_haskell_r5_c2_weak4.csv)
- [results/weak_scaling/pool_weak_scaling_summary.csv](results/weak_scaling/pool_weak_scaling_summary.csv)
- [results/weak_scaling/pool_weak_scaling.png](results/weak_scaling/pool_weak_scaling.png)

| Workers | Job ID | Raw Results |
|---------|--------|-------------|
| 1 | 43354 | [View results](results/pool/43354) |
| 2 | 43355 | [View results](results/pool/43355) |
| 4 | 43356 | [View results](results/pool/43356) |
| 8 | 43357 | [View results](results/pool/43357) |
| 16 | 43358 | [View results](results/pool/43358) |
| 32 | 43359 | [View results](results/pool/43359) |

**Key findings:** Jobs 43354–43359; 2.175 s at one worker to 6.997 s at 32; efficiency 31.1%.

## 6. Hyperthreading

**Objective:** Compare one versus two workers per physical core at equal logical CPU allocations.

**Code and job scripts**

- [jobs/parallel_pool.py](jobs/parallel_pool.py)
- [jobs/parallel_pool_job.sh](jobs/parallel_pool_job.sh)
- [jobs/submit_pool_scaling.sh](jobs/submit_pool_scaling.sh)
- [jobs/plot_hyperthreading.py](jobs/plot_hyperthreading.py)

**How to run**

```bash
CPUS_PER_WORKER=1 WORKERS_LIST="2 4 8 16 32 64" bash jobs/submit_pool_scaling.sh haskell 5
python jobs/plot_hyperthreading.py --main results/submissions/20261202-170502_haskell_r5_c2.csv --extra results/submissions/20261207-192655_haskell_r5_c1.csv
```

**Recorded evidence**

- [results/submissions/20261207-192655_haskell_r5_c1.csv](results/submissions/20261207-192655_haskell_r5_c1.csv)
- [results/hyperthreading/20261202-170502_haskell_r5_c2__20261207-192655_haskell_r5_c1_summary.csv](results/hyperthreading/20261202-170502_haskell_r5_c2__20261207-192655_haskell_r5_c1_summary.csv)
- [results/hyperthreading/20261202-170502_haskell_r5_c2__20261207-192655_haskell_r5_c1_same_cpus.csv](results/hyperthreading/20261202-170502_haskell_r5_c2__20261207-192655_haskell_r5_c1_same_cpus.csv)
- [results/hyperthreading/20261202-170502_haskell_r5_c2__20261207-192655_haskell_r5_c1_same_workers.csv](results/hyperthreading/20261202-170502_haskell_r5_c2__20261207-192655_haskell_r5_c1_same_workers.csv)
- [results/hyperthreading/20261202-170502_haskell_r5_c2__20261207-192655_haskell_r5_c1.png](results/hyperthreading/20261202-170502_haskell_r5_c2__20261207-192655_haskell_r5_c1.png)

**Key findings:** 32 vs 64 workers on 64 logical CPUs: 8.431 vs 8.193 s (2.8% reduction). Ranges overlap; memory and node load differ.

## 7. Dask strong scaling

**Objective:** Compare process and thread schedulers on the fixed dataset.

**Code and job scripts**

- [jobs/dask_congestion.py](jobs/dask_congestion.py)
- [jobs/dask_job.sh](jobs/dask_job.sh)
- [jobs/dask_check_job.sh](jobs/dask_check_job.sh)
- [jobs/submit_dask_scaling.sh](jobs/submit_dask_scaling.sh)
- [jobs/plot_dask_scaling.py](jobs/plot_dask_scaling.py)

**How to run**

```bash
SCHEDULER=processes bash jobs/submit_dask_scaling.sh haskell 5
# Wait for the process chain before submitting threads
SCHEDULER=threads bash jobs/submit_dask_scaling.sh haskell 5
python jobs/plot_dask_scaling.py --submission results/submissions/20261206-215026_haskell_r5_dask_processes.csv --baseline results/single_worker/41765/timings.csv --output-dir results/dask_scaling/
python jobs/plot_dask_scaling.py --submission results/submissions/20261206-223352_haskell_r5_dask_threads.csv --baseline results/single_worker/41765/timings.csv --output-dir results/dask_scaling/
```

**Recorded evidence**

- [results/submissions/20261206-215026_haskell_r5_dask_processes.csv](results/submissions/20261206-215026_haskell_r5_dask_processes.csv)
- [results/submissions/20261206-223352_haskell_r5_dask_threads.csv](results/submissions/20261206-223352_haskell_r5_dask_threads.csv)
- [results/dask_scaling/dask_processes_strong_scaling_summary.csv](results/dask_scaling/dask_processes_strong_scaling_summary.csv)
- [results/dask_scaling/dask_threads_strong_scaling_summary.csv](results/dask_scaling/dask_threads_strong_scaling_summary.csv)
- [results/dask_scaling/dask_processes_strong_scaling.png](results/dask_scaling/dask_processes_strong_scaling.png)
- [results/dask_scaling/dask_threads_strong_scaling.png](results/dask_scaling/dask_threads_strong_scaling.png)

**Key findings:** Processes reach 12.00x at 32 workers; threads peak at 3.16x with 8 workers. Separate historical baseline and shared-node conditions limit causal comparison.

## 8. Dask weak scaling

**Objective:** Measure scaling with four months per process worker.

**Code and job scripts**

- [jobs/dask_congestion.py](jobs/dask_congestion.py)
- [jobs/dask_job.sh](jobs/dask_job.sh)
- [jobs/submit_dask_scaling.sh](jobs/submit_dask_scaling.sh)
- [jobs/plot_weak_scaling.py](jobs/plot_weak_scaling.py)

**How to run**

```bash
SCHEDULER=processes MONTHS_PER_WORKER=4 bash jobs/submit_dask_scaling.sh haskell 5
python jobs/plot_weak_scaling.py --submission results/submissions/dask_weak4_20261208_completed.csv --output-dir results/weak_scaling/
```

**Recorded evidence**

- [results/submissions/dask_weak4_20261208_completed.csv](results/submissions/dask_weak4_20261208_completed.csv)
- [results/weak_scaling/dask_weak_scaling_summary.csv](results/weak_scaling/dask_weak_scaling_summary.csv)
- [results/weak_scaling/dask_weak_scaling.png](results/weak_scaling/dask_weak_scaling.png)

**Key findings:** 3.163 to 8.292 s, 38.1% efficiency. One-worker retry 43853 replaces failed job 43801.

## 9. Original DuckDB strong scaling

**Objective:** Parallelise SQL operations within each monthly file.

**Code and job scripts**

- [jobs/duckdb_congestion.py](jobs/duckdb_congestion.py)
- [jobs/duckdb_job.sh](jobs/duckdb_job.sh)
- [jobs/duckdb_check_job.sh](jobs/duckdb_check_job.sh)
- [jobs/submit_duckdb_scaling.sh](jobs/submit_duckdb_scaling.sh)

**How to run**

```bash
bash jobs/submit_duckdb_scaling.sh haskell 5
```

**Recorded evidence**

- [results/submissions/20261205-194337_haskell_r5_duckdb.csv](results/submissions/20261205-194337_haskell_r5_duckdb.csv)
- [results/duckdb/42978](results/duckdb/42978)
- [results/duckdb/42983](results/duckdb/42983)
- [results/duckdb_check_132m_42977.txt](results/duckdb_check_132m_42977.txt)
- [results/comparison/strong_scaling_comparison.csv](results/comparison/strong_scaling_comparison.csv)

**Key findings:** 32 threads: 43.75 s, 2.35x. Repeated monthly query cycles limit observed scaling.

## 10. Original DuckDB weak scaling

**Objective:** Increase months by four per configured thread.

**Code and job scripts**

- [jobs/duckdb_congestion.py](jobs/duckdb_congestion.py)
- [jobs/duckdb_job.sh](jobs/duckdb_job.sh)
- [jobs/submit_duckdb_scaling.sh](jobs/submit_duckdb_scaling.sh)
- [jobs/plot_weak_scaling.py](jobs/plot_weak_scaling.py)

**How to run**

```bash
MONTHS_PER_THREAD=4 bash jobs/submit_duckdb_scaling.sh haskell 5
python jobs/plot_weak_scaling.py --submission results/submissions/20261205-213324_haskell_r5_duckdb_weak4.csv --output-dir results/weak_scaling/
```

**Recorded evidence**

- [results/submissions/20261205-213324_haskell_r5_duckdb_weak4.csv](results/submissions/20261205-213324_haskell_r5_duckdb_weak4.csv)
- [results/weak_scaling/duckdb_weak_scaling_summary.csv](results/weak_scaling/duckdb_weak_scaling_summary.csv)
- [results/weak_scaling/duckdb_weak_scaling.png](results/weak_scaling/duckdb_weak_scaling.png)

**Key findings:** 2.886 to 42.625 s; 6.8% efficiency. This is the original monthly implementation.

## 11. CSV versus Parquet

**Objective:** Compare sequential analysis of the same 14 required columns and account for conversion cost.

**Code and job scripts**

- [jobs/parquet_benchmark.py](jobs/parquet_benchmark.py)
- [jobs/parquet_job.sh](jobs/parquet_job.sh)

**How to run**

```bash
sbatch --nodelist=haskell jobs/parquet_job.sh
```

**Recorded evidence**

- [results/parquet/43577/parquet_summary.json](results/parquet/43577/parquet_summary.json)
- [results/parquet/43577/timings_formats.csv](results/parquet/43577/timings_formats.csv)
- [results/parquet/43577/conversion_manifest.json](results/parquet/43577/conversion_manifest.json)

**Key findings:** Job 43577: CSV 82.51 s, Parquet 44.49 s; conversion 62.62 s, break-even by second analysis. Compression and column projection both contribute.

## 12. Cold versus warm cache

**Objective:** Measure sensitivity to node page-cache residency with alternating paired runs.

**Code and job scripts**

- [jobs/cold_cache/cold_cache.sh](jobs/cold_cache/cold_cache.sh)
- [jobs/cold_cache/baseline_cold_job.sh](jobs/cold_cache/baseline_cold_job.sh)
- [jobs/cold_cache/cold_vs_warm_job.sh](jobs/cold_cache/cold_vs_warm_job.sh)
- [jobs/baseline_congestion2.py](jobs/baseline_congestion2.py)
- [jobs/parallel_pool.py](jobs/parallel_pool.py)
- [jobs/dask_congestion.py](jobs/dask_congestion.py)
- [jobs/duckdb_congestion.py](jobs/duckdb_congestion.py)

**How to run**

```bash
sbatch --nodelist=haskell jobs/cold_cache/baseline_cold_job.sh
# Submit each following job after the previous one finishes
sbatch --nodelist=haskell --cpus-per-task=2 --mem=1G jobs/cold_cache/cold_vs_warm_job.sh baseline
sbatch --nodelist=haskell --cpus-per-task=64 --mem=32G jobs/cold_cache/cold_vs_warm_job.sh pool 32
sbatch --nodelist=haskell --cpus-per-task=64 --mem=32G jobs/cold_cache/cold_vs_warm_job.sh dask 32
sbatch --nodelist=haskell --cpus-per-task=64 --mem=32G jobs/cold_cache/cold_vs_warm_job.sh duckdb 32
```

**Recorded evidence**

- [results/cold_cache/baseline/44056](results/cold_cache/baseline/44056)
- [results/cold_cache/cold_vs_warm/44103](results/cold_cache/cold_vs_warm/44103)
- [results/cold_cache/cold_vs_warm/44104](results/cold_cache/cold_vs_warm/44104)
- [results/cold_cache/cold_vs_warm/44538](results/cold_cache/cold_vs_warm/44538)
- [results/cold_cache/cold_vs_warm/44539](results/cold_cache/cold_vs_warm/44539)
- [results/cold_cache/cold_vs_warm/45009](results/cold_cache/cold_vs_warm/45009)

**Key findings:** Pool 8.95/8.19 s cold/warm; Dask 9.06/8.42 s; original DuckDB initial 44.66/39.69 s, repeated reference job 45009 45.305/41.420 s. Baseline read time 61.3/58.6 s. Cold means node page cache, not storage-system caches.

## 13. Largest-first file ordering

**Objective:** Test whether scheduling larger months first improves performance.

**Code and job scripts**

- [jobs/parallel_pool.py](jobs/parallel_pool.py)
- [jobs/file_order_job.sh](jobs/file_order_job.sh)
- [jobs/duckdb_congestion.py](jobs/duckdb_congestion.py)
- [jobs/cold_cache/cold_vs_warm_job.sh](jobs/cold_cache/cold_vs_warm_job.sh)

**How to run**

```bash
sbatch --nodelist=haskell --cpus-per-task=32 --mem=16G jobs/file_order_job.sh 16
sbatch --nodelist=haskell --cpus-per-task=64 --mem=32G jobs/file_order_job.sh 32
sbatch --nodelist=haskell --cpus-per-task=64 --mem=32G --export=ALL,DUCKDB_FILE_ORDER=largest-first jobs/cold_cache/cold_vs_warm_job.sh duckdb 32 5
```

**Recorded evidence**

- [results/file_order/45018](results/file_order/45018)
- [results/file_order/45019](results/file_order/45019)
- [results/cold_cache/cold_vs_warm/44984](results/cold_cache/cold_vs_warm/44984)
- [results/duckdb_optimization/summary.csv](results/duckdb_optimization/summary.csv)

**Key findings:** No clear performance benefit; original DuckDB processes months sequentially and parallelises within each month.

## 14. DuckDB batch optimisation

**Objective:** Reduce repeated query cycles by processing multiple months per batch.

**Code and job scripts**

- [jobs/duckdb_batched.py](jobs/duckdb_batched.py)
- [jobs/cold_cache/cold_vs_warm_batched.sh](jobs/cold_cache/cold_vs_warm_batched.sh)
- [jobs/plot_duckdb_optimization.py](jobs/plot_duckdb_optimization.py)
- [tests/check_duckdb_batched.py](tests/check_duckdb_batched.py)

**How to run**

```bash
# Exploratory configurations: submit separately, one cold/warm repetition
B=4 # repeat separately with 12, 33, 44 and 66
sbatch --nodelist=haskell --cpus-per-task=64 --mem=32G --export=ALL,DUCKDB_BATCH_SIZE=$B jobs/cold_cache/cold_vs_warm_batched.sh duckdb 32 1
# Final configuration, five repetitions per cache mode
sbatch --nodelist=haskell --cpus-per-task=64 --mem=32G --export=ALL,DUCKDB_BATCH_SIZE=66 jobs/cold_cache/cold_vs_warm_batched.sh duckdb 32 5
python jobs/plot_duckdb_optimization.py
```

**Recorded evidence**

- [results/cold_cache/cold_vs_warm/44985](results/cold_cache/cold_vs_warm/44985)
- [results/cold_cache/cold_vs_warm/44986](results/cold_cache/cold_vs_warm/44986)
- [results/cold_cache/cold_vs_warm/44987](results/cold_cache/cold_vs_warm/44987)
- [results/cold_cache/cold_vs_warm/45006](results/cold_cache/cold_vs_warm/45006)
- [results/cold_cache/cold_vs_warm/45007](results/cold_cache/cold_vs_warm/45007)
- [results/cold_cache/cold_vs_warm/45008](results/cold_cache/cold_vs_warm/45008)
- [results/cold_cache/cold_vs_warm/45009](results/cold_cache/cold_vs_warm/45009)
- [results/duckdb_optimization/all_runs.csv](results/duckdb_optimization/all_runs.csv)
- [results/duckdb_optimization/summary.csv](results/duckdb_optimization/summary.csv)
- [results/duckdb_optimization/batch_size_comparison.png](results/duckdb_optimization/batch_size_comparison.png)
- [results/duckdb_optimization/memory_tradeoff.png](results/duckdb_optimization/memory_tradeoff.png)
- [results/duckdb_optimization/optimization_comparison.png](results/duckdb_optimization/optimization_comparison.png)

**Key findings:** 66 months is best tested, not a proven optimum. Final 9.296 s cold / 7.228 s warm vs 45.305 / 41.420 s original. Peak RSS approximately 20.20 GiB; fixed 32 GiB allocation, 24 GiB DuckDB limit.

## 15. Batched DuckDB strong scaling

**Objective:** Vary configured threads with fixed batch size 66 and fixed allocation.

**Code and job scripts**

- [jobs/duckdb_batched.py](jobs/duckdb_batched.py)
- [jobs/duckdb_batched_scaling_job.sh](jobs/duckdb_batched_scaling_job.sh)
- [jobs/plot_duckdb_batched_scaling.py](jobs/plot_duckdb_batched_scaling.py)

**How to run**

```bash
sbatch --nodelist=haskell --cpus-per-task=64 --mem=32G jobs/duckdb_batched_scaling_job.sh
python jobs/plot_duckdb_batched_scaling.py
```

**Recorded evidence**

- [results/duckdb_batched_scaling/46245/all_runs.csv](results/duckdb_batched_scaling/46245/all_runs.csv)
- [results/duckdb_batched_scaling/46245/summary.csv](results/duckdb_batched_scaling/46245/summary.csv)
- [results/duckdb_batched_scaling/46245/cache_residency.csv](results/duckdb_batched_scaling/46245/cache_residency.csv)
- [results/duckdb_batched_scaling/46245/batched_strong_scaling.png](results/duckdb_batched_scaling/46245/batched_strong_scaling.png)
- [results/duck-batched-scaling-46245.out](results/duck-batched-scaling-46245.out)

**Key findings:** Job 46245, 30 warm measurements, fixed 64 logical CPUs and 32 GiB. 32 threads: 6.502 s, 15.804x vs baseline; relative efficiency 47.4% vs own one-thread runtime. Not the same allocation methodology as original scaling.

## 16. Amdahl and Karp-Flatt analysis

**Objective:** Fit effective serial fractions and examine scaling losses.

**Code and job scripts**

- [jobs/amdahl_all_versions.py](jobs/amdahl_all_versions.py)
- [jobs/plot_scaling.py](jobs/plot_scaling.py)

**How to run**

```bash
python jobs/amdahl_all_versions.py
```

**Recorded evidence**

- [results/amdahl/amdahl_summary.csv](results/amdahl/amdahl_summary.csv)
- [results/amdahl/karp_flatt.csv](results/amdahl/karp_flatt.csv)
- [results/amdahl/amdahl_fit.png](results/amdahl/amdahl_fit.png)

**Key findings:** Original series effective fractions: pool 5.04%, Dask processes 5.68%, Dask threads 27.3%, original DuckDB 40.87%. These are fitted effective fractions, not direct measurements of serial code. Batched DuckDB is not included in this historical fit.

## 17. Final comparisons

**Objective:** Regenerate the combined strong and weak scaling plots.

**Code and job scripts**

- [jobs/plot_compare_strong.py](jobs/plot_compare_strong.py)
- [jobs/plot_compare_batched.py](jobs/plot_compare_batched.py)
- [jobs/plot_weak_compare.py](jobs/plot_weak_compare.py)

**How to run**

```bash
python jobs/plot_compare_strong.py --baseline results/single_worker/41765/timings.csv --series "Process pool"=results/submissions/20261202-170502_haskell_r5_c2.csv "DuckDB"=results/submissions/20261205-194337_haskell_r5_duckdb.csv "Dask (processes)"=results/submissions/20261206-215026_haskell_r5_dask_processes.csv "Dask (threads)"=results/submissions/20261206-223352_haskell_r5_dask_threads.csv
python jobs/plot_compare_batched.py
python jobs/plot_weak_compare.py results/weak_scaling/pool_weak_scaling_summary.csv results/weak_scaling/dask_weak_scaling_summary.csv results/weak_scaling/duckdb_weak_scaling_summary.csv
```

**Recorded evidence**

- [results/comparison/strong_scaling_comparison.csv](results/comparison/strong_scaling_comparison.csv)
- [results/comparison/strong_scaling_comparison.png](results/comparison/strong_scaling_comparison.png)
- [results/comparison/strong_scaling_with_batched.csv](results/comparison/strong_scaling_with_batched.csv)
- [results/comparison/strong_scaling_with_batched.png](results/comparison/strong_scaling_with_batched.png)
- [results/weak_scaling/weak_scaling_comparison.csv](results/weak_scaling/weak_scaling_comparison.csv)
- [results/weak_scaling/weak_scaling_comparison.png](results/weak_scaling/weak_scaling_comparison.png)

**Key findings:** Original strong scaling: pool 8.43 s, Dask processes 8.56 s, DuckDB 43.75 s. Batched DuckDB 6.502 s in separate fixed-allocation scaling. Paired-cache comparison uses different jobs; small differences are not definitive rankings.

## 18. Correctness verification

**Objective:** Check analytical equivalence and known answers.

**Code and job scripts**

- [tests/test_known_answer.py](tests/test_known_answer.py)
- [tests/check_equivalence.py](tests/check_equivalence.py)
- [tests/compare_outputs.py](tests/compare_outputs.py)
- [tests/check_dask.py](tests/check_dask.py)
- [tests/check_duckdb.py](tests/check_duckdb.py)
- [tests/check_duckdb_batched.py](tests/check_duckdb_batched.py)

**How to run**

```bash
python -m pytest tests/test_known_answer.py -v
python tests/check_equivalence.py --months 2 --workers 2
python tests/check_dask.py --months 2 --workers 2
python tests/check_duckdb.py --months 3 --threads 2
python tests/check_duckdb_batched.py --months 3 --threads 2
python tests/compare_outputs.py --baseline-dir results/single_worker/41765 --pool-dir results/pool/41771 --months 132
```

**Recorded evidence**

- [results/scaling/20261202-170502_haskell_r5_c2_correctness.txt](results/scaling/20261202-170502_haskell_r5_c2_correctness.txt)
- [results/duckdb_check_132m_42977.txt](results/duckdb_check_132m_42977.txt)
- [results/single_worker/41765](results/single_worker/41765)

**Key findings:** Integer counts and delay minutes compared exactly; floating values use relative tolerance 1e-9 and correlation absolute tolerance 1e-6. Saved outputs are checked by configuration; do not imply every repetition was independently checked.

## Earlier and alternative experiments

Additional development scripts, exploratory experiments,
and preliminary results are available in the
[development directory](development/).


## Generative AI

We used Claude (Anthropic) to explain concepts, help write and debug scripts, review results for mistakes, and help draft documentation and the report. All experiments were designed and run by the team on the cluster, and every reported number comes from result files committed to this repository. We checked and corrected all AI-generated code and text.

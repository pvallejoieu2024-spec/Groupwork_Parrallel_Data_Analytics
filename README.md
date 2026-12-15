# OSPC Parallel Data Analytics - Airport Congestion and Flight Delay Analysis

Group project for Operating Systems and Parallel Computing.

This project investigates the relationship between airport congestion and flight departure delays using approximately 70 million US domestic flight records from 2015 to 2025.

The computational objective is to evaluate how different parallel computing approaches improve the performance of large-scale data analytics. We compare a sequential baseline with Process Pool, Dask and DuckDB implementations through experiments conducted on the university's HPC cluster using Slurm.

## Contributor Account Mapping

| Git account | Team member |
|-------------|-------------|
| pc04        | Nour Ben Haj Hassine |
| pc21        | Patricia Vallejo |
| pc82        | Sofia Olenick |
| pc37        | Cristina García del Valle |
| pc90        | Gabriela García-Yanes |
| pc34       | Mateo Trujillo |


**Project organisation:**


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

## Running the Project

All commands must be executed from the root directory of the cloned repository.

### Dataset Preparation and Workload Characterization

### Project files

| File | Purpose |
| --- | --- |
| `data/download_flights.py` | Downloads and prepares the monthly BTS datasets. |
| `tests/test_data.py` | Validates the completeness and consistency of the dataset. |
| `tests/measure_data_size.py` | Measures the dataset size and compares the memory footprint of both baseline implementations. |
| `results/data_size_132m.txt` | Stores the workload characterization results. |

The final sequential implementation is `jobs/baseline_congestion2.py`.

The previous implementation, `development/previous_baselines/baseline_congestion.py`, is retained for historical comparison and workload characterization, but is not used as the reference implementation for the final parallel experiments.

### Step 1: Navigate to the project directory

```bash
cd Groupwork_Parrallel_Data_Analytics
```

On the HPC cluster, use the course Python environment:

```bash
export PATH=/data/software/envs/ospc/bin:$PATH
```

Make sure the dataset is available in the directory specified in the Dataset section above.

### Step 2: Validate the dataset

Before running the analysis, verify that all 132 monthly CSV files from 2015 to 2025 are present and correctly formatted.

```bash
python -m pytest tests/test_data.py -v
```

Three tests are performed for each monthly file:

- File existence and nonempty content.
- Presence of the 36 required columns.
- Consistency of the year and month of the flight records.

The expected result is:

```text
396 passed
```

This ensures that all implementations use a consistent input dataset.

### Step 3: Measure the dataset size

To verify the total size of the CSV dataset on disk, run:

```bash
python tests/measure_data_size.py
```

To additionally estimate the in-memory footprint of both baseline implementations, run:

```bash
python tests/measure_data_size.py --in-memory
```

#### Measured results

| Metric | Result |
| --- | ---: |
| Dataset period | 2015–2025 |
| Monthly CSV files | 132 |
| Flights reported | 70,081,045 |
| Columns stored per CSV | 36 |
| Total bytes | 13,156,659,351 |
| Dataset size (GB) | 13.157 GB |
| Dataset size (GiB) | 12.253 GiB |
| Estimated memory footprint (5 columns) | Approx. 1,004 MiB |
| Estimated memory footprint (14 columns) | Approx. 3,009 MiB |

The historical memory measurements are stored in `results/data_size_132m.txt`.

The in-memory footprint is calculated by summing the memory usage of each monthly DataFrame using pandas `memory_usage(deep=True)`.

Both memory estimates are calculated over the same 132-month dataset to ensure a consistent comparison between the initial and final baseline implementations.

These values represent cumulative estimated DataFrame memory usage, not the peak memory consumption of the running program.

### Step 4: Workload evolution

During the development of the project, we expanded both the temporal coverage of the dataset and the number of variables analyzed.

| Characteristic | Initial implementation | Final implementation |
| --- | --- | --- |
| Dataset period | 2023–2025 | 2015–2025 |
| Monthly CSV files | 36 | 132 |
| Columns used by the baseline | 5 | 14 |
| Analysis scope | Basic congestion analysis | Extended congestion and delay analysis |

The number of monthly files increased by approximately 3.67 times.

When comparing both baseline implementations over the same 132-month dataset, the estimated cumulative memory footprint increased by approximately three times.

The workload was expanded to:

- Provide a larger and more representative dataset.
- Evaluate parallel computing techniques on a more substantial workload.
- Extend the analytical scope by incorporating additional flight delay and congestion variables.

The initial baseline and its measurements are preserved to document the evolution of the project and justify these design decisions.

All final parallel implementations are evaluated against `jobs/baseline_congestion2.py`.

### Workload size criterion (Section 3.1)

The project follows the memory-based workload criterion specified in the project brief.

The complete CSV dataset occupies 12.253 GiB on disk, and the estimated cumulative DataFrame memory footprint of the final baseline is approximately 2.94 GiB.

The sequential baseline is allocated 1 GiB of memory in its Slurm job. Loading the complete workload into memory simultaneously would therefore exceed the allocated memory.

To address this constraint, the sequential baseline processes the data month by month and aggregates the intermediate results.

This approach allows the complete dataset to be processed within the allocated memory budget and provides a natural basis for parallelization, as monthly files can be processed independently.

The actual peak memory consumption, execution time and resource allocation are documented alongside the HPC benchmark results.

### Workload characterization: CPU-bound or I/O-bound? (Section 3.2)

The baseline's `read_s` measures `pandas.read_csv`, which both **reads**
the CSV files and **parses** their text into numbers, so on its own it
cannot say whether the program waits for the disk or works on the CPU.
`jobs/profile_baseline_job.sh` separates the two with operating-system
tools, using the same resources as the experiments (2 Slurm CPUs = 1
physical core, 1 GiB), after reading every CSV file once
(`jobs/warm_cache.sh`). With 1 GiB, however, only about 0.7 GB of the
13 GB can stay in the page cache (see "Page cache and memory limit"
below), so most of the data still comes from the storage.

Measurements on 9 December 2026: job 44036 on **haskell**, the node of
the final experiments (node load 22.5 at the start), and job 44017 on
**fortran** as a reference with an almost idle node (load 2.4):

| Tool | Measurement | haskell (44036) | fortran (44017) |
|---|---|---:|---:|
| `/usr/bin/time -v`, 132 months | Elapsed time | 88.6 s | 81.0 s |
| | User time + system time | 76.9 s + 9.5 s | 69.8 s + 3.2 s |
| | CPU usage | **97%** | **90%** |
| | Voluntary / involuntary context switches | 6,698 / 6,742 | 2,258 / 8,567 |
| | Maximum resident memory (of 1 GiB) | 371 MiB | 367 MiB |
| `cProfile`, 12 months | Time inside `pandas.read_csv` | 4.8 of 8.4 s (**57%**) | 5.4 of 8.4 s (**65%**) |
| `strace -c -f`, 12 months | Kernel CPU time in system calls (not waiting time) | see the `.out` file | about 0.05 s (**< 1%**); `read`: 6,093 calls, 0.013 s |
| `jobs/warm_cache.sh` | First read of the 13.157 GB | 16.8 s (0.784 GB/s) | 33.4 s (0.394 GB/s) |

The first read on haskell is probably not fully cold: the team had been
running its experiments on haskell for days, so part of the data was
likely still in that node's page cache. On 1 December, the same read on
haskell took 77.7 s.

**Conclusion.** The sequential baseline is **CPU-bound** on both nodes:
the processor is busy 97% (haskell) and 90% (fortran) of the elapsed
time, so the process spends very little time waiting. More than half of
the time is spent in `pandas.read_csv`, and since the process is almost
never waiting, that time is mostly **parsing** the text. This holds even
though most of the data comes from the storage and not from the page
cache (1 GiB per job): the storage delivers data faster (0.4-0.8 GB/s
in the first reads above) than one process parses it (about 0.25 GB/s:
13 GB in about 52 s of `read_s`), and the operating system reads ahead
while pandas parses. `strace -c` agrees but does not prove it on its
own: it reports the CPU time spent inside system calls, not the time the
process is blocked waiting for them.
Parsing is independent for each monthly file, which is why the months
can be split among workers; how far this scales on haskell is analysed
in "Verified benchmark results".

`strace` slows the program down, so only its counts and relative shares
are meaningful, and `strace -c` reports CPU time inside system calls, not
time spent waiting for them. To run the profiling (from the repository root):

```bash
sbatch --nodelist=<NODE> jobs/profile_baseline_job.sh
cat results/profile-baseline-<JOB_ID>.out
```



### Page cache and memory limit: cold vs warm cache

**What we found (job 44056, haskell, 9 December 2026, node load about 5).**
`jobs/cold_cache/baseline_cold_job.sh` evicts the dataset from the page
cache before every repetition (`jobs/cold_cache/cold_cache.sh`,
`posix_fadvise(DONTNEED)`, no administrator rights needed; it only
affects our files) and measures with `fincore` how much of the dataset
is cached before and after the eviction:

| | Cached bytes of the 13.157 GB dataset |
|---|---:|
| Before each eviction, i.e. right after a full run that read every file | 0.73-0.75 GB (**about 6%**) |
| After each eviction | 0 |

Even right after reading all 13 GB, only about 0.75 GB stays cached. The
page cache counts against the job's memory limit (cgroup): with 1 GiB,
and about 0.37 GB used by the process, only about 0.7 GB is left for
cached file data. Consequences:

- **With 1 GiB (baseline, pool with 1 worker), "warm" and "cold" are
  almost the same:** about 94% of the data comes from the storage either
  way. The cold baseline took 80.3 s (median of 5; 79.4-81.2 s), with
  `compute_s` = 27.8 s, the same as in the quiet pilot, so the difference
  with the warm medians measured on other days (102.8 s) comes from the
  node load on those days, not from the cache.
- **With W GiB (pool with W workers), more of the dataset fits in the
  cache:** with 32 workers (32 GiB) all 13 GB fit. So in the warm runs,
  the configurations with many workers read from memory and those with
  few workers mostly from the storage, which favours the larger
  configurations in the strong-scaling comparison.
- **Expected effect of a cold cache:** one process parses about
  0.25 GB/s, slower than the storage (0.4-0.8 GB/s), so the baseline
  barely notices a cold cache. 32 workers would parse about 8 GB/s, far
  more than the storage delivers, so with a cold cache and many workers
  the storage should become the bottleneck.

**Experiment: cold vs warm in the same job.**
`jobs/cold_cache/cold_vs_warm_job.sh` runs cold and warm repetitions in
the same job, alternating which mode goes first, so that both run under
the same conditions, and records the cached bytes before every run
(`cache_residency.csv`). Same resources as the main series:

```bash
# Baseline: 1 physical core, 1 GiB
sbatch --nodelist=haskell --cpus-per-task=2 --mem=1G jobs/cold_cache/cold_vs_warm_job.sh baseline
# Process pool, 32 workers: 64 CPUs, 32 GiB
sbatch --nodelist=haskell --cpus-per-task=64 --mem=32G jobs/cold_cache/cold_vs_warm_job.sh pool 32
# Dask (processes scheduler), 32 workers, and DuckDB, 32 threads: same resources
sbatch --nodelist=haskell --cpus-per-task=64 --mem=32G jobs/cold_cache/cold_vs_warm_job.sh dask 32
sbatch --nodelist=haskell --cpus-per-task=64 --mem=32G jobs/cold_cache/cold_vs_warm_job.sh duckdb 32
```

The raw timings of every run are saved in
`results/cold_cache/cold_vs_warm/<JOB_ID>/{cold,warm}/` and the cached
bytes before each run in `results/cold_cache/cold_vs_warm/<JOB_ID>/cache_residency.csv`.

**Results, baseline** (job 44103, haskell, 9 December 2026, node load
34-42, 2 Slurm CPUs and 1 GiB, 5 repetitions per mode, order alternated):

| Repetition | Order | Cached before the run (cold / warm) | `read_s` cold | `read_s` warm | `total_s` cold | `total_s` warm |
|---|---|---|---:|---:|---:|---:|
| 1 | cold first | 0% / 8% | 61.5 s | 60.9 s | 104.0 s | 103.2 s |
| 2 | warm first | 0% / 8% | 62.6 s | 61.5 s | 111.7 s | 112.3 s |
| 3 | cold first | 0% / 8% | 61.3 s | 58.6 s | 107.3 s | 92.9 s |
| 4 | warm first | 0% / 8% | 58.8 s | 57.0 s | 96.5 s | 87.4 s |
| 5 | cold first | 0% / 8% | 59.0 s | 57.3 s | 97.0 s | 94.0 s |
| **Median** | | | **61.3 s** | **58.6 s** | **104.0 s** | **94.0 s** |

- A "warm" run of the baseline finds only **8%** of the dataset in the
  page cache (about 1 GB of 13.157 GB), because the cache counts against
  the job's 1 GiB memory limit; a cold run finds 0%.
- Reading with a cold cache was slower in all 5 repetitions, but only by
  0.6-2.7 s (median **+1.7 s, about 3%** of `read_s`), consistent with
  the 8% of the data that a warm run finds in memory.
- The total times vary far more (87-112 s), in both modes, because the
  **computing time varies with the node load**: `compute_s`, the same
  work in every run, ranged from 30.2 to 50.7 s. The difference between
  the cold and warm medians of `total_s` (10 s) therefore comes mostly
  from `compute_s`, not from reading. This is why cold and warm had to
  be measured in the same job, alternated.
- **Conclusion for the baseline:** with 1 GiB per job, a cold cache
  barely matters (about 3% of the reading time). One process is limited
  by parsing, not by the storage.

**Results, process pool with 32 workers** (job 44104, haskell,
9 December 2026, 64 Slurm CPUs and 32 GiB, 5 repetitions per mode,
order alternated). Here a warm run finds **100%** of the dataset in the
page cache and a cold run 0%:

| Repetition | Order | `total_s` cold | `total_s` warm | Cold - warm |
|---|---|---:|---:|---:|
| 1 | cold first | 8.95 s | 7.23 s | +1.72 s |
| 2 | warm first | 8.24 s | 7.76 s | +0.48 s |
| 3 | cold first | 8.86 s | 8.26 s | +0.60 s |
| 4 | warm first | 9.24 s | 8.19 s | +1.05 s |
| 5 | cold first | 10.94 s | 10.41 s | +0.53 s |
| **Median** | | **8.95 s** | **8.19 s** | **+0.76 s (about 9%)** |

- The cold run was slower in all 5 repetitions, by 0.5-1.7 s; the
  medians differ by **0.76 s, about 9%**. Repetition 5 was slower in both
  modes (probably a load peak on the node), which the pairing absorbs.
- With a cold cache, the 32 workers read and processed the 13.157 GB at
  about **1.5 GB/s**, much faster than a single sequential read
  (0.4-0.8 GB/s with `cat`): the storage delivers more when 32 files are
  read in parallel. With everything in memory, the pool reached only
  about **1.6 GB/s**. So, contrary to what we expected, the storage does
  not become the bottleneck at 32 workers; what limits the pool is the
  parsing itself, the distribution of 132 months over 32 workers and the
  load of the node.

**Conclusion (instructor's question: is a cold cache very heavy?).** No.
With the baseline (1 GiB), a cold cache adds about 3% to the reading time,
because even a "warm" run finds only 8% of the data in memory. With the
process pool and 32 workers (32 GiB), where warm means 100% in memory, a
cold cache adds about 9% to the total time (8.95 s vs 8.19 s). The
storage delivers data faster than the program can parse it, even with 32
workers. It also means that the cache advantage of the configurations
with more memory in the strong-scaling series is small: at most about 9%
at 32 workers.

**Results, Dask (processes scheduler, 32 workers; job 44538) and DuckDB
(32 threads; job 44539)**, haskell, 10 December 2026, node load 5-29,
same resources (64 Slurm CPUs, 32 GiB), 5 repetitions per mode, order
alternated. A warm run finds 100% of the dataset in the page cache, a
cold run 0%.

| Repetition | Order | Dask cold | Dask warm | DuckDB cold | DuckDB warm |
|---|---|---:|---:|---:|---:|
| 1 | cold first | 19.39 s | 8.20 s | 44.57 s | 39.72 s |
| 2 | warm first | 9.06 s | 8.54 s | 44.12 s | 39.76 s |
| 3 | cold first | 9.00 s | 8.47 s | 45.71 s | 39.25 s |
| 4 | warm first | 9.34 s | 8.42 s | 45.52 s | 39.69 s |
| 5 | cold first | 8.82 s | 8.38 s | 44.66 s | 39.54 s |
| **Median** | | **9.06 s** | **8.42 s** | **44.66 s** | **39.69 s** |

- **Dask:** a cold cache adds 0.65 s (about 8%), like the process pool.
  The first cold run of the job took 19.4 s, twice the others: our
  eviction empties the node's page cache, but not the caches of the
  cluster's storage system, so the first read of the job was colder than
  the next ones. The medians are not affected by this single run.
- **DuckDB:** a cold cache adds 4.98 s (about 13%). DuckDB's reading phase
  is longer than in the other versions: 29.5 s cold vs 24.5 s warm
  (medians, +20%), while its computing time is the same in both modes
  (about 15.0 s). Repetitions are very stable (cold 44.1-45.7 s, warm
  39.3-39.8 s).

**Summary: cold vs warm cache for each method** (medians, same job,
alternated; the baseline compares `read_s` because its total time is
dominated by the load of the node):

| Method (resources) | Dataset in cache, warm | Cold | Warm | Cold - warm |
|---|---:|---:|---:|---:|
| Sequential baseline (1 core, 1 GiB) | 8% | `read_s` 61.3 s | `read_s` 58.6 s | +1.7 s (**+3%**) |
| Process pool, 32 workers (32 GiB) | 100% | 8.95 s | 8.19 s | +0.76 s (**+9%**) |
| Dask processes, 32 workers (32 GiB) | 100% | 9.06 s | 8.42 s | +0.65 s (**+8%**) |
| DuckDB, 32 threads (32 GiB) | 100% | 44.66 s | 39.69 s | +4.98 s (**+13%**) |

**Overall conclusion.** A cold page cache is not a heavy cost for any of
the four methods: it makes them 3-13% slower. The reason is that the
cluster's storage delivers the data faster than the methods can parse
it (one process parses about 0.25 GB/s; 32 workers process the 13 GB at
about 1.5 GB/s from a cold cache). DuckDB is the most affected in
absolute terms (+5 s), because reading the CSV files is the largest
part of its run. Our "cold" means cold in the node's page cache: the
storage system's own caches are outside our control, which is why the
very first cold read of a job can be slower (Dask, repetition 1).

## Quick test (less than 5 minutes)

To check that everything works before using the cluster, run a small
configuration (2 months) from the repository root. It needs only the
January and February 2015 files.

```bash
# Known answer: baseline and pool on a tiny hand-made dataset (no data needed)
python -m pytest tests/test_known_answer.py -v

# Correctness: the process pool must give the same results as the baseline
python tests/check_equivalence.py --months 2 --workers 2

# Sequential baseline and process pool on 2 months
python jobs/baseline_congestion2.py --months 2 --results-dir results/quick_test
python jobs/parallel_pool.py --months 2 --workers 2 --results-dir results/quick_test

# Compare the result tables saved by both versions
python tests/compare_outputs.py results/quick_test --months 2
```

The last command must end with
`PASSED: the pool output matches the baseline output.`
If your data is not in `data/OSPC_Flight_Data/raw`, add
`--data-dir <path>` to every command (or set the `FLIGHT_DATA_DIR`
environment variable).

## Experimental methodology (revised after the instructor's feedback)

### What changed and why

| Feedback | Change |
|---|---|
| The baseline had 512 MiB and the pool 24 GiB whatever the number of workers, which could favour the pool through the page cache. | Every configuration gets **1 CPU and 1 GiB of memory per worker**: baseline 1 GiB, pool with W workers W CPUs and W GiB. The job scripts stop with an error if Slurm gives a different allocation. |
| Compare the baseline and the pool with one worker under the same conditions. | `jobs/compare_single_worker_job.sh` runs both in the **same job** (1 CPU, 1 GiB), alternating which one runs first in each repetition, so neither always benefits from files already cached. |
| Speedup must use the sequential baseline as the reference. | `jobs/plot_scaling.py` divides the **median time of the sequential baseline** by the median time with W workers. The pool with one worker is reported separately, to measure the overhead of the pool. |
| Report how much data each run processes. | Every timing row records `csv_gb` (GB of CSV read, 10⁹ bytes) and `throughput_gb_s`. |
| All runs must be on the same hardware and not overlap. | `jobs/submit_pool_scaling.sh` submits every configuration to **one node** (`--nodelist`) as a **chain**: each job starts only after the previous one has finished. |
| Whichever version runs first reads the files from disk; the others find them in the page cache (found in the pilot, see Results). | Every job first reads all the CSV files once, untimed (`jobs/warm_cache.sh`), and prints the time of that first read. **Correction (9 Dec):** the page cache counts against each job's memory limit, so with 1 GiB only about 0.7 GB of the 13 GB stays cached and the warm-up only makes the runs with many workers (W GiB) really warm. See "Page cache and memory limit". |
| Record the load before and after each run. | Every timing row records `load_1min_before` and `load_1min_after` (1-minute load average of the node). |
| Check the CPU topology. | Every job prints its conditions (`jobs/log_conditions.sh`): node, allocated CPU IDs, the physical core each CPU belongs to, memory, load, Git commit, Python and pandas versions. `jobs/check_node_job.sh` does the same before the experiments. |

### Files

| File | Purpose |
|---|---|
| `jobs/baseline_congestion2.py` | Sequential baseline (132 months, month by month). |
| `jobs/parallel_pool.py` | Process pool: one month per task; imports the analysis code from the baseline, so both compute the same thing. |
| `jobs/log_conditions.sh` | Prints the experimental conditions at the start of every job. |
| `jobs/warm_cache.sh` | Reads every CSV once before the measurements (warm page cache) and reports the cold-read time. |
| `jobs/check_node_job.sh` | Short job to inspect a node's CPU topology and load before the experiments. |
| `jobs/compare_single_worker_job.sh` | Baseline vs pool with 1 worker in the same job (1 CPU, 1 GiB), then checks that both outputs match on the full dataset. |
| `jobs/parallel_pool_job.sh` | Pool with W workers (W CPUs, W GiB), 5 repetitions. |
| `jobs/submit_pool_scaling.sh` | Submits the single-worker comparison and the pool with 1, 2, 4, 8, 16 and 32 workers as a chain on one node, and saves the job IDs in `results/submissions/`. |
| `jobs/plot_scaling.py` | Reads the jobs of one submission and produces the strong-scaling table and plot. |
| `tests/check_equivalence.py` | Baseline vs pool on a small input (run before every experiment). |
| `tests/compare_outputs.py` | Baseline vs pool on the result tables saved by a full run. |
| `tests/test_known_answer.py` | Known-answer test: baseline and pool on a hand-made 2-month dataset (6 flights) whose results were computed by hand (cancelled flight, missing taxi-out, invalid hour, correlation). No data needed. |
| `jobs/profile_baseline_job.sh` | Workload characterisation of the baseline: `/usr/bin/time -v` (132 months), `cProfile` and `strace -c` (12 months), plus the cold-read time. |

### Equivalence rules

Counts and minute totals are integers and must be **exactly** equal.
Shares, means and the correlation are floating-point numbers and must be
equal within a relative tolerance of 10⁻⁹: adding the monthly results in
a different order can change only the last digits of a floating-point
sum. The correlation is saved rounded to 6 decimals, so it is compared
within 10⁻⁶.

### Notes on the analysis

- **Missing departure delays.** The baseline counts as valid departures
  only flights that are not cancelled and have `DEP_DEL15` equal to 0 or 1.
  BTS derives `DEP_DEL15` from `DEP_DELAY`, so these flights always have a
  departure delay: in 2023-2025 (20,641,445 valid departures) none has
  `DEP_DELAY` missing, so filling missing minutes with 0 does not change
  any delay result. It only matters for the delay-cause columns, which are
  empty when there is no delay (0 minutes is then correct), and taxi-out,
  whose mean uses only the flights where it is known.
- **Delay causes.** The BTS cause columns (carrier, weather, NAS, security,
  late aircraft) explain **arrival** delays of 15 minutes or more, not
  departure delays. The cause shares reported per departure airport and
  hour are therefore the causes of the arrival delays of the flights that
  departed there, not the causes of their departure delays.
- **Measured times.** `read_s` is the time of `pandas.read_csv`: reading
  the file **and parsing** it. `compute_s` is the grouping and aggregation.
  Writing the result tables is not included in `total_s`.

### How to run the experiments on the cluster

All commands from the repository root, in the JupyterLab terminal.
First use the course's Python environment (the jobs use the same one);
the system Python of the terminal has no pandas or matplotlib.
Run this in every new terminal:

```bash
export PATH=/data/software/envs/ospc/bin:$PATH
```

```bash
# 0. Latest code and the full dataset (see "Dataset")
git pull --ff-only origin main
python -m pytest tests/test_data.py -q         # 396 passed

# 1. Choose a node and inspect it
sinfo -N -l                                     # nodes and their state
sbatch --nodelist=<NODE> jobs/check_node_job.sh
cat results/check-node-<JOB_ID>.out

# 2. Pilot: 1 repetition of every configuration
bash jobs/submit_pool_scaling.sh <NODE> 1
#    (one full physical core per worker instead of one hardware thread:
#     CPUS_PER_WORKER=2 bash jobs/submit_pool_scaling.sh <NODE> 1)
squeue --me                                     # wait until the chain is finished
python jobs/plot_scaling.py --submission results/submissions/<pilot file>.csv

# 3. Main experiment: 5 repetitions, one physical core per worker
#    (2 Slurm CPUs per worker, 1 GiB per worker; decided with the instructor)
CPUS_PER_WORKER=2 bash jobs/submit_pool_scaling.sh <NODE>
#    or start the chain at night, when the node is usually quieter:
#    BEGIN=03:00 CPUS_PER_WORKER=2 bash jobs/submit_pool_scaling.sh <NODE>
python jobs/plot_scaling.py                     # uses the latest submission with 5 repetitions

#    If some jobs of a chain fail (e.g. a storage I/O error), repeat only
#    those worker counts on the same node and analyse both submissions together:
#    INCLUDE_SINGLE=0 WORKERS_LIST="1 2 4" CPUS_PER_WORKER=2 bash jobs/submit_pool_scaling.sh <NODE>
#    python jobs/plot_scaling.py --submission results/submissions/<first>.csv results/submissions/<repeat>.csv

# 3b. Extra experiment: one hardware thread per worker (two workers per core),
#     up to 64 workers on 64 CPUs. Shows what the second hardware thread of
#     each core adds to a workload dominated by CSV parsing.
#     Submit it only after the main experiment has finished (same node).
#     W=1 is left out: with 1 CPU a worker already gets a whole core, the
#     same as in the main series. This keeps the chain at 7 jobs, within the
#     limit of 8 submitted jobs (the JupyterLab session counts as one).
CPUS_PER_WORKER=1 WORKERS_LIST="2 4 8 16 32 64" bash jobs/submit_pool_scaling.sh <NODE>

# 3c. Weak scaling: the problem grows with the number of workers,
#     4 months per worker (1 worker: 4 months ... 32 workers: 128 months),
#     same conditions as the main experiment (2 CPUs and 1 GiB per worker,
#     same node, chain of jobs, cache warm-up, load before and after).
#     Submit it only when no other experiment of the team is running on
#     that node, so that the experiments do not slow each other down.
MONTHS_PER_WORKER=4 CPUS_PER_WORKER=2 bash jobs/submit_pool_scaling.sh <NODE>
#     Results: results/pool/<JOB_ID>/timings_pool.csv for the jobs listed in
#     results/submissions/<date>_<node>_r5_c2_weak4.csv. Ideal weak scaling:
#     the same run time for every W; weak-scaling efficiency = T(1) / T(W).

# 3d. Workload characterisation of the baseline (same node, same resources)
sbatch --nodelist=<NODE> jobs/profile_baseline_job.sh
cat results/profile-baseline-<JOB_ID>.out

# 4. Peak memory measured by Slurm for every job of the experiment
sacct -j <JOB_IDS separated by commas> --format=JobID,JobName,AllocCPUS,ReqMem,MaxRSS,Elapsed,State
```

Results are saved per job, so new runs never mix with old ones:

```text
results/
├── submissions/<date>_<node>_r<reps>_c<cpus per worker>.csv   job IDs of each submission
├── single_worker/<JOB_ID>/                    baseline + pool(1) timings and result tables
├── pool/<JOB_ID>/                             pool(W) timings and result tables
├── scaling/<submission>_summary.csv           strong-scaling table
├── scaling/<submission>.png                   strong-scaling plot
└── *.out                                      Slurm logs with the experimental conditions
```

Older result files (`timings.csv`, `timings_pool.csv`,
`strong_scaling_pool.png`, `congestion_*_36m.csv` and the `v2/` folder),
now in `development/preliminary_experiments/`, come from the
**previous methodology** (512 MiB for the baseline and
24 GiB for the pool whatever the number of workers, speedup against the
pool with one worker). They are kept for reference only and are not used
in the revised analysis.

### Decisions agreed with the instructor (1 December 2026)

- **Main series: 2 Slurm CPUs per worker**, so that each worker has its
  own physical core (the cluster allocates whole cores: a job that asks
  for 1 CPU gets both hardware threads of one core). The baseline also
  gets 2 CPUs. Memory stays at **1 GiB per worker** (`--mem=<W>G`, not
  `--mem-per-cpu`, which would double it). 32 workers = 64 CPUs.
- **Extra experiment: 1 CPU per worker** (two workers share each core),
  up to 64 workers on 64 CPUs, to measure what the second hardware thread
  of each core adds. The pilot on julia (jobs 38293-38299, 26 Nov 2026,
  1 repetition) was the first run of this comparison.
- **Node: fortran or haskell, not julia.** Other teams measured julia
  13-16% slower than the other two nodes, and its load was about 200 on
  17 November. All final runs use the same node.
- **The load of the node is recorded before and after every run.**

## Verified benchmark results

The final strong-scaling comparison used the same 132-month dataset on
`haskell`, with five repetitions per configuration. Speedup is measured
relative to the sequential pandas median of 102.76 s.

| Method | Configuration | Median runtime | Speedup |
|---|---:|---:|---:|
| Sequential pandas | 1 process | 102.76 s | 1.00× |
| Process pool | 1 worker | 106.87 s | 0.96× |
| Process pool | 32 workers | 8.43 s | 12.19× |
| Dask processes | 32 workers | 8.56 s | 12.00× |
| DuckDB | 32 threads | 43.75 s | 2.35× |

The one-worker process pool took 4.11 s longer by median than sequential
pandas. See the [full strong-scaling comparison](results/comparison/strong_scaling_comparison.png)
for all configurations and timing ranges.

## Pilot runs and troubleshooting

- Node and CPU topology (`jobs/check_node_job.sh`, job 38288, 26 Nov 2026):
  the check ran on **julia**, which has 2 × AMD EPYC 9745
  (2 sockets × 128 cores × 2 hardware threads = 512 Slurm CPUs) and
  2 NUMA nodes, like fortran and haskell. The final runs were later moved
  to fortran or haskell (see "Decisions agreed with the instructor").
  **Slurm allocates CPUs as pairs of hardware threads of the same core:**
  a job that asked for 4 CPUs got CPUs 4, 5, 260 and 261, which are only
  physical cores 4 and 5. So `--cpus-per-task=W` gives W/2 physical
  cores, and with one CPU per worker, two workers share each core.
  `CPUS_PER_WORKER=2` gives every worker its own physical core (32 workers
  = 64 CPUs, our limit). A 16-CPU GPU job of another user was also running
  on julia during this check, so every run records the load of the node.
- **Pilot** (submission `20261126-134031_julia_r1_c1`, jobs 38293-38299,
  node julia, 1 repetition, 1 CPU per worker, no cache warm-up):
  - **1 GiB per worker is enough:** peak memory 360 MiB for the baseline
    and about 270 MiB per pool worker.
  - **Equivalence on the full dataset (132 months, 13.157 GB): PASSED**
    (`tests/compare_outputs.py`, job 38293).
  - **Page cache effect:** in the same job and with the same resources, the
    baseline (run first) took 116.0 s and the pool with one worker (run
    second) 82.0 s. The computing time was the same (28.1 s vs 27.8 s);
    the whole difference was reading the CSV files: 87.4 s vs 53.8 s.
    We first attributed this to the job's page cache and added a cache
    warm-up to every job (`jobs/warm_cache.sh`). **Correction (9 Dec):**
    a 1 GiB job can keep only about 0.7 GB of the 13 GB in its page cache
    (job 44056, see "Page cache and memory limit"), so this difference did
    not come from the job's page cache, but from the storage system (its
    own caching or a change in its load), which we cannot control.
    `read_s` measures `pandas.read_csv`, which **reads and parses** the
    text; the OS-level profiling job (`jobs/profile_baseline_job.sh`)
    later showed that the baseline is CPU-bound (parsing).
  - **Two workers on one core:** with 1 CPU per worker, the pool with 2
    workers got a single physical core and was only 1.19x faster than
    the pool with 1 worker (80.9 s to 68.3 s), while 4 workers (2 cores)
    were 2.26x faster. This is why the main series uses 2 CPUs per worker.
- **First main run on haskell, discarded as main series** (submission
  `20261201-172952_haskell_r5_c2`, jobs 41302-41308, 1 Dec 2026,
  2 CPUs per worker, cache warm-up). The node load rose from about 100 to
  about 200 during the runs, and every time was several times longer than
  in the pilot: baseline median 368.9 s (pilot on julia: 116.0 s); pool
  with 1 worker 416.2 s. The **computing time** of the pool with 1 worker,
  which does not touch the disk, went from 28 s (pilot) to about 165 s,
  so the cores were shared with other jobs (the cluster can place up to
  two jobs on the same cores), not only the disk. With more workers the
  times did not decrease monotonically (4 workers: 285 s median, slower
  than 2 workers: 269 s) and varied widely between repetitions (4
  workers: 235-388 s). These times measure the congestion of the node,
  not our program, so the series will be repeated under quieter
  conditions. The single-worker comparison job (41302) reached its
  1-hour time limit (`sacct`: TIMEOUT after 01:00:24) during the fifth
  repetition of the pool, after the fifth baseline run, so the
  full-dataset equivalence check at its end did not run. The job time
  limits were raised (comparison 3 h, pool 2.5 h, baseline 1.5 h). Cold read of the 13.157 GB
  before the runs (`jobs/warm_cache.sh`): 77.7 s (0.169 GB/s).
- **Second main run on haskell, at night, also discarded as main series**
  (submission `20261201-214214_haskell_r5_c2`, jobs 41453-41459, started
  at 03:00 on 2 Dec 2026). The node load was even higher (150-215). The
  **full-dataset equivalence check PASSED** (job 41453). The times are not
  usable: baseline median 670.9 s (pilot on julia: 116.0 s); the pool
  with 2 workers (median 879.4 s) was slower than with 1 worker
  (626.0 s); the pool with 1 worker ranged from 456.6 s to 730.8 s; and
  the "speedup" against this baseline reached 68x with 32 workers
  (efficiency above 100%), which only shows that the runs with few
  workers were slowed far more by the other jobs on the node. Together
  with the first run, this shows that on a node shared with other jobs
  the times of this workload, which reads and parses 13 GB of text, depend
  more on the node than on the program.
- **Interrupted run on fortran** (submission `20261202-104855_fortran_r5_c2`,
  jobs 41647-41653, 2 Dec 2026 from 10:48, node load about 35-55):
  **full-dataset equivalence PASSED** (job 41647). Sequential baseline
  median 135.4 s (5 runs). Three pool jobs (1, 2 and 4 workers: 41648,
  41649, 41650) **failed with `OSError: [Errno 5] Input/output error`**
  while reading a CSV file, each on a different file (March 2020,
  December 2025, October 2022); the files read correctly afterwards, and
  the JupyterLab sessions were also crashing at the same time, so this was
  a temporary failure of the cluster's storage, not damaged data. Those
  three configurations are repeated on the same node and analysed together
  with this submission (`plot_scaling.py --submission <first> <repeat>`).
  This interrupted series was excluded from the final comparison.
  The reported strong-scaling results use the completed `haskell` series.

## Verified Dask, weak-scaling and Parquet contribution (6 December 2026)

Tested Dask DataFrame implementation, single-batch
strong/weak scaling, process-pool weak scaling, and the paired CSV/Parquet
experiment. All four completed jobs ran on **haskell**, with five repetitions
per configuration. The evidence contains **165 timing records**, all marked
`PASS`, and independently recomputed summary statistics.

| Experiment | Recorded result | Job |
|---|---|---|
| Dask strong scaling, 132 months | Fastest at 8 task threads: 35.825 s, 2.737x versus the same-job sequential median | 43119 |
| Dask weak scaling, four months/thread | 8.15% efficiency at 32 threads | 43132 |
| Process-pool weak scaling, four months/process | 36.84% efficiency at 32 processes | 43186 |
| Paired sequential CSV/Parquet | 83.911 s / 50.685 s; conversion 68.664 s; estimated break-even after 3 analyses | 43153 |

## Dask weak scaling and CSV vs. Parquet

Dask weak scaling used 1, 2, 4, 8, 16, and 32 process workers on `haskell`,
with four months per worker and five repetitions per configuration.
Jobs 43802–43806 completed in the 8 December rerun. The one-worker job
(43801) failed during multiprocessing startup and was retried separately
as job 43853. The [completed-job manifest](results/submissions/dask_weak4_20261208_completed.csv)
lists the six jobs used in the updated analysis. The 7 December runs are
retained as an earlier attempt.

The [weak-scaling comparison](results/weak_scaling/weak_scaling_comparison.png)
shows Dask, the process pool, and DuckDB. Dask's median runtime rose from
3.163 s at one worker to 8.292 s at 32 workers, giving 38.1% weak-scaling
efficiency. At 32 workers, the process pool took 6.997 s. The one-worker
Dask retry was consistent across repetitions (3.129–3.203 s), but it ran
at a higher recorded node load (7.03–7.34) than the two- and four-worker
jobs (0.83–1.50). Interpret the comparison in light of those shared-node
conditions.

The paired CSV vs. Parquet benchmark (job 43577) passed its correctness
checks. Median analysis time dropped from 82.51 s for CSV to 44.49 s for
Parquet. The one-time conversion took 62.62 s and paid back by the second
analysis. Both analyses used the same 14 columns. The source CSVs stored
36 columns, while the Parquet files stored the 14 required columns with
compression. The observed read-time improvement reflects these storage
choices together. See the [benchmark summary](results/parquet/43577/parquet_summary.json).

### Hyperthreading

On `haskell`, the 32-worker and 64-worker process-pool runs each had
access to 64 logical CPUs across 32 physical cores. Both processed the
same 132 months. Across five runs per configuration, median runtime fell
from 8.431 s to 8.193 s (2.8%). The timing ranges overlapped, and node load
and total memory allocation differed, so this comparison does not isolate
the effect of hyperthreading.

The two-worker run with one requested CPU per worker
(job 43600) ranged from 68 to 189 s across five repetitions.
This point was too variable to support a performance conclusion.

The figure and summary tables are in `results/hyperthreading/`.
We verified that the following command regenerated them from a clean
checkout of `main` using the course Python environment:

```bash
export PATH=/data/software/envs/ospc/bin:$PATH
python jobs/plot_hyperthreading.py \
  --main results/submissions/20261202-170502_haskell_r5_c2.csv \
  --extra results/submissions/20261207-192655_haskell_r5_c1.csv
```

## DuckDB optimisation (12 December 2026)

Following the instructor's feedback, we investigated two
optimisations to the original DuckDB implementation.

### Optimisation 1: Heavy months first

The original implementation processes monthly CSV files in
chronological order. Monthly file sizes range from approximately
33 MB to 124 MB, indicating substantial workload heterogeneity.

We introduced an optional largest-first ordering, using file size
as a proxy for processing cost. The default chronological behaviour
was preserved.

The experiment showed no clear performance improvement. Unlike
a process pool that schedules independent tasks concurrently,
our original DuckDB implementation processes months sequentially
and parallelises operations within each month. Consequently,
reordering months does not provide the same load-balancing benefit.

The cold-cache measurements also exhibited substantial variability,
including an 81.146-second observation.

### Optimisation 2: Batched DuckDB processing

The original implementation loads and processes each of the 132
monthly CSV files separately, repeatedly creating intermediate
tables and executing aggregation queries.

The batched implementation passes multiple CSV files to DuckDB
in each processing cycle. This provides a larger workload per
query and reduces repeated execution and materialisation overhead.

We tested batch sizes of 4, 12, 33, 44 and 66 months, using one
cold and one warm repetition for each exploratory configuration.

| Months per batch | Cold (s) | Warm (s) | Maximum peak RSS (GiB) | Job |
|---:|---:|---:|---:|---:|
| 4 | 28.880 | 24.175 | 3.30 | 44985 |
| 12 | 21.326 | 13.293 | 5.73 | 44986 |
| 33 | 12.612 | 8.974 | 10.73 | 44987 |
| 44 | 17.234 | 8.903 | 13.76 | 45006 |
| 66 | 9.101 | 6.749 | 19.93 | 45007 |

![Batch-size exploration](results/duckdb_optimization/batch_size_comparison.png)

Batch size 66 was the fastest tested configuration in both cache
conditions. It reduces the number of processing cycles from 132
to two. Larger batches require more memory, so we did not test a
single 132-month batch under the existing memory allocation.

![Memory-performance trade-off](results/duckdb_optimization/memory_tradeoff.png)

### Final controlled benchmarks

All configurations used the same 132-month dataset (13.157 GB),
the haskell node, 32 DuckDB threads, 64 allocated logical CPUs,
32 GiB of allocated memory and a DuckDB memory limit of 24 GiB.

Each final configuration was evaluated with five cold and five
warm repetitions. Cache residency was verified using fincore:
0% before cold runs and 100% before warm runs.

| Implementation | Cold median (s) | Warm median (s) | Job |
|---|---:|---:|---:|
| Original chronological | 45.305 | 41.420 | 45009 |
| Heavy months first | 46.996 | 41.063 | 44984 |
| Batched (66 months) | 9.296 | 7.228 | 45008 |

![Final optimisation comparison](results/duckdb_optimization/optimization_comparison.png)

Compared with the repeated original benchmark, batching achieved:

- Cold-cache speedup: 4.874x (79.48% runtime reduction).
- Warm-cache speedup: 5.730x (82.55% runtime reduction).
- Peak process memory increased from approximately 1.62 GiB
  to 20.20 GiB, without increasing the allocated memory.
- Cold-cache overhead increased from 9.4% to 28.6% relative
  to warm execution.

The results are consistent with improved utilisation of DuckDB's
parallel execution capabilities and reduced repeated query
overhead, although these mechanisms were not independently
isolated through profiling.

### Correctness

Both optimisations passed the three-month correctness test
against the sequential baseline.

Full-dataset comparisons against the original DuckDB outputs
also passed for all tested batch sizes, heavy-first ordering,
and the two final benchmark jobs, under both cache conditions.

Validation included:

- Airport-hour results (6,449 rows).
- Congestion-level results (6 rows).
- Carrier-level results (120 rows).
- Weekday-level results (42 rows).
- Total scheduled flights, valid departures and delayed flights.
- Correlation between flight volume and delay share.

### Comparison with other implementations

| Method | Cold median (s) | Warm median (s) |
|---|---:|---:|
| Process Pool (32 workers) | 8.95 | 8.19 |
| Dask Processes (32 workers) | 9.06 | 8.42 |
| Original DuckDB (32 threads) | 45.31 | 41.42 |
| Optimised DuckDB (32 threads) | 9.30 | 7.23 |

Optimised DuckDB is competitive with the other parallel
implementations in cold cache and achieves the lowest observed
warm-cache median. These benchmarks were conducted in separate
jobs, so small differences should not be interpreted as a
definitive performance ranking.

### Limitations

The main scaling, hyperthreading and profiling experiments used
the original implementation and warm-cache methodology. The
additional cold-cache comparison does not establish scaling
behaviour under cold-cache conditions at every worker count.

Cold cache refers to the node's operating-system page cache,
not necessarily caches within the underlying storage system.

The final original and optimised benchmarks ran in separate
Slurm allocations on a shared node. Intermediate batch sizes
were evaluated with only one repetition per cache condition.
Batch size 66 is therefore the best tested configuration,
not a proven global optimum.

### Reproduction

Heavy months first:

    sbatch --nodelist=haskell --cpus-per-task=64 --mem=32G \
      --export=ALL,DUCKDB_FILE_ORDER=largest-first \
      jobs/cold_cache/cold_vs_warm_job.sh duckdb 32 5

Batched DuckDB:

    sbatch --nodelist=haskell --cpus-per-task=64 --mem=32G \
      --export=ALL,DUCKDB_BATCH_SIZE=66 \
      jobs/cold_cache/cold_vs_warm_batched.sh duckdb 32 5

Regenerate the historical figures and statistics:

    python jobs/plot_duckdb_optimization.py

Experimental evidence:

- [Individual runs](results/duckdb_optimization/all_runs.csv)
- [Summary statistics](results/duckdb_optimization/summary.csv)
- [Raw benchmark logs](results/cold_cache/)
- [Batched implementation](jobs/duckdb_batched.py)
- [Batched correctness test](tests/check_duckdb_batched.py)


### Batched DuckDB strong scaling (14 December 2026)

Following the instructor's feedback, we measured strong scaling
of the optimised DuckDB implementation with a fixed batch size
of 66 months.

All 30 measurements were performed within a single Slurm job
(46245) on haskell, using the complete 132-month dataset.

Experimental configuration:

- Threads: 1, 2, 4, 8, 16 and 32.
- Five repetitions per configuration.
- Warm cache, verified before each measurement using fincore.
- Fixed allocation: 64 logical CPUs and 32 GiB of RAM.
- DuckDB memory limit: 24 GiB.
- Alternating ascending and descending thread counts.

| Threads | Median runtime (s) | Speedup vs sequential | Relative efficiency |
|---:|---:|---:|---:|
| 1 | 98.527 | 1.043 | 100.0% |
| 2 | 52.592 | 1.954 | 93.7% |
| 4 | 26.513 | 3.876 | 92.9% |
| 8 | 14.289 | 7.192 | 86.2% |
| 16 | 8.429 | 12.191 | 73.1% |
| 32 | 6.502 | 15.804 | 47.4% |

Speedup is calculated against the sequential baseline of
102.76 seconds. Relative efficiency uses the batched
implementation's own one-thread runtime.

![Batched DuckDB strong scaling](results/duckdb_batched_scaling/46245/batched_strong_scaling.png)

The batched implementation achieves substantially better
observed scaling than the original monthly implementation,
which achieved a speedup of 2.35x at 32 threads.

Larger batches reduce repeated query overhead and expose more
opportunities for parallel execution. Scaling is nevertheless
sublinear at higher thread counts.

The maximum observed peak process memory at 32 threads was
19.81 GiB, within the allocated memory budget.

The final saved analytical outputs for all six thread counts
passed full-dataset equivalence checks against the original
DuckDB implementation.

Unlike the original scaling series, this experiment maintains
a constant memory and CPU allocation while varying DuckDB's
configured thread count. This methodological difference must
be considered when comparing the scaling curves.

The earlier 7.228-second warm-cache median came from the
separate cold-versus-warm benchmark (job 45008). The new
6.502-second median comes from the strong-scaling series.

Reproduction:

    sbatch --nodelist=haskell --cpus-per-task=64 --mem=32G \
      jobs/duckdb_batched_scaling_job.sh

Regenerate the recorded experiment's statistics:

    python jobs/plot_duckdb_batched_scaling.py

Evidence:

- [Individual runs](results/duckdb_batched_scaling/46245/all_runs.csv)
- [Summary statistics](results/duckdb_batched_scaling/46245/summary.csv)
- [Cache residency](results/duckdb_batched_scaling/46245/cache_residency.csv)
- [Raw Slurm log](results/duck-batched-scaling-46245.out)


### Updated strong-scaling comparison

![Strong scaling with batched DuckDB](results/comparison/strong_scaling_with_batched.png)

At 32 workers or threads, batched DuckDB achieves the lowest
observed median runtime (6.502 s) and the highest observed
speedup (15.804x) against the sequential baseline.

The original and batched scaling series use different
resource-allocation methodologies, which should be considered
when interpreting the comparison.

[Combined scaling data](results/comparison/strong_scaling_with_batched.csv)

Regenerate the comparison:

    python jobs/plot_compare_batched.py


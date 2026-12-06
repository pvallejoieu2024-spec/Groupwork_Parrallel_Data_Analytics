"""Dask DataFrame implementation of the monthly congestion analysis.

Each whole CSV month is one DataFrame partition. Splitting a month by byte
blocks would split airport-date-hour groups and change congestion counts.
``from_map`` reads the same 14 columns as the baseline; ``map_partitions``
reduces each complete month to small integer tables. Only those small tables
reach the client, where they are combined in input-month order.

This is a DataFrame task graph with process workers, rather than a Dask
groupby across arbitrary CSV blocks. The monthly reducer and final rates are
shared with the baseline so that the scheduler is the comparison variable.
"""

import argparse
import datetime
import importlib.metadata
import os
from pathlib import Path
import platform
import resource
import socket
import sys
import time

import dask
import dask.dataframe as dd
from dask.utils import parse_bytes
from concurrent.futures import ProcessPoolExecutor, ThreadPoolExecutor
import multiprocessing
import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parent))
import baseline_congestion2 as base  # noqa: E402


DEFAULT_MEMORY_LIMIT = "768MiB"  # Per worker; leave headroom in a 1-GiB/job-worker allocation.


def _peak_memory_mib():
    peak = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    return peak / (2**20 if sys.platform == "darwin" else 2**10)


def validate_options(files, workers, memory_limit):
    """Reject configurations that would hang or silently do no work."""
    if not isinstance(workers, int) or isinstance(workers, bool) or workers < 1:
        raise ValueError("--workers must be a positive integer")
    if not files:
        raise ValueError("At least one complete monthly CSV is required")
    if len(set(map(str, files))) != len(files):
        raise ValueError("Monthly input paths must be unique")
    for path in files:
        if not Path(path).is_file():
            raise FileNotFoundError(path)
    try:
        memory_bytes = parse_bytes(memory_limit)
    except (TypeError, ValueError) as error:
        raise ValueError("--memory-limit must be a positive size such as 768MiB") from error
    if memory_bytes <= 0:
        raise ValueError("--memory-limit must be positive; unlimited workers are not allowed")


def _source_meta():
    return pd.DataFrame({name: pd.Series(dtype=base.DTYPES[name]) for name in base.COLUMNS})


def _read_partition(item):
    """Read one complete month, attaching measurements for its reducer."""
    month_index, path = item
    started = time.perf_counter()
    frame = base.read_month(Path(path))[base.COLUMNS]
    frame.attrs["read_s"] = time.perf_counter() - started
    frame.attrs["month_index"] = month_index
    return frame


def _reduce_partition(frame):
    started = time.perf_counter()
    partial = base.process_month(frame)
    compute_s = time.perf_counter() - started
    return pd.DataFrame({
        "month_index": [int(frame.attrs["month_index"])],
        "partial": [partial],
        "read_s": [float(frame.attrs["read_s"])],
        "compute_s": [compute_s],
        "peak_worker_mib": [_peak_memory_mib()],
    })


def build_monthly_graph(files):
    """One whole month per source partition, one small result row per output partition."""
    metadata = pd.DataFrame({
        "month_index": pd.Series(dtype="int64"),
        "partial": pd.Series(dtype="object"),
        "read_s": pd.Series(dtype="float64"),
        "compute_s": pd.Series(dtype="float64"),
        "peak_worker_mib": pd.Series(dtype="float64"),
    })
    # The output contains Python dictionaries of tables. Do not convert its
    # object column into Arrow strings; it never contains source CSV text.
    with dask.config.set({"dataframe.convert-string": False}):
        monthly = dd.from_map(
            _read_partition,
            [(index, str(path)) for index, path in enumerate(files)],
            meta=_source_meta(),
            enforce_metadata=True,
        )
        reduced = monthly.map_partitions(
            _reduce_partition, meta=metadata, clear_divisions=True,
        )
    return monthly, reduced


def run_dask(files, workers, memory_limit=DEFAULT_MEMORY_LIMIT, processes=True):
    """Run locally or within a Slurm allocation; never connect to another cluster.

    read_s/compute_s are sums of worker elapsed times, not wall time or CPU
    seconds. work_s is elapsed wall time of the parallel task graph. total_s
    includes cluster startup, work, shutdown and final combination, but excludes
    output writes. Memory is limited by the Slurm allocation (1 GiB per worker).

    processes=True:  each worker is a separate process (its own GIL).
    processes=False: all workers are threads inside this one process, so
                     they share one GIL. Same code otherwise, so comparing the
                     two shows how much the GIL limits the threaded version.
    """
    files = list(map(Path, files))
    validate_options(files, workers, memory_limit)
    total_started = time.perf_counter()

    # Dask's local scheduler runs the task graph on a pool of W workers.
    # (The distributed LocalCluster failed to start 32 nanny processes on the
    # cluster, so we give Dask a plain pool, like the one jobs/parallel_pool.py uses.)
    started = time.perf_counter()
    if processes:
        pool = ProcessPoolExecutor(workers, mp_context=multiprocessing.get_context("spawn"))
        list(pool.map(int, range(workers)))   # start every worker process now
    else:
        pool = ThreadPoolExecutor(workers)
    startup_s = time.perf_counter() - started

    try:
        started = time.perf_counter()
        _, reduced = build_monthly_graph(files)
        # Each delayed object is one already-reduced month (a few small tables).
        partitions = dask.compute(*reduced.to_delayed(),
                                  scheduler="processes" if processes else "threads",
                                  pool=pool)
        records = [partition.iloc[0].to_dict() for partition in partitions]
        records.sort(key=lambda record: record["month_index"])
        if [record["month_index"] for record in records] != list(range(len(files))):
            raise RuntimeError("Dask did not return exactly one result per input month")
        work_s = time.perf_counter() - started
    finally:
        started = time.perf_counter()
        pool.shutdown()
        shutdown_s = time.perf_counter() - started

    started = time.perf_counter()
    results, corr = base.finalize(base.combine([record["partial"] for record in records]))
    combine_s = time.perf_counter() - started
    times = {
        "startup_s": round(startup_s, 3),
        "read_s": round(sum(record["read_s"] for record in records), 3),
        "compute_s": round(sum(record["compute_s"] for record in records), 3),
        "work_s": round(work_s, 3),
        "shutdown_s": round(shutdown_s, 3),
        "combine_s": round(combine_s, 3),
        "total_s": round(time.perf_counter() - total_started, 3),
        "peak_mem_main_mib": round(_peak_memory_mib(), 1),
        "peak_mem_worker_mib": round(max(record["peak_worker_mib"] for record in records), 1),
    }
    return results, corr, times


def package_versions():
    return {
        "python_version": platform.python_version(),
        **{f"{name}_version": importlib.metadata.version(name)
           for name in ("pandas", "dask", "distributed", "pyarrow")},
    }


def default_results_dir():
    if os.environ.get("SLURM_JOB_ID"):
        return base.PROJECT_ROOT / "results" / "dask" / os.environ["SLURM_JOB_ID"]
    return base.PROJECT_ROOT / "results" / "local_dask"


def main():
    parser = argparse.ArgumentParser(description="Dask DataFrame congestion analysis (one whole month per partition)")
    parser.add_argument("--data-dir", type=Path, default=base.DEFAULT_DATA_DIR)
    parser.add_argument("--first-year", type=int, default=base.FIRST_YEAR)
    parser.add_argument("--last-year", type=int, default=base.LAST_YEAR)
    parser.add_argument("--months", type=int, default=132)
    parser.add_argument("--workers", type=int, required=True)
    parser.add_argument("--memory-limit", default=DEFAULT_MEMORY_LIMIT, help="Per-worker limit; scheduler/client require additional memory")
    parser.add_argument("--scheduler", choices=["processes", "threads"], default="processes")
    parser.add_argument("--repetition", type=int, default=1)
    parser.add_argument("--results-dir", type=Path, default=default_results_dir())
    args = parser.parse_args()
    if args.repetition < 1:
        parser.error("--repetition must be positive")
    try:
        files = base.list_month_files(args.data_dir.expanduser(), args.months, args.first_year, args.last_year)
        validate_options(files, args.workers, args.memory_limit)
    except (ValueError, FileNotFoundError) as error:
        parser.error(str(error))

    load_before = round(os.getloadavg()[0], 2)
    processes = args.scheduler == "processes"
    results, corr, times = run_dask(files, args.workers, args.memory_limit, processes)    
    started = time.perf_counter()
    base.save_tables(args.results_dir, args.months, results, corr, prefix="dask")
    write_s = time.perf_counter() - started
    csv_gb = base.csv_size_gb(files)
    base.save_timing(args.results_dir / "timings_dask.csv", {
        "version": "dask",
        "run_context": "slurm" if os.environ.get("SLURM_JOB_ID") else "local",
        "workers": args.workers,
        "threads_per_worker": 1,
        "processes": processes,
        "scheduler": args.scheduler,        
        "months": args.months,
        "csv_gb": csv_gb,
        "repetition": args.repetition,
        **times,
        "write_s": round(write_s, 3),
        "throughput_gb_s": round(csv_gb / times["total_s"], 3),
        "memory_limit_per_worker": "Slurm allocation, 1 GiB per worker",        
        "partitions": len(files),
        "cpus_available": base.cpus_available(),
        "slurm_cpus_per_task": os.environ.get("SLURM_CPUS_PER_TASK", ""),
        "slurm_mem_per_node_mib": os.environ.get("SLURM_MEM_PER_NODE", ""),
        "node": socket.gethostname(),
        "job_id": os.environ.get("SLURM_JOB_ID", "local"),
        "load_1min_before": load_before,
        "load_1min_after": round(os.getloadavg()[0], 2),
        **package_versions(),
        "date": datetime.datetime.now().isoformat(timespec="seconds"),
    })
    print(f"dask  context={'slurm' if os.environ.get('SLURM_JOB_ID') else 'local'}  "
          f"workers={args.workers}  months={args.months}  rep={args.repetition}  "
          f"total={times['total_s']:.3f}s  startup={times['startup_s']:.3f}s  "
          f"parallel_wall={times['work_s']:.3f}s  write={write_s:.3f}s")


if __name__ == "__main__":
    main()

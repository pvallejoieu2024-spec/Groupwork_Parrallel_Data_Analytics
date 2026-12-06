"""Compare Dask DataFrame results with the baseline on the same monthly files.

Integer counts/minute totals must match exactly. Rates and correlation use
rtol=1e-9, atol=1e-12; matching NaNs are accepted as undefined quantities.
Run this explicitly before interpreting Dask scaling measurements.
"""

import argparse
import math
from pathlib import Path
import sys

import numpy as np
import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "jobs"))
import baseline_congestion2 as base  # noqa: E402
import dask_congestion as dask_job  # noqa: E402


def compare_table(name, expected, actual):
    expected, actual = expected.sort_index(), actual.sort_index()
    assert list(expected.columns) == list(actual.columns), f"{name}: columns differ"
    assert list(expected.index.names) == list(actual.index.names), f"{name}: index names differ"
    assert [str(value) for value in expected.index.to_flat_index()] == [
        str(value) for value in actual.index.to_flat_index()
    ], f"{name}: groups differ"
    for column in expected.columns:
        left, right = expected[column].to_numpy(), actual[column].to_numpy()
        if pd.api.types.is_integer_dtype(expected[column].dtype):
            assert np.array_equal(left, right), f"{name}.{column}: integer totals differ"
        else:
            assert np.allclose(left, right, rtol=1e-9, atol=1e-12, equal_nan=True), \
                f"{name}.{column}: rates differ"


def compare_results(expected, expected_corr, actual, actual_corr):
    assert set(expected) == set(actual) == set(base.TABLES), "Output tables differ"
    for name in base.TABLES:
        compare_table(name, expected[name], actual[name])
    assert (math.isnan(expected_corr) and math.isnan(actual_corr)) or math.isclose(
        expected_corr, actual_corr, rel_tol=1e-9, abs_tol=1e-12
    ), f"Correlation differs: {expected_corr} vs {actual_corr}"


def main():
    parser = argparse.ArgumentParser(description="Baseline vs Dask DataFrame correctness check")
    parser.add_argument("--data-dir", type=Path, default=base.DEFAULT_DATA_DIR)
    parser.add_argument("--first-year", type=int, default=base.FIRST_YEAR)
    parser.add_argument("--last-year", type=int, default=base.LAST_YEAR)
    parser.add_argument("--months", type=int, default=2)
    parser.add_argument("--workers", type=int, default=2)
    parser.add_argument("--memory-limit", default=dask_job.DEFAULT_MEMORY_LIMIT)
    parser.add_argument("--scheduler", choices=["processes", "threads"], default="processes")
    args = parser.parse_args()
    try:
        files = base.list_month_files(args.data_dir.expanduser(), args.months, args.first_year, args.last_year)
        dask_job.validate_options(files, args.workers, args.memory_limit)
    except (ValueError, FileNotFoundError) as error:
        parser.error(str(error))
    context = "slurm" if __import__("os").environ.get("SLURM_JOB_ID") else "local"
    print(f"Baseline vs Dask DataFrame ({context}, {args.scheduler} workers, "
          f"{args.months} whole-month partitions, 1 GiB/worker from Slurm):", flush=True)    
    expected, expected_corr, base_times = base.run_baseline(files)
    actual, actual_corr, dask_times = dask_job.run_dask(
        files, args.workers, args.memory_limit, args.scheduler == "processes")
    compare_results(expected, expected_corr, actual, actual_corr)
    for name in base.TABLES:
        print(f"  OK  {name} ({len(actual[name])} rows)")
    print(f"  OK  correlation ({actual_corr})")
    print(f"Baseline total: {base_times['total_s']:.3f}s; Dask total: {dask_times['total_s']:.3f}s "
          f"(startup {dask_times['startup_s']:.3f}s; task-graph wall {dask_times['work_s']:.3f}s)")
    print("PASSED: the Dask DataFrame version matches the baseline.")


if __name__ == "__main__":
    main()

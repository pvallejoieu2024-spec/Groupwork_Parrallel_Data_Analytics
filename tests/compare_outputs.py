
"""
Compare the result tables saved by a baseline run and a process-pool run.

jobs/baseline_congestion2.py saves congestion_<table>_<N>m.csv
jobs/parallel_pool.py saves pool_<table>_<N>m.csv

The baseline and pool outputs can be stored in the same folder
or in separate folders from different Slurm jobs.

This script checks that they are equivalent on the FULL dataset,
with the same rules as tests/check_equivalence.py:

    - counts and minute totals (integers): exactly equal
    - shares, means (floats): equal within a relative tolerance of 1e-9
    - correlation (saved rounded to 6 decimals): equal within 1e-6

Usage (same folder):
    python tests/compare_outputs.py results/single_worker/<JOB_ID> --months 132

Usage (separate folders):
    python tests/compare_outputs.py \
        --baseline-dir results/single_worker/<JOB_ID> \
        --pool-dir results/pool/<JOB_ID> \
        --months 132
"""

import argparse
import sys
from pathlib import Path

import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parent))
from check_equivalence import compare  # noqa: E402


# Number of index columns of each saved table
INDEX_COLUMNS = {
    "airport_hour": 2,    # ORIGIN, HOUR
    "by_level": 1,        # flights_in_hour
    "carrier_level": 2,   # OP_UNIQUE_CARRIER, LEVEL
    "weekday_level": 2,   # DAY_OF_WEEK, LEVEL
}


def read(path, n_index):
    """Read a saved result table with its original index columns."""
    return pd.read_csv(path, index_col=list(range(n_index)))


def main():
    parser = argparse.ArgumentParser(
        description="Compare baseline and process-pool result tables."
    )

    # Original single-folder comparison
    parser.add_argument(
        "folder",
        type=Path,
        nargs="?",
        help="Folder containing both baseline and pool outputs."
    )

    # Comparison across separate result folders
    parser.add_argument(
        "--baseline-dir",
        type=Path,
        help="Folder containing the sequential baseline outputs."
    )

    parser.add_argument(
        "--pool-dir",
        type=Path,
        help="Folder containing the process-pool outputs."
    )

    parser.add_argument("--months", type=int, default=132)

    args = parser.parse_args()

    # Validate the selected comparison mode
    if args.folder is not None:
        if args.baseline_dir is not None or args.pool_dir is not None:
            parser.error(
                "Use either a single folder or both "
                "--baseline-dir and --pool-dir."
            )

        baseline_dir = args.folder
        pool_dir = args.folder

    else:
        if args.baseline_dir is None or args.pool_dir is None:
            parser.error(
                "Provide a folder or both "
                "--baseline-dir and --pool-dir."
            )

        baseline_dir = args.baseline_dir
        pool_dir = args.pool_dir

    n = args.months

    print(f"Comparing baseline and pool tables ({n} months):")
    print(f"  Baseline: {baseline_dir}")
    print(f"  Pool:     {pool_dir}")

    # Compare the four detailed analytical tables
    for name, n_index in INDEX_COLUMNS.items():

        base = read(
            baseline_dir / f"congestion_{name}_{n}m.csv",
            n_index
        )

        pool = read(
            pool_dir / f"pool_{name}_{n}m.csv",
            n_index
        )

        compare(name, base, pool)

    # Read the summary tables
    base = pd.read_csv(
        baseline_dir / f"congestion_summary_{n}m.csv",
        index_col=0
    )["value"]

    pool = pd.read_csv(
        pool_dir / f"pool_summary_{n}m.csv",
        index_col=0
    )["value"]

    # Integer counts must match exactly
    for key in [
        "months",
        "scheduled_flights",
        "valid_departures",
        "delayed_flights"
    ]:
        assert int(base[key]) == int(pool[key]), (
            f"summary.{key} differs"
        )

    # Correlation must match within the numerical tolerance
    corr_key = "correlation_flights_vs_delay_share"

    assert abs(float(base[corr_key]) - float(pool[corr_key])) <= 1e-6, (
        "correlation differs"
    )

    print(
        f"  OK  summary  "
        f"(flights={int(base['scheduled_flights']):,}, "
        f"correlation={float(base[corr_key]):.6f})"
    )

    print("PASSED: the pool output matches the baseline output.")


if __name__ == "__main__":
    main()

"""
Check that the DuckDB version gives the same results as the baseline.

Runs both versions on the same months, saves their tables to a temporary
folder and compares them with the same rules as tests/compare_outputs.py:
    - counts and minute totals (integers): exactly equal
    - shares and means (floats): equal within a relative tolerance of 1e-9
    - correlation: equal within a relative tolerance of 1e-9
The floats can differ in the last digits because DuckDB adds the numbers
in a different order (with several threads), and floating-point addition
is not exactly associative.

Usage:
    python tests/check_duckdb.py --months 3 --threads 2
"""

import argparse
import math
import sys
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "jobs"))
sys.path.insert(0, str(ROOT / "tests"))

import baseline_congestion2 as base  # noqa: E402
import duckdb_congestion as ddb  # noqa: E402
from check_equivalence import compare  # noqa: E402
from compare_outputs import INDEX_COLUMNS, read  # noqa: E402


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--data-dir", type=Path, default=base.DEFAULT_DATA_DIR)
    parser.add_argument("--months", type=int, default=3)
    parser.add_argument("--threads", type=int, default=2)
    parser.add_argument("--memory-limit", default="1GB")
    args = parser.parse_args()

    files = base.list_month_files(
        args.data_dir.expanduser(), args.months,
        base.FIRST_YEAR, base.LAST_YEAR
    )
    n = args.months

    print(f"Baseline vs DuckDB ({args.threads} threads), {n} months:")
    seq, seq_corr, seq_times = base.run_baseline(files)
    duck, duck_corr, duck_times = ddb.run_duckdb(
        files, args.threads, args.memory_limit
    )

    # Compare the saved tables, exactly as for the process pool
    with tempfile.TemporaryDirectory() as tmp:
        tmp = Path(tmp)
        base.save_tables(tmp, n, seq, seq_corr, prefix="congestion")
        base.save_tables(tmp, n, duck, duck_corr, prefix="duckdb")

        for name, n_index in INDEX_COLUMNS.items():
            compare(
                name,
                read(tmp / f"congestion_{name}_{n}m.csv", n_index),
                read(tmp / f"duckdb_{name}_{n}m.csv", n_index),
            )

    assert math.isclose(seq_corr, duck_corr, rel_tol=1e-9), (
        f"correlation differs: {seq_corr} vs {duck_corr}"
    )
    print(f"  OK  correlation ({seq_corr:.6f})")

    print(f"\nBaseline total: {seq_times['total_s']:.2f} s "
          f"(read {seq_times['read_s']:.2f} s)")
    print(f"DuckDB total:   {duck_times['total_s']:.2f} s "
          f"(read {duck_times['read_s']:.2f} s)")
    print("PASSED: the DuckDB version matches the baseline.")


if __name__ == "__main__":
    main()
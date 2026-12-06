"""Put the weak scaling of the pool, Dask and DuckDB in one plot.

Reads the summaries written by jobs/plot_weak_scaling.py (one per version),
so run that script first for each weak-scaling submission.

Usage (from the repository root):
    python jobs/plot_weak_compare.py results/weak_scaling/pool_weak_scaling_summary.csv \
        results/weak_scaling/dask_weak_scaling_summary.csv \
        results/weak_scaling/duckdb_weak_scaling_summary.csv
"""

import argparse
from pathlib import Path

import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
NAMES = {"pool": "Process pool", "dask": "Dask", "duckdb": "DuckDB"}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("summaries", type=Path, nargs="+")
    parser.add_argument("--output-dir", type=Path, default=ROOT / "results" / "weak_scaling")
    args = parser.parse_args()

    table = pd.concat([pd.read_csv(path) for path in args.summaries], ignore_index=True)
    if table.node.nunique() != 1:
        raise SystemExit("All weak-scaling series must come from the same node.")
    table["version"] = table.method.map(NAMES)

    columns = ["version", "parallel_units", "months", "flights_per_unit",
               "median_s", "min_s", "max_s", "weak_efficiency"]
    args.output_dir.mkdir(parents=True, exist_ok=True)
    table[columns].to_csv(args.output_dir / "weak_scaling_comparison.csv", index=False)
    print(table[columns].round(3).to_string(index=False))

    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    fig, (ax_time, ax_eff) = plt.subplots(1, 2, figsize=(12, 5))
    for version, group in table.groupby("version", sort=False):
        group = group.sort_values("parallel_units")
        ax_time.errorbar(group.parallel_units, group.median_s,
                         yerr=[group.median_s - group.min_s, group.max_s - group.median_s],
                         fmt="o-", capsize=3, label=version)
        ax_eff.plot(group.parallel_units, group.weak_efficiency, "o-", label=version)
    units = sorted(table.parallel_units.unique())
    ax_eff.axhline(1, color="grey", linestyle="--", label="Ideal (same time for every size)")
    for ax, ylabel in [(ax_time, "Run time (s), median and min-max"),
                       (ax_eff, "Weak efficiency T(1) / T(N)")]:
        ax.set_xscale("log", base=2)
        ax.set_xticks(units, [str(u) for u in units])
        ax.set_xlabel("Workers / threads (4 months each, 2 Slurm CPUs and 1 GiB each)")
        ax.set_ylabel(ylabel)
        ax.grid(alpha=.25)
        ax.legend(fontsize=8)
    fig.suptitle(f"Weak scaling, 4 months per worker, node {table.node.iloc[0]}")
    fig.tight_layout()
    fig.savefig(args.output_dir / "weak_scaling_comparison.png", dpi=160)
    print(f"\nSaved {args.output_dir}/weak_scaling_comparison.csv and .png")


if __name__ == "__main__":
    main()
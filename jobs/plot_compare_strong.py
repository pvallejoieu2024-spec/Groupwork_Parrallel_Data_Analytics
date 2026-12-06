"""Compare the strong scaling of every version in one table and one plot.

All series ran on the same node with the same rules (2 Slurm CPUs and 1 GiB
per worker or thread, 132 months, 5 repetitions). Speedup is always the
median of the sequential baseline divided by the median of the version.

Usage (from the repository root):
    python jobs/plot_compare_strong.py \
        --baseline results/single_worker/41765/timings.csv \
        --series "Process pool"=results/submissions/<pool>.csv "DuckDB"=results/submissions/<duckdb>.csv ...
"""

import argparse
from pathlib import Path

import pandas as pd

ROOT = Path(__file__).resolve().parents[1]

# kind in the submission file -> (results folder, timing file, worker column)
KINDS = {
    "pool": ("pool", "timings_pool.csv", "workers"),
    "duckdb": ("duckdb", "timings_duckdb.csv", "threads"),
    "dask": ("dask", "timings_dask.csv", "workers"),
}


def load_series(label, submission):
    """Median, min and max time per worker count for one submission file."""
    jobs = pd.read_csv(submission, dtype={"job_id": str})
    jobs = jobs[jobs.kind.isin(KINDS)]          # skip correctness checks
    if jobs.kind.nunique() != 1 or jobs.node.nunique() != 1:
        raise ValueError(f"{label}: one version and one node per submission file")
    folder, timing_file, unit = KINDS[jobs.kind.iloc[0]]

    rows = []
    for _, job in jobs.iterrows():
        runs = pd.read_csv(ROOT / "results" / folder / job.job_id / timing_file)
        if len(runs) < 5:
            raise ValueError(f"{label}: job {job.job_id} has only {len(runs)} repetitions")
        rows.append({
            "version": label,
            "workers": int(job[unit]),
            "median_s": runs.total_s.median(),
            "min_s": runs.total_s.min(),
            "max_s": runs.total_s.max(),
            "node": job.node,
            "job_id": job.job_id,
        })
    return pd.DataFrame(rows)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--baseline", type=Path, required=True,
                        help="timings.csv of the sequential baseline")
    parser.add_argument("--series", nargs="+", required=True,
                        help='one or more "Label"=submission.csv')
    parser.add_argument("--output-dir", type=Path, default=ROOT / "results" / "comparison")
    args = parser.parse_args()

    baseline = pd.read_csv(args.baseline)
    reference = baseline.total_s.median()

    table = pd.concat([load_series(*item.split("=", 1)) for item in args.series],
                      ignore_index=True)
    if table.node.nunique() != 1 or table.node.iloc[0] != baseline.node.iloc[0]:
        raise SystemExit("All series and the baseline must come from the same node.")
    table["speedup"] = reference / table.median_s
    table["efficiency"] = table.speedup / table.workers

    args.output_dir.mkdir(parents=True, exist_ok=True)
    table.to_csv(args.output_dir / "strong_scaling_comparison.csv", index=False)
    print(f"Sequential baseline: median {reference:.2f} s\n")
    print(table[["version", "workers", "median_s", "min_s", "max_s", "speedup", "efficiency"]]
          .round(2).to_string(index=False))

    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    fig, (ax_time, ax_speedup) = plt.subplots(1, 2, figsize=(12, 5))
    for version, group in table.groupby("version", sort=False):
        group = group.sort_values("workers")
        ax_time.errorbar(group.workers, group.median_s,
                         yerr=[group.median_s - group.min_s, group.max_s - group.median_s],
                         fmt="o-", capsize=3, label=version)
        ax_speedup.plot(group.workers, group.speedup, "o-", label=version)
    workers = sorted(table.workers.unique())
    ax_time.axhline(reference, color="grey", linestyle="--", label="Sequential baseline")
    ax_speedup.plot(workers, workers, color="grey", linestyle="--", label="Ideal")
    for ax, ylabel in [(ax_time, "Run time (s), median and min-max"),
                       (ax_speedup, "Speedup vs sequential baseline")]:
        ax.set_xscale("log", base=2)
        ax.set_xticks(workers, [str(w) for w in workers])
        ax.set_xlabel("Workers / threads (2 Slurm CPUs and 1 GiB each)")
        ax.set_ylabel(ylabel)
        ax.grid(alpha=.25)
        ax.legend(fontsize=8)
    fig.suptitle(f"Strong scaling, 132 months, node {table.node.iloc[0]}")
    fig.tight_layout()
    fig.savefig(args.output_dir / "strong_scaling_comparison.png", dpi=160)
    print(f"\nSaved {args.output_dir}/strong_scaling_comparison.csv and .png")


if __name__ == "__main__":
    main()
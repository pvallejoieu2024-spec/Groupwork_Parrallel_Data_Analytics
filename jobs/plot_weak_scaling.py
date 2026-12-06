"""Validate and plot measured weak-scaling runs from explicit manifests.

Example (after the cluster jobs finish):
    python jobs/plot_weak_scaling.py --submission results/submissions/<weak>.csv \
        --results-dir results --output-dir results/weak_scaling

Accepts pool_weak, dask_weak or duckdb_weak manifests, one method per plot.
The reference is the same method with one worker/thread on the smaller input:
weak efficiency = T(1) / T(P), with no division by P. Constant months per
worker approximate constant work; monthly flight counts and CSV sizes vary.
This script does not launch jobs or supply missing measurements.
"""

import argparse
from pathlib import Path

import numpy as np
import pandas as pd


ROOT = Path(__file__).resolve().parents[1]
METHODS = {"pool": "workers", "dask": "workers", "duckdb": "threads"}


def positive_numbers(frame, columns, label, integers=False):
    """Reject absent, nonnumeric, nonfinite and nonpositive measurements."""
    for column in columns:
        if column not in frame:
            raise ValueError(f"{label}: missing column {column}")
        values = pd.to_numeric(frame[column], errors="coerce")
        if not (np.isfinite(values) & values.gt(0)).all():
            raise ValueError(f"{label}: {column} must be finite and positive")
        if integers and not values.eq(values.round()).all():
            raise ValueError(f"{label}: {column} must contain integers")
        frame[column] = values.astype(int) if integers else values


def load_weak_series(submissions, results_dir, method=None, min_reps=5):
    """Return a validated summary; never combine different methods or nodes.

    Multiple manifests may include repeated configurations from distinct jobs.
    Every listed job must be complete; repetitions are unique within each job.
    All available resource metadata in timing files must match the manifest.
    """
    if min_reps < 1:
        raise ValueError("min_reps must be positive")
    if method is not None and method not in METHODS:
        raise ValueError(f"Unknown method: {method}")
    if not submissions:
        raise ValueError("At least one explicit submission is required")

    manifests = []
    for path in map(Path, submissions):
        frame = pd.read_csv(path, dtype={"job_id": str, "commit": str})
        frame["submission"] = str(path)
        manifests.append(frame)
    jobs = pd.concat(manifests, ignore_index=True)
    if "kind" not in jobs:
        raise ValueError("Manifest is missing kind")
    detected = {str(kind)[:-5] for kind in jobs.kind if str(kind).endswith("_weak")}
    if len(detected) != 1 or not detected.issubset(METHODS):
        raise ValueError("Use weak-scaling manifests for exactly one method")
    detected_method = detected.pop()
    if method is not None and method != detected_method:
        raise ValueError(f"Requested {method}, manifest contains {detected_method}")
    method = detected_method
    unit = METHODS[method]
    allowed_checks = {"dask_check"} if method == "dask" else ({"check"} if method == "duckdb" else set())
    if not set(jobs.kind).issubset({f"{method}_weak"} | allowed_checks):
        raise ValueError("Manifest contains incompatible or strong-scaling jobs")
    jobs = jobs[jobs.kind == f"{method}_weak"].copy()

    for column in ["node", "job_id"]:
        if column not in jobs or jobs[column].isna().any():
            raise ValueError(f"Manifest is missing {column}")
    if not jobs.job_id.str.fullmatch(r"[A-Za-z0-9_-]+").all():
        raise ValueError("Invalid job_id")
    if jobs.job_id.duplicated().any():
        raise ValueError("A job_id is listed more than once")
    if jobs.node.nunique() != 1:
        raise ValueError("All jobs must use the same node")
    if "commit" in jobs and (jobs.commit.isna().any() or jobs.commit.nunique() != 1):
        raise ValueError("All jobs must use the same recorded commit")
    positive_numbers(jobs, [unit, "months", "cpus", "repetitions"], "Manifest", integers=True)
    positive_numbers(jobs, ["mem_gb"], "Manifest")
    if jobs.repetitions.lt(min_reps).any():
        raise ValueError(f"Every configuration requires at least {min_reps} repetitions")
    for column in ["months", "cpus", "mem_gb"]:
        ratio = jobs[column] / jobs[unit]
        if not np.allclose(ratio, ratio.iloc[0], rtol=1e-9, atol=1e-12):
            raise ValueError(f"{column} per {unit[:-1]} must remain constant")
    if 1 not in set(jobs[unit]) or jobs[unit].nunique() < 2:
        raise ValueError("Need a one-worker/thread reference and at least one larger configuration")

    frames = []
    for _, job in jobs.iterrows():
        path = Path(results_dir) / method / job.job_id / f"timings_{method}.csv"
        runs = pd.read_csv(path, dtype={"job_id": str, "commit": str})
        positive_numbers(runs, [unit, "months", "repetition"], str(path), integers=True)
        positive_numbers(runs, ["total_s", "csv_gb"], str(path))
        if len(runs) != job.repetitions or set(runs.repetition) != set(range(1, job.repetitions + 1)):
            raise ValueError(f"Job {job.job_id}: incomplete or duplicate repetitions")
        for column, expected in [(unit, job[unit]), ("months", job.months), ("node", job.node), ("job_id", job.job_id)]:
            if column in runs and not runs[column].eq(expected).all():
                raise ValueError(f"Job {job.job_id}: {column} does not match manifest")
        if "version" in runs and not runs.version.eq(method).all():
            raise ValueError(f"Job {job.job_id}: version does not match method")
        if "commit" in runs and "commit" in jobs and not runs.commit.eq(job.commit).all():
            raise ValueError(f"Job {job.job_id}: commit does not match manifest")
        for column, expected in [("cpus_available", job.cpus), ("cpus", job.cpus),
                                 ("slurm_cpus_per_task", job.cpus), ("mem_gb", job.mem_gb),
                                 ("slurm_mem_mib", job.mem_gb * 1024),
                                 ("slurm_mem_per_node_mib", job.mem_gb * 1024)]:
            if column in runs:
                values = pd.to_numeric(runs[column], errors="coerce")
                if not np.allclose(values, expected, rtol=1e-9, atol=1e-9):
                    raise ValueError(f"Job {job.job_id}: {column} does not match allocation")
        if not np.allclose(runs.csv_gb, runs.csv_gb.iloc[0], rtol=1e-9, atol=1e-6):
            raise ValueError(f"Job {job.job_id}: repetitions processed different CSV volumes")
        # Months differ in size, so also record how many flights the job processed
        # (from the summary table each run saves, e.g. pool_summary_16m.csv).
        flights_file = Path(results_dir) / method / job.job_id / f"{method}_summary_{job.months}m.csv"
        runs["flights"] = (pd.read_csv(flights_file, index_col=0)["value"]["scheduled_flights"]
                           if flights_file.exists() else np.nan) 
        runs["parallel_units"] = job[unit]
        runs["cpus"] = job.cpus
        runs["mem_gb"] = job.mem_gb
        runs["source_job_id"] = job.job_id
        frames.append(runs)
    runs = pd.concat(frames, ignore_index=True)

    rows = []
    for workers, group in runs.groupby("parallel_units", sort=True):
        if not np.allclose(group.csv_gb, group.csv_gb.iloc[0], rtol=1e-9, atol=1e-6):
            raise ValueError(f"{workers} {unit}: jobs processed different CSV volumes")
        times = group.total_s
        median = times.median()
        rows.append({
            "method": method, "parallel_units": workers, "unit": unit,
            "months": int(group.months.iloc[0]), "months_per_unit": group.months.iloc[0] / workers,
            "runs": len(group), "median_s": median, "min_s": times.min(), "max_s": times.max(),
            "q25_s": times.quantile(.25), "q75_s": times.quantile(.75),
            "iqr_s": times.quantile(.75) - times.quantile(.25),
            "csv_gb": group.csv_gb.iloc[0], "csv_gb_per_unit": group.csv_gb.iloc[0] / workers,
            "flights": group.flights.iloc[0], "flights_per_unit": group.flights.iloc[0] / workers,
            "throughput_gb_s": (group.csv_gb / times).median(),
            "cpus": int(group.cpus.iloc[0]), "mem_gb": group.mem_gb.iloc[0],
            "cpu_hours_per_run": group.cpus.iloc[0] * median / 3600,
            "node": jobs.node.iloc[0], "job_ids": ",".join(group.source_job_id.unique()),
            "commit": jobs.commit.iloc[0] if "commit" in jobs else "unrecorded",
        })
    summary = pd.DataFrame(rows)
    reference = summary.loc[summary.parallel_units.eq(1), "median_s"].iloc[0]
    summary["reference_1unit_s"] = reference
    summary["weak_efficiency"] = reference / summary.median_s
    summary["efficiency_min"] = reference / summary.max_s
    summary["efficiency_max"] = reference / summary.min_s
    summary["efficiency_q25"] = reference / summary.q75_s
    summary["efficiency_q75"] = reference / summary.q25_s
    summary["submissions"] = ";".join(map(str, submissions))
    return summary


def save_outputs(summary, output_dir):
    """Save the summary and a two-panel plot using only measured results."""
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    output_dir = Path(output_dir)
    output_dir.mkdir(parents=True, exist_ok=True)
    method = summary.method.iloc[0]
    stem = f"{method}_weak_scaling"
    csv_path = output_dir / f"{stem}_summary.csv"
    png_path = output_dir / f"{stem}.png"
    summary.to_csv(csv_path, index=False)
    fig, axes = plt.subplots(1, 2, figsize=(13, 5.4))
    x = summary.parallel_units.to_numpy()
    specs = [
        ("median_s", "min_s", "max_s", "q25_s", "q75_s", "Runtime (seconds)"),
        ("weak_efficiency", "efficiency_min", "efficiency_max", "efficiency_q25", "efficiency_q75", "Weak efficiency T(1) / T(P)"),
    ]
    for ax, (median, low, high, q1, q3, ylabel) in zip(axes, specs):
        y = summary[median].to_numpy()
        ax.errorbar(x, y, yerr=[y - summary[low], summary[high] - y],
                    fmt="o-", capsize=4, color="tab:blue", label="Median and min-max")
        ax.errorbar(x, y, yerr=[y - summary[q1], summary[q3] - y],
                    fmt="none", elinewidth=5, alpha=.5, color="tab:blue", label="Interquartile range")
        ax.set_xscale("log", base=2)
        ax.set_xticks(x, [f"{int(row.parallel_units)}\n{int(row.months)} mo / {row.csv_gb:.2f} GB"
                           for row in summary.itertuples()])
        ax.set_xlabel(f"{summary.unit.iloc[0].capitalize()} and actual input per run")
        ax.set_ylabel(ylabel)
        ax.grid(alpha=.25)
        ax.legend(fontsize=8)
    axes[0].axhline(summary.reference_1unit_s.iloc[0], color="grey", linestyle="--")
    axes[1].axhline(1, color="grey", linestyle="--", label="Ideal weak efficiency")
    axes[1].legend(fontsize=8)
    fig.suptitle(f"Measured weak scaling: {method}, node {summary.node.iloc[0]}")
    fig.text(.5, .015,
             "Fixed months per worker/thread approximate fixed work; CSV GB per unit are reported in the table.\n"
             "Ranges and IQR show repetitions, not confidence intervals. Efficiency ranges hold median T(1) fixed.",
             ha="center", fontsize=8)
    fig.tight_layout(rect=(0, .08, 1, .95))
    fig.savefig(png_path, dpi=160)
    plt.close(fig)
    return csv_path, png_path


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--submission", type=Path, nargs="+", required=True)
    parser.add_argument("--method", choices=sorted(METHODS))
    parser.add_argument("--results-dir", type=Path, default=ROOT / "results")
    parser.add_argument("--output-dir", type=Path, required=True)
    parser.add_argument("--min-reps", type=int, default=5,
                        help="Default 5; lower explicitly only for a pilot")
    args = parser.parse_args()
    try:
        summary = load_weak_series(args.submission, args.results_dir, args.method, args.min_reps)
        csv_path, png_path = save_outputs(summary, args.output_dir)
    except (ValueError, OSError, pd.errors.EmptyDataError) as exc:
        parser.exit(2, f"Cannot analyse weak scaling: {exc}\n")
    print(summary[["parallel_units", "months", "runs", "median_s", "min_s", "max_s", "iqr_s",
                   "weak_efficiency", "throughput_gb_s", "csv_gb_per_unit", "flights_per_unit", "cpu_hours_per_run"]].to_string(index=False))
    print("\nWeak efficiency = T(1) / T(P); no division by worker/thread count.")
    print("Equal month counts per unit approximate equal work; compare CSV GB per unit too.")
    print(f"Saved {csv_path}\nSaved {png_path}")


if __name__ == "__main__":
    main()

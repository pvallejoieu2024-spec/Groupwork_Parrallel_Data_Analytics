"""Validate Dask strong-scaling results against an explicit sequential baseline.

Example after actual cluster jobs finish:
    python jobs/plot_dask_scaling.py --submission <dask_manifest.csv> \
        --baseline results/single_worker/41765/timings.csv \
        --results-dir results --output-dir results/dask_scaling

Speedup is median sequential baseline / median Dask time, not Dask(1)/Dask(P).
The baseline is a separate run, potentially from another date and commit;
this comparison is descriptive rather than a paired benchmark. No jobs are
launched and no absent measurements are supplied by this script.
"""

import argparse
from pathlib import Path

import numpy as np
import pandas as pd

from plot_weak_scaling import positive_numbers


ROOT = Path(__file__).resolve().parents[1]


def match_metadata(runs, expected, label):
    for column, value in expected.items():
        if column in runs and not runs[column].eq(value).all():
            raise ValueError(f"{label}: {column} does not match manifest/reference")


def match_resources(runs, cpus, mem_gb, label):
    """Use recorded allocation fields when present; never infer missing memory."""
    for column, expected in [
        ("cpus_available", cpus), ("cpus", cpus), ("slurm_cpus_per_task", cpus),
        ("allocated_slurm_cpus", cpus), ("mem_gb", mem_gb),
        ("slurm_mem_per_node_mib", mem_gb * 1024),
        ("allocated_memory_mib", mem_gb * 1024),
    ]:
        if column in runs and not np.allclose(
                pd.to_numeric(runs[column], errors="coerce"), expected,
                rtol=1e-9, atol=1e-9):
            raise ValueError(f"{label}: {column} does not match allocation")


def check_repetitions(runs, count, label):
    positive_numbers(runs, ["repetition", "months"], label, integers=True)
    positive_numbers(runs, ["total_s", "csv_gb"], label)
    if len(runs) != count or set(runs.repetition) != set(range(1, count + 1)):
        raise ValueError(f"{label}: incomplete or duplicate repetitions")


def date_range(runs):
    if "date" not in runs:
        return "unrecorded", "unrecorded"
    return str(runs.date.min()), str(runs.date.max())


def load_dask_series(submissions, baseline_path, results_dir, min_reps=5):
    """Summarise complete, compatible strong-scaling measurements only."""
    if min_reps < 1:
        raise ValueError("min_reps must be positive")
    if not submissions:
        raise ValueError("At least one explicit submission is required")
    manifests = [pd.read_csv(path, dtype={"job_id": str, "commit": str}) for path in submissions]
    jobs = pd.concat(manifests, ignore_index=True)
    if "kind" not in jobs or not set(jobs.kind).issubset({"dask", "dask_check"}):
        raise ValueError("Use Dask strong-scaling manifests only")
    jobs = jobs[jobs.kind.eq("dask")].copy()
    if jobs.empty:
        raise ValueError("No Dask strong-scaling configurations are listed")
    for column in ["node", "job_id", "commit"]:
        if column not in jobs or jobs[column].isna().any():
            raise ValueError(f"Manifest is missing {column}")
    if not jobs.job_id.str.fullmatch(r"[A-Za-z0-9_-]+").all():
        raise ValueError("Invalid job_id")
    if jobs.job_id.duplicated().any():
        raise ValueError("A job_id is listed more than once")
    if jobs.node.nunique() != 1 or jobs.commit.nunique() != 1:
        raise ValueError("Dask series must use one node and one recorded commit")
    positive_numbers(jobs, ["workers", "months", "cpus", "repetitions"], "Manifest", integers=True)
    positive_numbers(jobs, ["mem_gb"], "Manifest")
    if jobs.months.nunique() != 1:
        raise ValueError("Strong scaling must keep the number of months fixed")
    if jobs.repetitions.lt(min_reps).any():
        raise ValueError(f"Every configuration requires at least {min_reps} repetitions")
    for column in ["cpus", "mem_gb"]:
        ratios = jobs[column] / jobs.workers
        if not np.allclose(ratios, ratios.iloc[0], rtol=1e-9, atol=1e-12):
            raise ValueError(f"{column} per worker must remain constant")
    if 1 not in set(jobs.workers) or jobs.workers.nunique() < 2:
        raise ValueError("Need Dask with one worker and at least one larger configuration")
    cpus_per_worker = (jobs.cpus / jobs.workers).iloc[0]
    mem_per_worker = (jobs.mem_gb / jobs.workers).iloc[0]

    baseline_path = Path(baseline_path)
    baseline = pd.read_csv(baseline_path, dtype={"job_id": str, "commit": str})
    for column in ["version", "workers", "node"]:
        if column not in baseline or baseline[column].isna().any():
            raise ValueError(f"Sequential baseline is missing {column}")
    if len(baseline) < min_reps:
        raise ValueError(f"Sequential baseline requires at least {min_reps} repetitions")
    check_repetitions(baseline, len(baseline), "Sequential baseline")
    match_metadata(baseline, {"version": "baseline", "workers": 1,
                             "months": jobs.months.iloc[0], "node": jobs.node.iloc[0]}, "Sequential baseline")
    for column in ["job_id", "commit"]:
        if column in baseline and baseline[column].nunique(dropna=False) != 1:
            raise ValueError(f"Sequential baseline mixes {column} values")
    match_resources(baseline, cpus_per_worker, mem_per_worker, "Sequential baseline")
    volume = baseline.csv_gb.iloc[0]
    if not np.allclose(baseline.csv_gb, volume, rtol=1e-9, atol=1e-6):
        raise ValueError("Sequential baseline mixes CSV input volumes")
    reference = baseline.total_s.median()
    baseline_first, baseline_last = date_range(baseline)
    baseline_commit = str(baseline.commit.iloc[0]) if "commit" in baseline else "unrecorded in timing CSV"
    baseline_memory_recorded = any(c in baseline for c in ["mem_gb", "slurm_mem_per_node_mib", "allocated_memory_mib"])

    frames = []
    for _, job in jobs.iterrows():
        path = Path(results_dir) / "dask" / job.job_id / "timings_dask.csv"
        runs = pd.read_csv(path, dtype={"job_id": str, "commit": str})
        check_repetitions(runs, job.repetitions, f"Job {job.job_id}")
        if any(column not in runs for column in ["version", "workers", "node", "job_id"]):
            raise ValueError(f"Job {job.job_id}: missing version, workers, node or job_id")
        match_metadata(runs, {"version": "dask", "workers": job.workers, "months": job.months,
                              "node": job.node, "job_id": job.job_id, "commit": job.commit,
                              "threads_per_worker": 1}, f"Job {job.job_id}")
        match_resources(runs, job.cpus, job.mem_gb, f"Job {job.job_id}")
        if not np.allclose(runs.csv_gb, volume, rtol=1e-9, atol=1e-6):
            raise ValueError(f"Job {job.job_id}: CSV volume differs from sequential baseline")
        runs["cpus"] = job.cpus
        runs["mem_gb"] = job.mem_gb
        frames.append(runs)
    runs = pd.concat(frames, ignore_index=True)
    # processes = one process per worker; threads = all workers in one process
    scheduler = runs["scheduler"] if "scheduler" in runs else pd.Series(["processes"] * len(runs))
    if scheduler.nunique() != 1:
        raise ValueError("Do not mix the processes and threads series in one plot")
    scheduler = scheduler.iloc[0]

    rows = []
    for workers, group in runs.groupby("workers", sort=True):
        times = group.total_s
        median = times.median()
        first, last = date_range(group)
        row = dict(
            scheduler=scheduler, workers=int(workers), runs=len(group), median_s=median, min_s=times.min(), max_s=times.max(),
            q25_s=times.quantile(.25), q75_s=times.quantile(.75),
            iqr_s=times.quantile(.75) - times.quantile(.25),
            speedup_vs_baseline=reference / median, efficiency=reference / median / workers,
            speedup_min=reference / times.max(), speedup_max=reference / times.min(),
            efficiency_min=reference / times.max() / workers, efficiency_max=reference / times.min() / workers,
            months=int(jobs.months.iloc[0]), csv_gb=volume,
            throughput_gb_s=(group.csv_gb / times).median(), cpus=int(group.cpus.iloc[0]),
            mem_gb=group.mem_gb.iloc[0], cpu_hours_per_run=group.cpus.iloc[0] * median / 3600,
            baseline_cpu_hours_per_run=cpus_per_worker * reference / 3600,
            node=jobs.node.iloc[0], commit=jobs.commit.iloc[0], job_ids=",".join(group.job_id.unique()),
            baseline_median_s=reference, baseline_runs=len(baseline), baseline_path=str(baseline_path),
            baseline_commit=baseline_commit, baseline_memory_validated=baseline_memory_recorded,
            baseline_first_date=baseline_first, baseline_last_date=baseline_last,
            dask_first_date=first, dask_last_date=last,
            comparison="descriptive cross-run baseline; dates/commits may differ",
            submissions=";".join(map(str, submissions)),
        )
        row["cost_vs_baseline"] = row["cpu_hours_per_run"] / row["baseline_cpu_hours_per_run"]
        for stage in ["startup_s", "work_s", "shutdown_s", "combine_s"]:
            if stage in group:
                row[f"{stage}_median"] = pd.to_numeric(group[stage], errors="raise").median()
        for stage in ["read_s", "compute_s"]:
            if stage in group:
                row[f"{stage}_worker_sum_median"] = pd.to_numeric(group[stage], errors="raise").median()
        rows.append(row)
    return pd.DataFrame(rows)


def save_outputs(summary, output_dir):
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    output_dir = Path(output_dir)
    output_dir.mkdir(parents=True, exist_ok=True)
    scheduler = summary.scheduler.iloc[0]
    csv_path = output_dir / f"dask_{scheduler}_strong_scaling_summary.csv"
    png_path = output_dir / f"dask_{scheduler}_strong_scaling.png"
    summary.to_csv(csv_path, index=False)
    fig, axes = plt.subplots(1, 3, figsize=(15, 5.2))
    workers = summary.workers.to_numpy()
    metrics = [
        ("median_s", "min_s", "max_s", "Analysis runtime (seconds)"),
        ("speedup_vs_baseline", "speedup_min", "speedup_max", "Speedup vs sequential baseline"),
        ("efficiency", "efficiency_min", "efficiency_max", "Efficiency = speedup / workers"),
    ]
    for ax, (median, low, high, ylabel) in zip(axes, metrics):
        y = summary[median].to_numpy()
        ax.errorbar(workers, y, yerr=[y - summary[low], summary[high] - y],
                    fmt="o-", capsize=4, label="Median and min-max")
        ax.set_xscale("log", base=2)
        ax.set_xticks(workers, [str(w) for w in workers])
        ax.set_xlabel(f"Dask workers ({scheduler})")
        ax.set_ylabel(ylabel)
        ax.grid(alpha=.25)
    axes[0].axhline(summary.baseline_median_s.iloc[0], color="grey", linestyle="--",
                    label=f"Sequential baseline {summary.baseline_median_s.iloc[0]:.2f}s")
    axes[1].plot(workers, workers, color="grey", linestyle="--", label="Ideal linear speedup")
    axes[2].axhline(1, color="grey", linestyle="--", label="Ideal efficiency")
    for ax in axes:
        ax.legend(fontsize=8)
    fig.suptitle(f"Dask strong scaling ({scheduler}) on {summary.node.iloc[0]}: "
                 f"{summary.months.iloc[0]} months, {summary.csv_gb.iloc[0]:.3f} GB CSV")
    fig.text(.5, .02,
             "Descriptive comparison to a separate baseline run; dates/commits may differ. "
             "Speedup uses the sequential baseline, not Dask with one worker.\n"
             "Error bars show repetition ranges, not confidence intervals; the median baseline is held fixed.",
             ha="center", fontsize=8)
    fig.tight_layout(rect=(0, .08, 1, .95))
    fig.savefig(png_path, dpi=160)
    plt.close(fig)
    return csv_path, png_path


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--submission", type=Path, nargs="+", required=True)
    parser.add_argument("--baseline", type=Path, required=True)
    parser.add_argument("--results-dir", type=Path, default=ROOT / "results")
    parser.add_argument("--output-dir", type=Path, required=True)
    parser.add_argument("--min-reps", type=int, default=5)
    args = parser.parse_args()
    try:
        summary = load_dask_series(args.submission, args.baseline, args.results_dir, args.min_reps)
        csv_path, png_path = save_outputs(summary, args.output_dir)
    except (ValueError, OSError, pd.errors.EmptyDataError) as exc:
        parser.exit(2, f"Cannot analyse Dask strong scaling: {exc}\n")
    print(summary[["workers", "runs", "median_s", "min_s", "max_s", "speedup_vs_baseline",
                   "efficiency", "cpu_hours_per_run", "cost_vs_baseline"]].to_string(index=False))
    print("\nDescriptive cross-run comparison: baseline dates/commit may differ from the Dask series.")
    print(f"Baseline: {args.baseline}; median {summary.baseline_median_s.iloc[0]:.3f}s")
    print(f"Saved {csv_path}\nSaved {png_path}")


if __name__ == "__main__":
    main()

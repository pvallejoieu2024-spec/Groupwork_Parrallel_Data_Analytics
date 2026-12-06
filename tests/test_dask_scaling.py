"""Synthetic measurements distinguish sequential-reference strong scaling from weak scaling."""

from pathlib import Path
import sys

import pandas as pd
import pytest


sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "jobs"))
import plot_dask_scaling as strong


def fixture_series(tmp_path):
    manifest = []
    for workers, median in [(1, 120), (2, 60), (4, 30)]:
        job_id = str(100 + workers)
        manifest.append(dict(kind="dask", workers=workers, months=132, cpus=2 * workers,
                             mem_gb=workers, repetitions=5, node="fixture", job_id=job_id,
                             commit="newcode"))
        folder = tmp_path / "dask" / job_id
        folder.mkdir(parents=True)
        pd.DataFrame([
            dict(version="dask", workers=workers, threads_per_worker=1, months=132, repetition=rep,
                 total_s=float(seconds), csv_gb=13.157, cpus_available=2 * workers,
                 slurm_cpus_per_task=2 * workers, slurm_mem_per_node_mib=1024 * workers,
                 node="fixture", job_id=job_id, date="2026-12-05T12:00:00")
            for rep, seconds in enumerate([median - 2, median - 1, median, median + 1, median + 2], 1)
        ]).to_csv(folder / "timings_dask.csv", index=False)
    manifest_path = tmp_path / "submission.csv"
    pd.DataFrame(manifest).to_csv(manifest_path, index=False)
    baseline_path = tmp_path / "baseline.csv"
    pd.DataFrame([
        dict(version="baseline", workers=1, months=132, repetition=rep, total_s=float(seconds),
             csv_gb=13.157, cpus_available=2, node="fixture", job_id="oldjob", commit="oldcode",
             date="2026-12-03T12:00:00")
        for rep, seconds in enumerate([98, 99, 100, 101, 102], 1)
    ]).to_csv(baseline_path, index=False)
    return manifest_path, baseline_path


def test_uses_sequential_baseline_not_dask_one_worker(tmp_path):
    manifest, baseline = fixture_series(tmp_path)
    summary = strong.load_dask_series([manifest], baseline, tmp_path).set_index("workers")
    assert summary.loc[1, "speedup_vs_baseline"] == pytest.approx(100 / 120)
    assert summary.loc[2, "speedup_vs_baseline"] == pytest.approx(100 / 60)
    assert summary.loc[4, "efficiency"] == pytest.approx((100 / 30) / 4)
    assert summary.loc[4, "cpu_hours_per_run"] == pytest.approx(8 * 30 / 3600)
    assert summary.loc[4, "iqr_s"] == 2
    assert summary.loc[4, "baseline_commit"] == "oldcode"
    assert "descriptive" in summary.loc[4, "comparison"]
    assert not summary.loc[4, "baseline_memory_validated"]


@pytest.mark.parametrize("column,value,match", [
    ("months", 128, "number of months fixed"),
    ("kind", "dask_weak", "strong-scaling manifests only"),
    ("cpus", 3, "cpus per worker"),
    ("mem_gb", 3, "mem_gb per worker"),
    ("node", "other", "one node"),
    ("commit", "other", "one recorded commit"),
    ("repetitions", 4, "at least 5"),
])
def test_reject_incompatible_series(tmp_path, column, value, match):
    manifest, baseline = fixture_series(tmp_path)
    frame = pd.read_csv(manifest)
    frame.loc[1, column] = value
    frame.to_csv(manifest, index=False)
    with pytest.raises(ValueError, match=match):
        strong.load_dask_series([manifest], baseline, tmp_path)


@pytest.mark.parametrize("column,value,match", [
    ("node", "other", "node does not match"),
    ("months", 36, "months does not match"),
    ("version", "pool", "version does not match"),
    ("csv_gb", 5, "CSV input volumes"),
    ("cpus_available", 1, "does not match allocation"),
    ("repetition", 1, "duplicate repetitions"),
])
def test_reject_incompatible_baseline(tmp_path, column, value, match):
    manifest, baseline = fixture_series(tmp_path)
    frame = pd.read_csv(baseline)
    frame.loc[1, column] = value
    frame.to_csv(baseline, index=False)
    with pytest.raises(ValueError, match=match):
        strong.load_dask_series([manifest], baseline, tmp_path)


@pytest.mark.parametrize("column,value,match", [
    ("slurm_mem_per_node_mib", 9000, "does not match allocation"),
    ("csv_gb", 5, "CSV volume differs"),
    ("workers", 1, "workers does not match"),
    ("total_s", float("inf"), "finite and positive"),
])
def test_reject_incompatible_dask_measurements(tmp_path, column, value, match):
    manifest, baseline = fixture_series(tmp_path)
    path = tmp_path / "dask" / "102" / "timings_dask.csv"
    frame = pd.read_csv(path)
    frame.loc[1, column] = value
    frame.to_csv(path, index=False)
    with pytest.raises(ValueError, match=match):
        strong.load_dask_series([manifest], baseline, tmp_path)


def test_check_rows_and_multiple_manifests_and_explicit_outputs(tmp_path):
    manifest, baseline = fixture_series(tmp_path)
    frame = pd.read_csv(manifest)
    check = frame.iloc[0].copy()
    check["kind"], check["job_id"], check["mem_gb"] = "dask_check", 999, 2
    first, second = tmp_path / "first.csv", tmp_path / "second.csv"
    pd.concat([pd.DataFrame([check]), frame.iloc[:1]]).to_csv(first, index=False)
    frame.iloc[1:].to_csv(second, index=False)
    summary = strong.load_dask_series([first, second], baseline, tmp_path)
    csv_path, png_path = strong.save_outputs(summary, tmp_path / "explicit-output")
    assert csv_path.exists() and png_path.stat().st_size > 1000
    assert pd.read_csv(csv_path).loc[2, "baseline_median_s"] == 100


def test_reject_duplicate_job_and_short_baseline(tmp_path):
    manifest, baseline = fixture_series(tmp_path)
    with pytest.raises(ValueError, match="listed more than once"):
        strong.load_dask_series([manifest, manifest], baseline, tmp_path)
    pd.read_csv(baseline).iloc[:4].to_csv(baseline, index=False)
    with pytest.raises(ValueError, match="baseline requires at least 5"):
        strong.load_dask_series([manifest], baseline, tmp_path)


def test_baseline_identity_must_be_recorded(tmp_path):
    manifest, baseline = fixture_series(tmp_path)
    pd.read_csv(baseline).drop(columns=["version"]).to_csv(baseline, index=False)
    with pytest.raises(ValueError, match="baseline is missing version"):
        strong.load_dask_series([manifest], baseline, tmp_path)

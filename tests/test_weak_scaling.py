"""Synthetic timing fixtures verify weak-scaling maths and comparison rules."""

import importlib.util
from pathlib import Path

import pandas as pd
import pytest


SPEC = importlib.util.spec_from_file_location(
    "weak_scaling", Path(__file__).resolve().parents[1] / "jobs" / "plot_weak_scaling.py"
)
weak = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(weak)


def fixture_series(tmp_path, method="pool"):
    unit = "threads" if method == "duckdb" else "workers"
    manifest = []
    for workers, median, gb in [(1, 10, .4), (2, 12, .9), (4, 20, 1.8)]:
        job_id = str(100 + workers)
        manifest.append(dict(kind=f"{method}_weak", **{unit: workers}, months=workers * 4,
                             cpus=workers * 2, mem_gb=workers, repetitions=5,
                             node="fixture", job_id=job_id, commit="abc123"))
        folder = tmp_path / method / job_id
        folder.mkdir(parents=True)
        pd.DataFrame([
            dict(version=method, **{unit: workers}, months=workers * 4, repetition=rep,
                 total_s=float(seconds), csv_gb=gb, cpus_available=workers * 2,
                 node="fixture", job_id=job_id)
            for rep, seconds in enumerate([median - 2, median - 1, median, median + 1, median + 2], 1)
        ]).to_csv(folder / f"timings_{method}.csv", index=False)
    path = tmp_path / "submission.csv"
    pd.DataFrame(manifest).to_csv(path, index=False)
    return path


@pytest.mark.parametrize("method", ["pool", "dask", "duckdb"])
def test_weak_efficiency_uses_small_input_reference_without_dividing_by_workers(tmp_path, method):
    path = fixture_series(tmp_path, method)
    summary = weak.load_weak_series([path], tmp_path, method).set_index("parallel_units")
    assert summary.loc[1, "weak_efficiency"] == 1
    assert summary.loc[2, "weak_efficiency"] == pytest.approx(10 / 12)
    assert summary.loc[4, "weak_efficiency"] == pytest.approx(.5)
    assert summary.loc[4, "cpu_hours_per_run"] == pytest.approx(8 * 20 / 3600)
    assert summary.loc[2, "throughput_gb_s"] == pytest.approx(.9 / 12)
    # Months balance exactly; actual bytes need not balance exactly.
    assert summary.loc[2, "csv_gb_per_unit"] == pytest.approx(.45)
    assert summary.loc[4, "min_s"] == 18
    assert summary.loc[4, "max_s"] == 22
    assert summary.loc[4, "iqr_s"] == 2


@pytest.mark.parametrize("column,value,match", [
    ("months", 9, "months per"),
    ("cpus", 3, "cpus per"),
    ("mem_gb", 3, "mem_gb per"),
    ("node", "other", "same node"),
    ("commit", "different", "same recorded commit"),
    ("kind", "pool", "incompatible or strong"),
    ("repetitions", 4, "at least 5"),
])
def test_reject_incompatible_manifest(tmp_path, column, value, match):
    path = fixture_series(tmp_path)
    frame = pd.read_csv(path)
    frame.loc[1, column] = value
    frame.to_csv(path, index=False)
    with pytest.raises(ValueError, match=match):
        weak.load_weak_series([path], tmp_path)


@pytest.mark.parametrize("column,value,match", [
    ("node", "other", "node does not match"),
    ("workers", 3, "workers does not match"),
    ("cpus_available", 8, "does not match allocation"),
    ("slurm_cpus_per_task", 8, "does not match allocation"),
    ("slurm_mem_per_node_mib", 8192, "does not match allocation"),
    ("repetition", 1, "incomplete or duplicate"),
    ("total_s", float("inf"), "finite and positive"),
    ("csv_gb", .7, "different CSV volumes"),
])
def test_reject_incompatible_timing_rows(tmp_path, column, value, match):
    path = fixture_series(tmp_path)
    timing = tmp_path / "pool" / "102" / "timings_pool.csv"
    frame = pd.read_csv(timing)
    frame.loc[1, column] = value
    frame.to_csv(timing, index=False)
    with pytest.raises(ValueError, match=match):
        weak.load_weak_series([path], tmp_path)


def test_requires_reference_and_complete_repetitions(tmp_path):
    path = fixture_series(tmp_path)
    frame = pd.read_csv(path)
    frame.iloc[1:].to_csv(path, index=False)
    with pytest.raises(ValueError, match="one-worker/thread reference"):
        weak.load_weak_series([path], tmp_path)


def test_checks_are_ignored_and_outputs_are_explicit(tmp_path):
    path = fixture_series(tmp_path, "dask")
    frame = pd.read_csv(path)
    check = frame.iloc[0].copy()
    check["kind"] = "dask_check"
    check["job_id"] = 999
    pd.concat([pd.DataFrame([check]), frame]).to_csv(path, index=False)
    summary = weak.load_weak_series([path], tmp_path)
    output = tmp_path / "explicit-output"
    csv_path, png_path = weak.save_outputs(summary, output)
    assert csv_path.parent == output
    assert png_path.stat().st_size > 1000
    saved = pd.read_csv(csv_path)
    assert list(saved.months) == [4, 8, 16]
    assert saved.loc[2, "weak_efficiency"] == pytest.approx(.5)


def test_multiple_manifests_must_not_list_same_job_twice(tmp_path):
    path = fixture_series(tmp_path)
    with pytest.raises(ValueError, match="listed more than once"):
        weak.load_weak_series([path, path], tmp_path)


def test_multiple_explicit_manifests_can_cover_one_series(tmp_path):
    path = fixture_series(tmp_path)
    frame = pd.read_csv(path)
    first, second = tmp_path / "first.csv", tmp_path / "second.csv"
    frame.iloc[:1].to_csv(first, index=False)
    frame.iloc[1:].to_csv(second, index=False)
    summary = weak.load_weak_series([first, second], tmp_path)
    assert list(summary.parallel_units) == [1, 2, 4]
    assert summary.loc[2, "weak_efficiency"] == pytest.approx(.5)


def test_method_must_match_manifest(tmp_path):
    path = fixture_series(tmp_path)
    with pytest.raises(ValueError, match="Requested dask"):
        weak.load_weak_series([path], tmp_path, "dask")

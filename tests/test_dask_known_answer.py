"""Small independent expected answers for the Dask DataFrame path; no data download."""

import math
from pathlib import Path
import sys

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "jobs"))
sys.path.insert(0, str(ROOT / "tests"))
import baseline_congestion2 as base  # noqa: E402
import dask_congestion as dask_job  # noqa: E402
from check_dask import compare_results  # noqa: E402
from test_known_answer import HEADER, JANUARY, FEBRUARY  # noqa: E402


@pytest.fixture(scope="module")
def monthly_files(tmp_path_factory):
    folder = tmp_path_factory.mktemp("dask-known-answer")
    files = []
    for month, rows in (("January", JANUARY), ("February", FEBRUARY)):
        path = folder / f"BTS_Flights_{month}_2015.csv"
        path.write_text("\n".join([HEADER, *rows]) + "\n")
        files.append(path)
    return files


@pytest.fixture(scope="module")
def output(monthly_files):
    return dask_job.run_dask(monthly_files, workers=2)


def test_whole_month_partitions(monthly_files):
    monthly, reduced = dask_job.build_monthly_graph(monthly_files)
    assert monthly.npartitions == reduced.npartitions == 2
    assert list(monthly.columns) == base.COLUMNS


def test_known_answer(output):
    results, corr, times = output
    airport = results["airport_hour"]
    assert sorted(airport.index.tolist()) == [("AAA", 8), ("BBB", 14)]
    aaa = airport.loc[("AAA", 8)]
    for name, value in {
        "scheduled_flights": 4, "valid_departures": 3, "delayed_flights": 1,
        "dep_delay_min": 22, "taxi_out_min": 42, "taxi_out_flights": 3,
        "carrier_delay_min": 5, "nas_delay_min": 10, "late_aircraft_delay_min": 5,
        "weather_delay_min": 0, "security_delay_min": 0,
    }.items():
        assert aaa[name] == value
    for name, value in {
        "delay_share": 1 / 3, "mean_dep_delay_min": 22 / 3,
        "mean_taxi_out_min": 14, "carrier_share": 0.25,
        "nas_share": 0.5, "late_aircraft_share": 0.25,
    }.items():
        assert aaa[name] == pytest.approx(value)
    assert math.isnan(airport.loc[("BBB", 14), "mean_taxi_out_min"])
    assert math.isnan(airport.loc[("BBB", 14), "carrier_share"])
    level = results["by_level"]
    assert tuple(level.loc["1-2", ["airport_date_hours", "valid_departures", "delayed_flights", "dep_delay_min"]]) == (2, 2, 0, 5)
    assert tuple(level.loc["3-5", ["airport_date_hours", "valid_departures", "delayed_flights", "dep_delay_min"]]) == (1, 2, 1, 17)
    assert tuple(results["carrier_level"].loc[("AA", "3-5"), ["valid_departures", "delayed_flights", "dep_delay_min"]]) == (2, 1, 17)
    assert tuple(results["weekday_level"].loc[(4, "3-5"), ["valid_departures", "delayed_flights", "dep_delay_min"]]) == (2, 1, 17)
    assert corr == pytest.approx(1.0)
    assert all(times[key] >= 0 for key in ("startup_s", "work_s", "shutdown_s", "combine_s", "read_s", "compute_s"))
    assert times["total_s"] >= times["work_s"]


def test_all_tables_equal_baseline(monthly_files, output):
    expected, expected_corr, _ = base.run_baseline(monthly_files)
    compare_results(expected, expected_corr, output[0], output[1])
    

def test_threads_scheduler_equals_baseline(monthly_files):
    """Workers as threads of one process must give the same tables."""
    expected, expected_corr, _ = base.run_baseline(monthly_files)
    actual, actual_corr, _ = dask_job.run_dask(monthly_files, workers=2, processes=False)
    compare_results(expected, expected_corr, actual, actual_corr)
    

def test_matching_undefined_correlation(tmp_path):
    path = tmp_path / "constant.csv"
    path.write_text(HEADER + "\n" + JANUARY[3] + "\n")
    expected, expected_corr, _ = base.run_baseline([path])
    actual, actual_corr, _ = dask_job.run_dask([path], workers=1)
    assert math.isnan(expected_corr) and math.isnan(actual_corr)
    compare_results(expected, expected_corr, actual, actual_corr)


@pytest.mark.parametrize("workers,memory", [(0, "768MiB"), (-1, "768MiB"), (1, "0B"), (1, "nonsense")])
def test_invalid_resources_rejected(monthly_files, workers, memory):
    with pytest.raises(ValueError):
        dask_job.validate_options(monthly_files, workers, memory)


def test_missing_or_duplicate_inputs_rejected(monthly_files, tmp_path):
    with pytest.raises(ValueError):
        dask_job.validate_options([], 1, "768MiB")
    with pytest.raises(ValueError):
        dask_job.validate_options([monthly_files[0], monthly_files[0]], 1, "768MiB")
    with pytest.raises(FileNotFoundError):
        dask_job.validate_options([tmp_path / "missing.csv"], 1, "768MiB")

"""Check conversion fidelity and the paired benchmark with hand-made flights."""
import importlib.util
import math
from pathlib import Path
import sys

import pandas as pd
import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / 'jobs'))
import baseline_congestion2 as base
import parquet_benchmark as parquet

fixture_spec = importlib.util.spec_from_file_location('known_fixture', ROOT / 'tests/test_known_answer.py')
fixture = importlib.util.module_from_spec(fixture_spec)
fixture_spec.loader.exec_module(fixture)


def tiny_files(tmp_path):
    raw = tmp_path / 'raw' / '2015'
    raw.mkdir(parents=True)
    for month, rows in [('January', fixture.JANUARY), ('February', fixture.FEBRUARY)]:
        (raw / f'BTS_Flights_{month}_2015.csv').write_text('\n'.join([fixture.HEADER, *rows]) + '\n')
    return base.list_month_files(raw.parent, 2, 2015, 2015)


def test_round_trip_and_analysis(tmp_path):
    files = tiny_files(tmp_path)
    converted, manifest = parquet.convert_files(files, tmp_path / 'parquet')
    assert manifest['columns'] == base.COLUMNS
    assert [entry['rows'] for entry in manifest['files']] == [5, 1]
    for csv_path, parquet_path in zip(files, converted):
        pd.testing.assert_frame_equal(base.read_month(csv_path), parquet.read_parquet(parquet_path))
    expected, expected_corr, _ = base.run_baseline(files)
    actual, actual_corr, _ = parquet.run_format(converted, parquet.read_parquet)
    parquet.assert_equivalent(expected, actual, expected_corr, actual_corr)
    assert actual['airport_hour'].loc[('AAA', 8), 'scheduled_flights'] == 4
    assert actual_corr == pytest.approx(1.0)
    with pytest.raises(FileExistsError):
        parquet.convert_files(files, tmp_path / 'parquet')


def test_paired_runs_and_metadata(tmp_path):
    files = tiny_files(tmp_path)
    out = tmp_path / 'results'
    result = parquet.benchmark(files, tmp_path / 'parquet', out, repetitions=2)
    times = pd.read_csv(out / 'timings_formats.csv')
    assert times['version'].tolist() == ['csv', 'parquet', 'parquet', 'csv']
    assert len(times) == 4 and times['correctness'].eq('PASS').all()
    assert times['write_s'].ge(0).all()
    assert result['repetitions_per_format'] == 2 and result['correctness'] == 'PASS'
    with pytest.raises(FileExistsError):
        parquet.benchmark(files, tmp_path / 'other_parquet', out, repetitions=1)


def test_break_even_boundaries():
    assert parquet.break_even(10, 5, 3) == 5
    assert parquet.break_even(10, 5, 2) == 4
    assert parquet.break_even(10, 5, 5) is None
    assert parquet.break_even(10, 4, 5) is None

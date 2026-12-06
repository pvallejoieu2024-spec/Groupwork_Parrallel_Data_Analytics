"""Course-aligned threaded graph, real expected answers and scaling formulas."""
import sys
from pathlib import Path
import pytest
ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / 'jobs'))
sys.path.insert(0, str(ROOT / 'tests'))
import baseline_congestion2 as base
import course_dask_benchmark as course
import parquet_benchmark as parquet
from test_known_answer import HEADER, JANUARY, FEBRUARY


def test_threaded_csv_and_parquet(tmp_path):
    raw = tmp_path / 'raw' / '2015'
    raw.mkdir(parents=True)
    for month, rows in [('January', JANUARY), ('February', FEBRUARY)]:
        (raw / f'BTS_Flights_{month}_2015.csv').write_text('\n'.join([HEADER, *rows]) + '\n')
    files = base.list_month_files(raw.parent, 2, 2015, 2015)
    expected, corr, _ = base.run_baseline(files)
    parquets, _ = parquet.convert_files(files, tmp_path / 'parquet')
    for inputs in [files, parquets]:
        for workers in [1, 2]:
            result, actual_corr, times = course.run_threads(inputs, workers)
            parquet.assert_equivalent(expected, result, corr, actual_corr)
            assert result['airport_hour'].loc[('AAA', 8), 'scheduled_flights'] == 4
            assert actual_corr == pytest.approx(1.0)
            assert times['total_s'] >= times['work_s'] > 0


def test_grid():
    assert course.grid([1, 2, 4], 132, None) == [(1, 132), (2, 132), (4, 132)]
    assert course.grid([1, 2, 32], 132, 4) == [(1, 4), (2, 8), (32, 128)]
    for workers, months, per in [([2], 132, None), ([1, 1], 132, None), ([1, 64], 132, None), ([1, 32], 132, 5)]:
        with pytest.raises(ValueError): course.grid(workers, months, per)


def test_scaling_formulas():
    def row(kind, w, n, t):
        return dict(version=kind, workers=w, months=n, total_s=t, csv_gb=n / 10, allocated_slurm_cpus=64)
    strong = course.summarise([row('baseline', 1, 132, 100), row('dask_threads', 1, 132, 110), row('dask_threads', 4, 132, 25)], False)
    four = next(r for r in strong if r['workers'] == 4)
    assert four['speedup_vs_sequential'] == 4 and four['strong_efficiency'] == 1
    assert four['speedup_vs_own_one_thread'] == 4.4
    assert four['allocated_cpu_hours'] == pytest.approx(64 * 25 / 3600)
    weak = course.summarise([row('baseline', 1, 4, 12), row('baseline', 1, 16, 48), row('dask_threads', 1, 4, 10), row('dask_threads', 4, 16, 12.5)], True)
    assert len(weak) == 2
    assert weak[1]['weak_efficiency'] == .8


@pytest.mark.parametrize('cpus,mem,blas', [('2', '2048', '1'), ('4', '1024', '1'), ('4', '2048', '8')])
def test_invalid_batch_resources_fail_before_output(tmp_path, monkeypatch, cpus, mem, blas):
    for key, value in {'SLURM_JOB_ID': 'test', 'SLURM_JOB_PARTITION': 'cpu',
                       'SLURM_CPUS_PER_TASK': cpus, 'SLURM_MEM_PER_NODE': mem,
                       'OMP_NUM_THREADS': '1', 'OPENBLAS_NUM_THREADS': blas,
                       'MKL_NUM_THREADS': '1', 'NUMEXPR_NUM_THREADS': '1'}.items():
        monkeypatch.setenv(key, value)
    out = tmp_path / 'not_created'
    monkeypatch.setattr(sys, 'argv', ['course', '--workers', '1', '2', '--months', '2', '--results-dir', str(out)])
    with pytest.raises(SystemExit) as error:
        course.main()
    assert error.value.code == 2
    assert not out.exists()

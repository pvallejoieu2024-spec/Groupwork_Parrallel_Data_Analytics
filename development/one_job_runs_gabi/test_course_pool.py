"""Small expected-answer checks for the fixed-allocation process-pool sweep."""
import csv
from concurrent.futures import Future
import json
from pathlib import Path
import queue
import sys
import threading

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / 'jobs'))
sys.path.insert(0, str(ROOT / 'tests'))
import baseline_congestion2 as base
import course_pool_benchmark as course_pool
import parquet_benchmark as parquet
from test_known_answer import HEADER, JANUARY, FEBRUARY


@pytest.fixture
def raw(tmp_path):
    folder = tmp_path / 'raw' / '2015'
    folder.mkdir(parents=True)
    for month, rows in [('January', JANUARY), ('February', FEBRUARY)]:
        (folder / f'BTS_Flights_{month}_2015.csv').write_text('\n'.join([HEADER, *rows]) + '\n')
    return folder.parent


@pytest.mark.parametrize('workers', [1, 2])
def test_spawn_pool_matches_hand_answer(raw, workers):
    files = base.list_month_files(raw, 2, 2015, 2015)
    expected, expected_corr, _ = base.run_baseline(files)
    actual, corr, times, evidence = course_pool.run_pinned_pool(files, workers)
    parquet.assert_equivalent(expected, actual, expected_corr, corr)
    airport = actual['airport_hour'].loc[('AAA', 8)]
    assert airport['scheduled_flights'] == 4
    assert airport['valid_departures'] == 3
    assert airport['delayed_flights'] == 1
    assert airport['dep_delay_min'] == 22
    assert corr == pytest.approx(1.0)
    assert evidence['workers_started'] == workers
    assert len({record['pid'] for record in evidence['placements']}) == workers
    assert evidence['workers_used']
    assert times['pool_start_s'] > 0 and times['work_s'] > 0
    assert times['total_s'] >= times['pool_start_s'] + times['work_s']


def test_worker_initializer_replaces_inherited_mask(monkeypatch):
    # Simulate a child inheriting the baseline's one-core mask. Its own
    # assignment must replace that mask, not simply intersect with it.
    affinity = {14}
    calls = []

    def set_affinity(pid, cpus):
        calls.append((pid, set(cpus)))
        affinity.clear()
        affinity.update(cpus)

    monkeypatch.setattr(course_pool.os, 'sched_setaffinity', set_affinity, raising=False)
    monkeypatch.setattr(course_pool.os, 'sched_getaffinity', lambda pid: set(affinity), raising=False)
    monkeypatch.setattr(course_pool, '_limit_native_threads', lambda: [])
    assignments, ready = queue.Queue(), queue.Queue()
    assignments.put(15)
    course_pool._initialise_worker(assignments, ready, threading.Event())
    record = ready.get_nowait()
    assert calls == [(0, {15})]
    assert record['assigned_cpu'] == 15 and record['affinity'] == [15]


def test_placement_validation_rejects_shared_or_unpinned_workers():
    valid = [{'pid': 100, 'assigned_cpu': 14, 'affinity': [14]},
             {'pid': 101, 'assigned_cpu': 15, 'affinity': [15]}]
    course_pool.validate_placements(valid, 2, [14, 15])
    for invalid in [valid[:1], [valid[0], valid[0]],
                    [valid[0], {'pid': 101, 'assigned_cpu': 14, 'affinity': [14]}],
                    [valid[0], {'pid': 101, 'assigned_cpu': 15, 'affinity': [14, 15]}]]:
        with pytest.raises(ValueError):
            course_pool.validate_placements(invalid, 2, [14, 15])


def test_initializer_failure_does_not_wait_for_startup_deadline():
    failed = Future()
    failed.set_exception(RuntimeError('initializer failed'))
    with pytest.raises(RuntimeError, match='Worker startup failed'):
        course_pool.wait_for_workers(queue.Queue(), [failed], 1, timeout=.5)


@pytest.mark.parametrize('cpus,mem,blas', [('2', '2048', '1'), ('4', '1024', '1'), ('4', '2048', '8')])
def test_bad_batch_resources_fail_before_output(tmp_path, monkeypatch, cpus, mem, blas):
    for name, value in {'SLURM_JOB_ID': 'validation', 'SLURM_JOB_PARTITION': 'cpu',
                        'SLURM_CPUS_PER_TASK': cpus, 'SLURM_MEM_PER_NODE': mem,
                        'OMP_NUM_THREADS': '1', 'OPENBLAS_NUM_THREADS': blas,
                        'MKL_NUM_THREADS': '1', 'NUMEXPR_NUM_THREADS': '1'}.items():
        monkeypatch.setenv(name, value)
    target = tmp_path / 'must_not_exist'
    monkeypatch.setattr(sys, 'argv', ['course-pool', '--workers', '1', '2',
                                    '--months-per-worker', '1', '--results-dir', str(target)])
    with pytest.raises(SystemExit) as error:
        course_pool.main()
    assert error.value.code == 2
    assert not target.exists()


def test_small_cli_produces_only_labelled_local_evidence(raw, tmp_path, monkeypatch):
    output = tmp_path / 'local-results'
    monkeypatch.setattr(sys, 'argv', ['course-pool', '--allow-local', '--workers', '1', '2',
                                    '--months-per-worker', '1', '--repetitions', '1',
                                    '--data-dir', str(raw), '--results-dir', str(output)])
    course_pool.main()
    conditions = json.loads((output / 'conditions.json').read_text())
    assert conditions['scope'] == 'local_test'
    assert conditions['process_start_method'] == 'spawn'
    assert conditions['configurations'] == [[1, 1], [2, 2]]
    assert 'parallel_pool.py' in conditions['source_sha256']
    with (output / 'timings.csv').open() as stream:
        rows = list(csv.DictReader(stream))
    assert len(rows) == 4 and {row['scope'] for row in rows} == {'local_test'}
    assert {row['correctness'] for row in rows} == {'PASS'}
    summary = json.loads((output / 'summary.json').read_text())
    assert len(summary) == 2 and summary[0]['weak_efficiency'] == 1.0
    assert {row['version'] for row in summary} == {'pool_processes'}
    placements = [json.loads(line) for line in (output / 'worker_placements.jsonl').read_text().splitlines()]
    assert [row['workers_started'] for row in placements] == [1, 2]
    assert (output / 'scaling.png').stat().st_size > 0

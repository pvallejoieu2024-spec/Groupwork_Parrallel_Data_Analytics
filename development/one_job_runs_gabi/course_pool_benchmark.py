"""Process-pool weak scaling: all worker counts in one fixed batch allocation.

Each worker reads and reduces a complete month using parallel_pool.work_on_month.
Only scheduling and affinity are new. Worker startup is measured after every
worker has reported ready; each worker is pinned to a different physical core.
Small --allow-local runs are correctness checks, never cluster measurements.
"""

import argparse
from concurrent.futures import ProcessPoolExecutor
import datetime
import hashlib
import json
import multiprocessing as mp
import os
from pathlib import Path
import queue
import socket
import subprocess
import sys
import time

import numpy as np
import pandas as pd
import pyarrow as pa

sys.path.insert(0, str(Path(__file__).resolve().parent))
import baseline_congestion2 as base
import parallel_pool as original_pool
import course_dask_benchmark as course
import parquet_benchmark as parquet

_START_GATE = None
_ASSIGNED_CPU = None
_NATIVE_LIMITER = None
THREAD_VARIABLES = ('OMP_NUM_THREADS', 'OPENBLAS_NUM_THREADS',
                    'MKL_NUM_THREADS', 'NUMEXPR_NUM_THREADS')


def _limit_native_threads():
    global _NATIVE_LIMITER
    from threadpoolctl import threadpool_info, threadpool_limits
    _NATIVE_LIMITER = threadpool_limits(limits=1)
    pa.set_cpu_count(1)
    pa.set_io_thread_count(1)
    info = threadpool_info()
    if any(item.get('num_threads', 1) != 1 for item in info):
        raise RuntimeError('A worker native thread pool is not limited to one')
    return info


def _initialise_worker(assignments, ready, start_gate):
    """Assign a unique core explicitly, rather than inheriting the main mask."""
    global _START_GATE, _ASSIGNED_CPU
    _START_GATE = start_gate
    _ASSIGNED_CPU = assignments.get(timeout=60)
    if _ASSIGNED_CPU is not None:
        os.sched_setaffinity(0, {_ASSIGNED_CPU})
    affinity = sorted(os.sched_getaffinity(0)) if hasattr(os, 'sched_getaffinity') else None
    if _ASSIGNED_CPU is not None and affinity != [_ASSIGNED_CPU]:
        raise RuntimeError('Worker affinity does not match its assigned CPU')
    native = _limit_native_threads()
    ready.put({'pid': os.getpid(), 'assigned_cpu': _ASSIGNED_CPU,
               'affinity': affinity, 'native_threadpools': native,
               'arrow_cpu_threads': pa.cpu_count(), 'arrow_io_threads': pa.io_thread_count()})


def _startup_wait():
    # Blocking startup tasks ensure the executor creates every worker before
    # any one worker can complete several trivial warm-up tasks on its own.
    if _START_GATE is None or not _START_GATE.wait(timeout=180):
        raise TimeoutError('Worker startup gate was not released')
    return os.getpid()


def _work_month(path):
    partial, read_s, compute_s = original_pool.work_on_month(path)
    affinity = sorted(os.sched_getaffinity(0)) if hasattr(os, 'sched_getaffinity') else None
    return {'partial': partial, 'read_s': read_s, 'compute_s': compute_s,
            'pid': os.getpid(), 'assigned_cpu': _ASSIGNED_CPU,
            'affinity': affinity, 'peak_process_mib': base.peak_memory_mib()}


def validate_placements(records, workers, pinned_cpus=None):
    if len(records) != workers or len({record['pid'] for record in records}) != workers:
        raise ValueError('Every configured worker must report a unique process ID')
    if pinned_cpus is not None:
        expected = set(pinned_cpus)
        if len(expected) != workers or {record['assigned_cpu'] for record in records} != expected:
            raise ValueError('Workers were not assigned distinct requested CPUs')
        if any(record['affinity'] != [record['assigned_cpu']] for record in records):
            raise ValueError('A worker is not pinned to its one assigned CPU')


def wait_for_workers(ready, startup_tasks, workers, timeout=180):
    """Detect initializer failures immediately, without a long queue timeout."""
    deadline = time.monotonic() + timeout
    records = []
    while len(records) < workers:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise TimeoutError('Not all process-pool workers reported ready')
        try:
            records.append(ready.get(timeout=min(.1, remaining)))
        except queue.Empty:
            for task in startup_tasks:
                if task.done() and task.exception() is not None:
                    raise RuntimeError('Worker startup failed; inspect the initializer error') from task.exception()
    return records


def run_pinned_pool(files, workers, pinned_cpus=None):
    """Return shared analytical outputs, measured phases and worker evidence.

    spawn is explicit on every platform and recorded in conditions.json. The
    coordinator may use the worker core set; it does not claim an extra core.
    For batch runs pinned_cpus must come from the job's physical-core inventory.
    """
    if workers < 1 or not files:
        raise ValueError('Positive worker count and nonempty input required')
    try:
        import threadpoolctl  # noqa: F401
    except ImportError as error:
        raise RuntimeError('threadpoolctl is required; use the documented course Python environment') from error
    if pinned_cpus is not None:
        if not hasattr(os, 'sched_getaffinity') or not hasattr(os, 'sched_setaffinity'):
            raise ValueError('Pinned workers require Linux CPU affinity support')
        if len(pinned_cpus) != workers or len(set(pinned_cpus)) != workers:
            raise ValueError('Choose exactly one distinct CPU per worker')
        if not set(pinned_cpus).issubset(os.sched_getaffinity(0)):
            raise ValueError('Restore the coordinator worker-core mask before starting the pool')
        if len(course.physical_cpu_representatives(set(pinned_cpus))) != workers:
            raise ValueError('Requested worker CPUs are not distinct physical cores')

    started = time.perf_counter()
    context = mp.get_context('spawn')
    assignments = context.Queue()
    ready = context.Queue()
    gate = context.Event()
    for cpu in (pinned_cpus if pinned_cpus is not None else [None] * workers):
        assignments.put(cpu)
    executor = None
    placements = []
    outputs = []
    try:
        executor = ProcessPoolExecutor(max_workers=workers, mp_context=context,
                                       initializer=_initialise_worker,
                                       initargs=(assignments, ready, gate))
        startup_tasks = [executor.submit(_startup_wait) for _ in range(workers)]
        placements = wait_for_workers(ready, startup_tasks, workers)
        validate_placements(placements, workers, pinned_cpus)
        gate.set()
        for task in startup_tasks:
            task.result(timeout=180)
        pool_start_s = time.perf_counter() - started

        phase = time.perf_counter()
        # Executor.map preserves input order, so the baseline's ordered
        # reduction and floating-point semantics are retained.
        outputs = list(executor.map(_work_month, files, chunksize=1))
        work_s = time.perf_counter() - phase
        placed = {record['pid']: record for record in placements}
        for record in outputs:
            if record['pid'] not in placed or record['affinity'] != placed[record['pid']]['affinity']:
                raise ValueError('Worker affinity changed while processing monthly data')
    finally:
        phase = time.perf_counter()
        gate.set()
        if executor is not None:
            executor.shutdown(wait=True, cancel_futures=True)
        assignments.close()
        ready.close()
        assignments.join_thread()
        ready.join_thread()
        shutdown_s = time.perf_counter() - phase

    phase = time.perf_counter()
    results, corr = base.finalize(base.combine([record['partial'] for record in outputs]))
    combine_s = time.perf_counter() - phase
    total_s = time.perf_counter() - started
    timings = {'read_s': sum(record['read_s'] for record in outputs),
               'compute_s': sum(record['compute_s'] for record in outputs),
               'pool_start_s': pool_start_s, 'work_s': work_s,
               'shutdown_s': shutdown_s, 'combine_s': combine_s, 'total_s': total_s}
    evidence = {'workers_started': workers,
                'placements': sorted(placements, key=lambda record: record['pid']),
                'workers_used': sorted({record['pid'] for record in outputs}),
                'peak_worker_process_mib': max(record['peak_process_mib'] for record in outputs)}
    return results, corr, timings, evidence


def plot_weak(summary, output_dir, local):
    import matplotlib
    matplotlib.use('Agg')
    import matplotlib.pyplot as plt
    x = [row['workers'] for row in summary]
    medians = [row['median_s'] for row in summary]
    fig, axes = plt.subplots(1, 2, figsize=(10, 4), constrained_layout=True)
    axes[0].errorbar(x, medians,
                    yerr=[[row['median_s'] - row['min_s'] for row in summary],
                          [row['max_s'] - row['median_s'] for row in summary]],
                    marker='o', capsize=3)
    axes[0].set_ylabel('Analysis runtime (s), median and min/max')
    axes[1].plot(x, [row['weak_efficiency'] for row in summary], marker='o', label='Measured')
    axes[1].axhline(1, linestyle='--', color='gray', label='Ideal')
    axes[1].set_ylabel('Weak efficiency T(1) / T(W)')
    axes[1].legend(frameon=False)
    for ax in axes:
        ax.set_xscale('log', base=2)
        ax.set_xticks(x, [str(value) for value in x])
        ax.set_xlabel('Process-pool workers (local, unpinned)' if local
                      else 'Process-pool workers, one physical core each')
        ax.grid(alpha=.2)
    fig.suptitle(('Local correctness validation (unpinned)' if local else 'Batch benchmark')
                 + ': process-pool weak scaling on CSV')
    fig.savefig(output_dir / 'scaling.png', dpi=180)
    plt.close(fig)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--workers', type=int, nargs='+', default=[1, 2, 4, 8, 16, 32])
    parser.add_argument('--months-per-worker', type=int, default=4)
    parser.add_argument('--repetitions', type=int, default=5)
    parser.add_argument('--data-dir', type=Path, default=base.DEFAULT_DATA_DIR)
    parser.add_argument('--results-dir', type=Path, required=True)
    parser.add_argument('--allow-local', action='store_true', help='At most 2 workers/2 months; correctness only')
    args = parser.parse_args()
    try:
        configurations = course.grid(args.workers, 132, args.months_per_worker)
    except ValueError as error:
        parser.error(str(error))
    if args.repetitions < 1 or (not args.allow_local and args.repetitions < 5):
        parser.error('Final batch measurements require at least five repetitions')
    if args.allow_local and (max(args.workers) > 2 or max(n for _, n in configurations) > 2):
        parser.error('--allow-local is restricted to 2 workers and 2 months for correctness checks')

    cpus = int(os.getenv('SLURM_CPUS_PER_TASK', '0'))
    memory_mib = int(os.getenv('SLURM_MEM_PER_NODE', '0'))
    if not args.allow_local:
        if os.getenv('SLURM_JOB_PARTITION') != 'cpu' or not os.getenv('SLURM_JOB_ID'):
            parser.error('Use sbatch -p cpu; interactive Jupyter is for small correctness tests')
        if cpus < 2 * max(args.workers) or memory_mib < 1024 * max(args.workers):
            parser.error('Request at least 2 Slurm CPUs and 1 GiB per maximum configured worker count')
        if any(os.getenv(name) != '1' for name in THREAD_VARIABLES):
            parser.error('Set all native thread variables to 1 before starting Python')
    if args.results_dir.exists():
        parser.error('Use a new results directory; do not mix separate batch jobs')
    allowed = set(os.sched_getaffinity(0)) if hasattr(os, 'sched_getaffinity') else None
    cores = course.physical_cpu_representatives(allowed) if allowed is not None and sys.platform == 'linux' else None
    if not args.allow_local and (cores is None or len(cores) < max(args.workers)):
        parser.error('The allocation does not expose enough distinct physical cores')
    try:
        from threadpoolctl import threadpool_info
    except ImportError:
        parser.error('threadpoolctl is required to verify native thread limits')
    native = threadpool_info()
    if not args.allow_local and any(pool.get('num_threads', 1) != 1 for pool in native):
        parser.error('A loaded native thread pool is not limited to one')
    pa.set_cpu_count(1)
    pa.set_io_thread_count(1)
    sources = {n: base.list_month_files(args.data_dir.expanduser(), n, base.FIRST_YEAR, base.LAST_YEAR)
               for n in {n for _, n in configurations}}
    try:
        commit = subprocess.check_output(['git', 'rev-parse', 'HEAD'], text=True, stderr=subprocess.DEVNULL).strip()
    except (OSError, subprocess.CalledProcessError):
        commit = 'archive-snapshot'
    hashes = {Path(module.__file__).name: hashlib.sha256(Path(module.__file__).read_bytes()).hexdigest()
              for module in [sys.modules[__name__], base, original_pool, course, parquet]}
    conditions = {'scope': 'local_test' if args.allow_local else 'batch',
                  'experiment': 'weak', 'version': 'pool_processes', 'input_format': 'csv',
                  'node': socket.gethostname(), 'job_id': os.getenv('SLURM_JOB_ID', 'local'),
                  'git_commit': commit, 'source_sha256': hashes,
                  'configurations': configurations, 'repetitions': args.repetitions,
                  'months_per_worker': args.months_per_worker,
                  'allocated_slurm_cpus': cpus, 'allocated_memory_mib': memory_mib,
                  'initial_job_affinity': sorted(allowed) if allowed is not None else None,
                  'physical_core_representatives': cores, 'process_start_method': 'spawn',
                  'native_thread_env': {name: os.getenv(name) for name in THREAD_VARIABLES},
                  'native_threadpools': native, 'arrow_cpu_threads': pa.cpu_count(),
                  'arrow_io_threads': pa.io_thread_count(),
                  'memory_policy': 'One fixed allocation for the complete sweep, not 1 GiB at every active worker count.',
                  'affinity_policy': 'Each pool worker has one distinct physical-core CPU; coordinator shares the worker core set.',
                  'startup_policy': 'Timer includes spawn/imports/init/affinity and waits for every worker to report ready.',
                  'timing_policy': 'Read/compute are worker sums; total includes startup, work, shutdown and combine; result writes separate.',
                  'memory_peak_policy': 'Main RSS is a process-lifetime high-water mark; worker peaks are per fresh pool; use sacct for whole-job memory.',
                  'cache_policy': 'Untimed pre-read, with no verified cold or permanently resident cache.',
                  'comparison_policy': 'New fixed-allocation sweep; do not merge older per-worker-resource chains.',
                  'versions': {'python': sys.version.split()[0], 'numpy': np.__version__,
                               'pandas': pd.__version__, 'pyarrow': pa.__version__}}
    args.results_dir.mkdir(parents=True)
    (args.results_dir / 'conditions.json').write_text(json.dumps(conditions, indent=2))
    rows, expected = [], {}

    def execute(kind, workers, months, repetition):
        if not args.allow_local:
            # Widen after a one-core baseline BEFORE spawning workers, then
            # each worker initializer restricts itself to its own unique CPU.
            os.sched_setaffinity(0, set(cores[:workers]))
        before = os.getloadavg()[0]
        evidence = None
        if kind == 'baseline':
            results, corr, timings = base.run_baseline(sources[months])
        else:
            pins = cores[:workers] if not args.allow_local else None
            results, corr, timings, evidence = run_pinned_pool(sources[months], workers, pins)
        if months in expected:
            parquet.assert_equivalent(expected[months][0], results, expected[months][1], corr)
        else:
            expected[months] = results, corr
        write_start = time.perf_counter()
        base.save_tables(args.results_dir / f'{kind}_w{workers}_n{months}_r{repetition}',
                         months, results, corr, prefix=kind)
        if evidence is not None:
            with (args.results_dir / 'worker_placements.jsonl').open('a') as output:
                output.write(json.dumps({'workers': workers, 'months': months, 'repetition': repetition,
                                         **evidence}) + '\n')
        row = {'version': kind, 'workers': workers, 'months': months, 'repetition': repetition,
               'input_format': 'csv', **timings, 'write_s': time.perf_counter() - write_start,
               'csv_gb': base.csv_size_gb(sources[months]),
               'allocated_slurm_cpus': cpus, 'allocated_memory_mib': memory_mib,
               'active_physical_cores': workers if not args.allow_local else '',
               'worker_processes': workers if kind != 'baseline' else 0,
               'native_threads_per_process': 1,
               'workers_started': evidence['workers_started'] if evidence else 0,
               'peak_main_process_lifetime_mib': base.peak_memory_mib(),
               'peak_worker_process_mib': evidence['peak_worker_process_mib'] if evidence else '',
               'node': conditions['node'], 'job_id': conditions['job_id'], 'git_commit': commit,
               'load_1min_before': before, 'load_1min_after': os.getloadavg()[0],
               'date': datetime.datetime.now().isoformat(timespec='seconds'),
               'scope': conditions['scope'], 'correctness': 'PASS'}
        for field in ['pool_start_s', 'work_s', 'shutdown_s']:
            row.setdefault(field, '')
        if rows:
            row = {field: row[field] for field in rows[0]}
        base.save_timing(args.results_dir / 'timings.csv', row)
        rows.append(row)
        print(f'{kind} W={workers} months={months} rep={repetition} time={timings["total_s"]:.3f}s PASS', flush=True)

    try:
        # Same reference/pre-read and alternating sweep order as the Dask
        # course driver, keeping this series separate from the older chains.
        for months in sorted(sources):
            parquet.pre_read(sources[months])
            for repetition in range(1, args.repetitions + 1):
                execute('baseline', 1, months, repetition)
        for repetition in range(1, args.repetitions + 1):
            order = configurations if repetition % 2 else configurations[::-1]
            for workers, months in order:
                execute('pool_processes', workers, months, repetition)
    finally:
        if allowed is not None:
            os.sched_setaffinity(0, allowed)
    summary = course.summarise(rows, weak=True)
    (args.results_dir / 'summary.json').write_text(json.dumps(summary, indent=2))
    pd.DataFrame(summary).to_csv(args.results_dir / 'summary.csv', index=False)
    plot_weak(summary, args.results_dir, args.allow_local)
    print('Completed process-pool weak sweep:', args.results_dir, flush=True)


if __name__ == '__main__':
    main()

"""Lecture 16/18 benchmark: threaded Dask, all counts in ONE batch allocation.

This is a new measurement series. The allocation (CPU and RAM) stays fixed
at the largest configuration; do not merge it with the older per-worker-RAM
job chains or reuse their sequential timing. CSV and prepared Parquet are
supported. A fresh CSV baseline is measured in this same job for every size.
"""
import argparse
from concurrent.futures import ThreadPoolExecutor
import csv
import datetime
import hashlib
import json
import math
import os
from pathlib import Path
import socket
import subprocess
import sys
import time

import dask
import dask.dataframe as dd
import numpy as np
import pandas as pd
import pyarrow as pa

sys.path.insert(0, str(Path(__file__).resolve().parent))
import baseline_congestion2 as base
import dask_congestion as original_dask
import parquet_benchmark as parquet


def read_partition(item):
    index, path = item
    path = Path(path)
    start = time.perf_counter()
    frame = (parquet.read_parquet(path) if path.suffix == '.parquet' else base.read_month(path))[base.COLUMNS]
    frame.attrs.update(month_index=index, read_s=time.perf_counter() - start)
    return frame


def run_threads(files, workers):
    if workers < 1 or not files:
        raise ValueError('Positive worker count and nonempty input required')
    # Arrow has a separate global pool; BLAS/OpenMP environment settings do
    # not cap it. Dask is the sole parallel level, including for Parquet reads.
    pa.set_cpu_count(1)
    pa.set_io_thread_count(1)
    start = time.perf_counter()
    phase = time.perf_counter()
    with dask.config.set({'dataframe.convert-string': False}):
        frame = dd.from_map(read_partition, list(enumerate(map(str, files))),
                            meta=original_dask._source_meta(), enforce_metadata=True)
        metadata = pd.DataFrame({'month_index': pd.Series(dtype='int64'),
                                 'partial': pd.Series(dtype='object'),
                                 'read_s': pd.Series(dtype='float64'),
                                 'compute_s': pd.Series(dtype='float64'),
                                 'peak_worker_mib': pd.Series(dtype='float64')})
        graph = frame.map_partitions(original_dask._reduce_partition, meta=metadata,
                                     clear_divisions=True).to_delayed()
    graph_s = time.perf_counter() - phase
    phase = time.perf_counter()
    # A fresh explicit pool prevents a prior worker count's cached pool from
    # changing this configuration. Its lazy startup is included in work_s.
    with ThreadPoolExecutor(max_workers=workers) as pool:
        with dask.config.set(pool=pool, num_workers=workers):
            parts = dask.compute(*graph, scheduler='threads')
    work_s = time.perf_counter() - phase
    records = sorted((part.iloc[0].to_dict() for part in parts), key=lambda x: x['month_index'])
    assert [r['month_index'] for r in records] == list(range(len(files)))
    phase = time.perf_counter()
    results, corr = base.finalize(base.combine([r['partial'] for r in records]))
    return results, corr, {'read_s': sum(r['read_s'] for r in records),
                           'compute_s': sum(r['compute_s'] for r in records),
                           'graph_build_s': graph_s, 'work_s': work_s,
                           'combine_s': time.perf_counter() - phase,
                           'total_s': time.perf_counter() - start}


def grid(workers, months, months_per_worker):
    if not workers or workers[0] != 1 or workers != sorted(set(workers)):
        raise ValueError('Use unique increasing worker counts starting at 1')
    if any(w < 1 or w > 32 for w in workers):
        raise ValueError('This physical-core series supports 1 to 32 workers')
    pairs = [(w, months if months_per_worker is None else w * months_per_worker) for w in workers]
    if any(n < 1 or n > 132 for _, n in pairs):
        raise ValueError('Every workload must contain 1 to 132 months')
    return pairs


def physical_cpu_representatives(allowed):
    representatives = {}
    for cpu in sorted(allowed):
        topology = Path(f'/sys/devices/system/cpu/cpu{cpu}/topology')
        key = ((topology / 'physical_package_id').read_text().strip(),
               (topology / 'core_id').read_text().strip())
        representatives.setdefault(key, cpu)
    return list(representatives.values())


def summarise(rows, weak):
    records = []
    groups = {}
    for r in rows:
        groups.setdefault((r['version'], r['workers'], r['months']), []).append(r)
    for (version, workers, months), part in sorted(groups.items()):
        if weak and version == 'baseline':
            # Sequential references at different input sizes are correctness
            # evidence, not a weak-scaling series with proportional workers.
            continue
        values = [r['total_s'] for r in part]
        median = float(np.median(values))
        if weak:
            refs = [r['total_s'] for r in rows if r['version'] == version and r['workers'] == 1]
        else:
            refs = [r['total_s'] for r in rows if r['version'] == 'baseline' and r['months'] == months]
        if not refs:
            raise ValueError('Missing reference measurements')
        reference = float(np.median(refs))
        record = {'version': version, 'workers': workers, 'months': months, 'runs': len(part),
                  'median_s': median, 'min_s': min(values), 'max_s': max(values),
                  'q25_s': float(np.quantile(values, .25)), 'q75_s': float(np.quantile(values, .75)),
                  'csv_gb': part[0]['csv_gb'], 'csv_gb_per_unit': part[0]['csv_gb'] / workers,
                  'throughput_source_gb_s': part[0]['csv_gb'] / median,
                  'allocated_cpu_hours': part[0]['allocated_slurm_cpus'] * median / 3600,
                  'reference_s': reference,
                  'weak_efficiency' if weak else 'speedup_vs_sequential': reference / median}
        if not weak:
            record['strong_efficiency'] = reference / median / workers
            own_reference = [r['total_s'] for r in rows if r['version'] == version and r['workers'] == 1 and r['months'] == months]
            if not own_reference:
                raise ValueError('Missing same-method one-thread reference')
            record['speedup_vs_own_one_thread'] = float(np.median(own_reference)) / median
            record['efficiency_vs_own_one_thread'] = record['speedup_vs_own_one_thread'] / workers
        records.append(record)
    return records


def plot_summary(summary, out, weak, title=None):
    import matplotlib
    matplotlib.use('Agg')
    import matplotlib.pyplot as plt
    data = [r for r in summary if r['version'] != 'baseline']
    fig, axes = plt.subplots(1, 2, figsize=(10, 4), constrained_layout=True)
    if title:
        fig.suptitle(title)
    x = [r['workers'] for r in data]
    y = [r['median_s'] for r in data]
    axes[0].errorbar(x, y, yerr=[[v - r['min_s'] for v, r in zip(y, data)],
                               [r['max_s'] - v for v, r in zip(y, data)]], marker='o', capsize=3)
    axes[0].set_ylabel('Analysis runtime (seconds), median and min/max')
    metric = 'weak_efficiency' if weak else 'speedup_vs_sequential'
    axes[1].plot(x, [r[metric] for r in data], marker='o', label='Measured weak efficiency' if weak else 'Sequential reference')
    if not weak:
        axes[1].plot(x, [r['speedup_vs_own_one_thread'] for r in data], marker='s', label='Dask one-thread reference')
    axes[1].plot(x, [1] * len(x) if weak else x, '--', color='gray', label='Ideal')
    axes[1].set_ylabel('Weak efficiency T(1)/T(W)' if weak else 'Speedup (both references measured in this job)')
    axes[1].legend(frameon=False)
    for ax in axes:
        ax.set_xscale('log', base=2)
        ax.set_xticks(x, [str(w) for w in x])
        ax.set_xlabel('Dask task threads (one process)')
        ax.grid(alpha=.2)
    fig.savefig(out / 'scaling.png', dpi=180)
    plt.close(fig)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--workers', type=int, nargs='+', default=[1, 2, 4, 8, 16, 32])
    parser.add_argument('--months', type=int, default=132)
    parser.add_argument('--months-per-worker', type=int)
    parser.add_argument('--repetitions', type=int, default=5)
    parser.add_argument('--data-dir', type=Path, default=base.DEFAULT_DATA_DIR)
    parser.add_argument('--input-format', choices=['csv', 'parquet'], default='csv')
    parser.add_argument('--parquet-dir', type=Path)
    parser.add_argument('--results-dir', type=Path, required=True)
    parser.add_argument('--allow-local', action='store_true', help='Small correctness tests only; outputs are labelled local')
    args = parser.parse_args()
    try:
        configurations = grid(args.workers, args.months, args.months_per_worker)
    except ValueError as error:
        parser.error(str(error))
    if args.repetitions < 1 or (not args.allow_local and args.repetitions < 5):
        parser.error('Final batch measurements require at least five repetitions')
    if args.input_format == 'parquet' and args.parquet_dir is None:
        parser.error('--parquet-dir is required for prepared Parquet input')
    cpus = int(os.getenv('SLURM_CPUS_PER_TASK', '0'))
    mem = int(os.getenv('SLURM_MEM_PER_NODE', '0'))
    if not args.allow_local:
        if os.getenv('SLURM_JOB_PARTITION') != 'cpu' or not os.getenv('SLURM_JOB_ID'):
            parser.error('Run with sbatch -p cpu; the Jupyter allocation is for small tests')
        if cpus < 2 * max(args.workers) or mem < 1024 * max(args.workers):
            parser.error('Request at least 2 Slurm CPUs and 1 GiB per maximum configured worker count')
        for name in ['OMP_NUM_THREADS', 'OPENBLAS_NUM_THREADS', 'MKL_NUM_THREADS', 'NUMEXPR_NUM_THREADS']:
            if os.getenv(name) != '1':
                parser.error(f'Set {name}=1 before starting Python')
    if args.results_dir.exists():
        parser.error('Use a new results directory so separate sweeps cannot be mixed')
    args.results_dir.mkdir(parents=True)
    allowed = set(os.sched_getaffinity(0)) if hasattr(os, 'sched_getaffinity') else None
    cores = physical_cpu_representatives(allowed) if allowed is not None and sys.platform == 'linux' else None
    if not args.allow_local and (cores is None or len(cores) < max(args.workers)):
        parser.error('The allocation does not expose enough distinct physical cores')
    sources = {n: base.list_month_files(args.data_dir, n, base.FIRST_YEAR, base.LAST_YEAR) for n in {n for _, n in configurations}}
    inputs = {n: sources[n] if args.input_format == 'csv' else [args.parquet_dir / p.parent.name / (p.stem + '.parquet') for p in sources[n]] for n in sources}
    for files in inputs.values():
        for path in files:
            if not path.is_file():
                parser.error(f'Missing prepared input: {path}')
    try:
        commit = subprocess.check_output(['git', 'rev-parse', 'HEAD'], text=True, stderr=subprocess.DEVNULL).strip()
    except (OSError, subprocess.CalledProcessError):
        commit = 'archive-snapshot'
    hashes = {str(Path(p).name): hashlib.sha256(Path(p).read_bytes()).hexdigest()
              for p in [__file__, base.__file__, original_dask.__file__, parquet.__file__]}
    meta = {'scope': 'local_test' if args.allow_local else 'batch', 'node': socket.gethostname(),
            'job_id': os.getenv('SLURM_JOB_ID', 'local'), 'git_commit': commit, 'source_sha256': hashes,
            'input_format': args.input_format, 'experiment': 'weak' if args.months_per_worker else 'strong',
            'configurations': configurations, 'repetitions': args.repetitions,
            'allocated_slurm_cpus': cpus, 'allocated_memory_mib': mem,
            'memory_policy': 'One fixed allocation for the complete sweep, not 1 GiB at every active worker count.',
            'comparison_policy': 'Fresh sequential medians measured in this allocation; do not reuse older chain baselines.',
            'timing_policy': 'Parallel read/compute are worker sums; total includes planning/pool/work/combine; writes separate.',
            'memory_peak_policy': 'Process-lifetime RSS high-water mark; use sacct for complete batch-job peak.',
            'cache_policy': 'Untimed pre-read, no claim of cold or permanently resident cache.',
            'versions': {'python': sys.version.split()[0], 'pandas': pd.__version__, 'dask': dask.__version__}}
    try:
        from threadpoolctl import threadpool_info
        meta['native_threadpools'] = threadpool_info()
    except ImportError:
        meta['native_threadpools'] = 'threadpoolctl unavailable; environment settings recorded'
    meta['native_thread_env'] = {name: os.getenv(name) for name in ['OMP_NUM_THREADS', 'OPENBLAS_NUM_THREADS', 'MKL_NUM_THREADS', 'NUMEXPR_NUM_THREADS']}
    if not args.allow_local:
        if not isinstance(meta['native_threadpools'], list):
            parser.error('Install threadpoolctl in your own environment to verify native thread limits')
        if any(pool.get('num_threads', 1) != 1 for pool in meta['native_threadpools']):
            parser.error('A native thread pool is not limited to one thread; check settings before Python starts')
    pa.set_cpu_count(1)
    pa.set_io_thread_count(1)
    meta['arrow_cpu_threads'] = pa.cpu_count()
    meta['arrow_io_threads'] = pa.io_thread_count()
    (args.results_dir / 'conditions.json').write_text(json.dumps(meta, indent=2))
    rows, expected = [], {}

    def execute(kind, workers, n, repetition):
        if not args.allow_local:
            os.sched_setaffinity(0, set(cores[:workers]))
        before = os.getloadavg()[0]
        results, corr, times = base.run_baseline(sources[n]) if kind == 'baseline' else run_threads(inputs[n], workers)
        if n in expected:
            parquet.assert_equivalent(expected[n][0], results, expected[n][1], corr)
        else:
            expected[n] = results, corr
        write_start = time.perf_counter()
        base.save_tables(args.results_dir / f'{kind}_w{workers}_n{n}_r{repetition}', n, results, corr, prefix=kind)
        write_s = time.perf_counter() - write_start
        row = {'version': kind, 'workers': workers, 'months': n, 'repetition': repetition,
               'input_format': 'csv' if kind == 'baseline' else args.input_format,
               **times, 'write_s': write_s, 'csv_gb': base.csv_size_gb(sources[n]),
               'allocated_slurm_cpus': cpus, 'allocated_memory_mib': mem,
               'active_physical_cores': workers if not args.allow_local else '',
               'processes': 1, 'task_threads': workers, 'native_threads': 1,
               'peak_process_lifetime_mib': base.peak_memory_mib(),
               'node': meta['node'], 'job_id': meta['job_id'], 'git_commit': commit,
               'load_1min_before': before, 'load_1min_after': os.getloadavg()[0],
               'date': datetime.datetime.now().isoformat(timespec='seconds'), 'correctness': 'PASS'}
        # Use a fixed header even though baseline and Dask expose different stages.
        for name in ['graph_build_s', 'work_s']:
            row.setdefault(name, '')
        if rows:
            row = {name: row[name] for name in rows[0]}
        base.save_timing(args.results_dir / 'timings.csv', row)
        rows.append(row)
        print(f'{kind} W={workers} months={n} rep={repetition} time={times["total_s"]:.3f}s PASS', flush=True)

    try:
        for n in sorted(sources):
            parquet.pre_read(list(dict.fromkeys([*sources[n], *inputs[n]])))
            for repetition in range(1, args.repetitions + 1):
                execute('baseline', 1, n, repetition)
        for repetition in range(1, args.repetitions + 1):
            # Alternate increasing/decreasing counts to reduce ordering bias.
            order = configurations if repetition % 2 else configurations[::-1]
            for workers, n in order:
                execute('dask_threads', workers, n, repetition)
    finally:
        if allowed is not None:
            os.sched_setaffinity(0, allowed)
    summary = summarise(rows, bool(args.months_per_worker))
    (args.results_dir / 'summary.json').write_text(json.dumps(summary, indent=2))
    pd.DataFrame(summary).to_csv(args.results_dir / 'summary.csv', index=False)
    plot_summary(summary, args.results_dir, bool(args.months_per_worker),
                 f'{"Local validation" if args.allow_local else "Batch benchmark"}: threaded Dask on {args.input_format.upper()}, '
                 f'{"weak scaling" if args.months_per_worker else str(args.months) + " months, strong scaling"}')
    print('Completed sweep:', args.results_dir, flush=True)


if __name__ == '__main__':
    main()

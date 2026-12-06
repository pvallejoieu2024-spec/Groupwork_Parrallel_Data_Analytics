"""Paired CSV/Parquet experiment using the unchanged sequential analysis.

Converts the same 14 analysis columns once, records the complete conversion
cost, then alternates CSV-first and Parquet-first runs. Official timings must
be collected in a Slurm batch job, not inferred from a local correctness test.
"""

import argparse
import datetime
import hashlib
import json
import math
import os
from pathlib import Path
import socket
import statistics
import subprocess
import sys
import time

import numpy as np
import pandas as pd
import pyarrow as pa

sys.path.insert(0, str(Path(__file__).resolve().parent))
import baseline_congestion2 as base


def assert_equivalent(expected, actual, expected_corr, actual_corr):
    """Keep exact counts, matching missing values and the baseline tolerance."""
    for name in base.TABLES:
        left, right = expected[name].sort_index(), actual[name].sort_index()
        assert list(left.columns) == list(right.columns), f'{name}: columns differ'
        assert list(map(str, left.index.to_flat_index())) == list(map(str, right.index.to_flat_index())), f'{name}: groups differ'
        for column in left:
            a, b = left[column].to_numpy(), right[column].to_numpy()
            if np.issubdtype(a.dtype, np.integer):
                assert np.array_equal(a, b), f'{name}.{column}: integer totals differ'
            else:
                assert np.allclose(a, b, rtol=1e-9, atol=0, equal_nan=True), f'{name}.{column}: rates differ'
    assert (math.isnan(expected_corr) and math.isnan(actual_corr)) or math.isclose(expected_corr, actual_corr, rel_tol=1e-9, abs_tol=0), 'correlation differs'


def convert_files(files, output_dir, overwrite=False):
    """Retain source files; store one projected Parquet file per source month."""
    output_dir = Path(output_dir)
    targets = [output_dir / path.parent.name / (path.stem + '.parquet') for path in files]
    existing = [str(p) for p in targets if p.exists()]
    if existing and not overwrite:
        raise FileExistsError('Parquet outputs already exist. Choose a new --parquet-dir or use --overwrite-parquet: ' + existing[0])
    entries = []
    begin = time.perf_counter()
    for source, target in zip(files, targets):
        target.parent.mkdir(parents=True, exist_ok=True)
        started = time.perf_counter()
        frame = base.read_month(source)
        read_s = time.perf_counter() - started
        started = time.perf_counter()
        temporary = target.with_suffix('.parquet.tmp')
        frame.to_parquet(temporary, engine='pyarrow', compression='zstd', index=False)
        temporary.replace(target)
        write_s = time.perf_counter() - started
        entries.append({'source': str(source), 'output': str(target), 'rows': len(frame),
                        'csv_bytes': source.stat().st_size, 'parquet_bytes': target.stat().st_size,
                        'source_mtime_ns': source.stat().st_mtime_ns,
                        'read_s': read_s, 'write_s': write_s})
        del frame
    return targets, {'conversion_s': time.perf_counter() - begin, 'columns': list(base.COLUMNS),
                     'compression': 'zstd', 'projection': '14 analysis columns; source CSVs have 36 columns',
                     'files': entries}


def read_parquet(path):
    # A single Arrow thread and the same compact pandas types as CSV.
    return pd.read_parquet(path, columns=base.COLUMNS, engine='pyarrow').astype(base.DTYPES)


def run_format(files, reader):
    start = time.perf_counter()
    read_s = compute_s = 0.0
    partials = []
    for path in files:
        phase = time.perf_counter()
        frame = reader(path)
        read_s += time.perf_counter() - phase
        phase = time.perf_counter()
        partials.append(base.process_month(frame))
        compute_s += time.perf_counter() - phase
        del frame
    phase = time.perf_counter()
    result, corr = base.finalize(base.combine(partials))
    combine_s = time.perf_counter() - phase
    return result, corr, {'read_s': read_s, 'compute_s': compute_s, 'combine_s': combine_s,
                          'total_s': time.perf_counter() - start}


def pre_read(files):
    for path in files:
        with path.open('rb') as stream:
            while stream.read(8 * 1024 * 1024):
                pass


def break_even(conversion_s, csv_s, parquet_s):
    saving = csv_s - parquet_s
    return math.ceil(conversion_s / saving) if saving > 0 else None


def version_info():
    try:
        commit = subprocess.check_output(['git', 'rev-parse', 'HEAD'], cwd=base.PROJECT_ROOT,
                                         stderr=subprocess.DEVNULL, text=True).strip()
    except (OSError, subprocess.CalledProcessError):
        commit = 'archive_snapshot_no_git'
    return {'python': sys.version.split()[0], 'pandas': pd.__version__, 'pyarrow': pa.__version__,
            'git_commit': commit,
            'baseline_sha256': hashlib.sha256(Path(base.__file__).read_bytes()).hexdigest(),
            'benchmark_sha256': hashlib.sha256(Path(__file__).read_bytes()).hexdigest()}


def benchmark(files, parquet_dir, results_dir, repetitions=5, overwrite=False):
    if repetitions < 1:
        raise ValueError('repetitions must be positive')
    results_dir = Path(results_dir)
    results_dir.mkdir(parents=True, exist_ok=True)
    if (results_dir / 'timings_formats.csv').exists():
        raise FileExistsError('Choose a new results directory; paired timing runs must not be mixed.')
    pa.set_cpu_count(1)
    pa.set_io_thread_count(1)
    parquet_files, conversion = convert_files(files, parquet_dir, overwrite)
    provenance = version_info()
    conversion.update(provenance)
    (results_dir / 'conversion_manifest.json').write_text(json.dumps(conversion, indent=2))
    rows = []
    csv_gb = sum(p.stat().st_size for p in files) / 1e9
    parquet_gb = sum(p.stat().st_size for p in parquet_files) / 1e9
    sources = {'csv': (files, base.read_month), 'parquet': (parquet_files, read_parquet)}
    for repetition in range(1, repetitions + 1):
        # A controlled pre-read, not a claim that caches were cold or remain resident.
        pre_read(files)
        pre_read(parquet_files)
        order = ['csv', 'parquet'] if repetition % 2 else ['parquet', 'csv']
        outputs = {}
        pending = []
        for position, kind in enumerate(order, 1):
            paths, reader = sources[kind]
            before = os.getloadavg()[0]
            result, corr, times = run_format(paths, reader)
            after = os.getloadavg()[0]
            write_start = time.perf_counter()
            base.save_tables(results_dir, len(files), result, corr, prefix=kind)
            write_s = time.perf_counter() - write_start
            outputs[kind] = result, corr
            row = {'version': kind, 'months': len(files), 'workers': 1, 'repetition': repetition,
                   'order_in_pair': position, 'csv_gb': csv_gb, 'format_gb': csv_gb if kind == 'csv' else parquet_gb,
                   **times, 'write_s': write_s, 'analysis_plus_write_s': times['total_s'] + write_s,
                   'throughput_source_gb_s': csv_gb / times['total_s'],
                   'peak_process_lifetime_mib': base.peak_memory_mib(),
                   'cpus_available': base.cpus_available(), 'node': socket.gethostname(),
                   'job_id': os.environ.get('SLURM_JOB_ID', 'local'),
                   'allocated_slurm_cpus': os.environ.get('SLURM_CPUS_PER_TASK', ''),
                   'allocated_memory_mib': os.environ.get('SLURM_MEM_PER_NODE', ''),
                   'load_1min_before': before, 'load_1min_after': after,
                   'date': datetime.datetime.now().isoformat(timespec='seconds'),
                   'pre_read': 'both_formats_before_each_pair', **provenance}
            pending.append(row)
        assert_equivalent(*[outputs['csv'][0], outputs['parquet'][0], outputs['csv'][1], outputs['parquet'][1]])
        for row in pending:
            row['correctness'] = 'PASS'
            base.save_timing(results_dir / 'timings_formats.csv', row)
            rows.append(row)
        print(f'Pair {repetition}/{repetitions}: CSV/Parquet results match', flush=True)
    csv_median = statistics.median(r['total_s'] for r in rows if r['version'] == 'csv')
    parquet_median = statistics.median(r['total_s'] for r in rows if r['version'] == 'parquet')
    summary = {'months': len(files), 'repetitions_per_format': repetitions, 'csv_gb': csv_gb,
               'parquet_gb': parquet_gb, 'parquet_columns': list(base.COLUMNS),
               'conversion_s': conversion['conversion_s'], 'csv_median_s': csv_median,
               'parquet_median_s': parquet_median, 'median_saving_s': csv_median - parquet_median,
               'parquet_speedup': csv_median / parquet_median,
               'break_even_runs': break_even(conversion['conversion_s'], csv_median, parquet_median),
               'break_even_definition': 'ceil(conversion_s / (CSV median analysis_s - Parquet median analysis_s)); null if no saving',
               'runtime_definition': 'load + compute + combine; output writing recorded separately',
               'scope': 'local correctness/pilot' if os.getenv('SLURM_JOB_ID') is None else 'Slurm paired benchmark',
               'cache_note': 'Untimed pre-read only; cold/resident cache state is not guaranteed.',
               'peak_memory_note': 'RSS is lifetime high-water mark, not reset between runs; use sacct for batch-job accounting.',
               'correctness': 'PASS', **provenance}
    for kind in ['csv', 'parquet']:
        elapsed = [r['total_s'] for r in rows if r['version'] == kind]
        summary[f'{kind}_min_s'] = min(elapsed)
        summary[f'{kind}_max_s'] = max(elapsed)
    (results_dir / 'parquet_summary.json').write_text(json.dumps(summary, indent=2))
    print(json.dumps(summary, indent=2), flush=True)
    return summary


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--data-dir', type=Path, default=base.DEFAULT_DATA_DIR)
    parser.add_argument('--months', type=int, default=132)
    parser.add_argument('--repetitions', type=int, default=5)
    parser.add_argument('--parquet-dir', type=Path, default=base.PROJECT_ROOT / 'data/OSPC_Flight_Data/parquet')
    parser.add_argument('--results-dir', type=Path, default=base.PROJECT_ROOT / 'results/parquet/local')
    parser.add_argument('--overwrite-parquet', action='store_true')
    args = parser.parse_args()
    files = base.list_month_files(args.data_dir.expanduser(), args.months, base.FIRST_YEAR, base.LAST_YEAR)
    benchmark(files, args.parquet_dir, args.results_dir, args.repetitions, args.overwrite_parquet)


if __name__ == '__main__':
    main()

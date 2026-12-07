"""
Additional Strong Scaling Experiment: Hyperthreading (SMT)

This experiment investigates whether using both hardware threads of a physical CPU core 
improves the performance of the process-pool implementation.

Two CPU allocation strategies are compared:

- Main experiment: 2 Slurm CPUs per worker, scaling up to 32 workers.
- Additional experiment: 1 Slurm CPU per worker, scaling up to 64 workers.

The key comparison is between 32 workers with 2 CPUs each and 64 workers
with 1 CPU each, maintaining the same budget of 64 requested Slurm CPUs.

Both experiments use the complete 132-month dataset, the same cluster node,
the same code version and five repetitions per configuration.

The objective is to determine whether increasing the number of workers
through simultaneous multithreading provides a meaningful performance
improvement or introduces additional resource contention and overhead.

"""

# Import argparse to accept experiment paths from the command line
import argparse

# Import Path to handle file and directory paths across operating systems
from pathlib import Path

# Import pandas to read, validate and aggregate experimental results
import pandas as pd

# Use a non-interactive matplotlib backend to generate plots on the cluster
# without requiring a graphical interface
import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt

# Identify the root directory of the repository
ROOT = Path(__file__).resolve().parents[1]


def load_series(path, cpw, results):
    """Load and validate one strong scaling experiment series."""

    # Read the submission manifest containing the experimental configuration
    # and the Slurm job IDs associated with each run
    jobs = pd.read_csv(path, dtype={'job_id': str, 'commit': str})

    # Ensure that the submission contains both a sequential baseline
    # comparison and dedicated process-pool experiments
    if set(jobs.kind) != {'single_worker', 'pool'}:
        raise ValueError(f'{path}: expected strong scaling with baseline')

    # Check that job IDs are unique and that the requested number of CPUs
    # matches the number of workers multiplied by CPUs per worker
    if jobs.job_id.duplicated().any() or not (jobs.cpus == jobs.workers * cpw).all():
        raise ValueError(f'{path}: duplicate jobs or incorrect CPU allocation')

    # Strong scaling requires a fixed workload.
    # All experiments must process the complete 132-month dataset
    # on the same cluster node and using the same Git commit
    if set(jobs.months) != {132} or jobs.node.nunique() != 1 or jobs.commit.nunique() != 1:
        raise ValueError(f'{path}: inconsistent workload, node or commit')

    # Require a consistent number of repetitions across configurations,
    # with at least five repetitions to reduce measurement noise
    if jobs.repetitions.nunique() != 1 or jobs.repetitions.iloc[0] < 5:
        raise ValueError(f'{path}: need at least five repetitions per configuration')

    # Ensure that memory allocation per worker remains constant
    # throughout the experiment
    if (jobs.mem_gb / jobs.workers).nunique() != 1:
        raise ValueError(f'{path}: inconsistent memory per worker')

    # Separate the controlled baseline comparison from the pool jobs
    single = jobs[jobs.kind == 'single_worker']
    pool = jobs[jobs.kind == 'pool']

    # Define the expected worker configurations for each experiment.
    # The main experiment requests two Slurm CPUs per worker,
    # while the additional experiment requests one CPU per worker
    # and extends the comparison to 64 workers
    expected = {1, 2, 4, 8, 16, 32} if cpw == 2 else {2, 4, 8, 16, 32, 64}

    # Check that all required configurations are present
    # and that no worker configuration appears more than once
    if len(single) != 1 or pool.workers.duplicated().any() or not expected.issubset(set(pool.workers)):
        raise ValueError(f'{path}: missing or duplicate configurations')

    def read(job, filename, is_pool):
        """Read and validate the timing results of an individual Slurm job."""

        # Locate the timing CSV using the job type and Slurm job ID
        frame = pd.read_csv(
            results / job.kind / job.job_id / filename,
            dtype={'job_id': str}
        )

        # Ensure that all expected repetitions were completed
        # and that no repetition was recorded twice
        if len(frame) != job.repetitions or frame.repetition.nunique() != job.repetitions:
            raise ValueError(f'Job {job.job_id}: incomplete or duplicate repetitions')

        # Verify that the recorded node, workload and job ID
        # match the information in the submission manifest
        if set(frame.node) != {job.node} or set(frame.months) != {job.months} or set(frame.job_id) != {job.job_id}:
            raise ValueError(f'Job {job.job_id}: timing metadata mismatch')

        # For process-pool experiments, verify that the recorded
        # number of workers matches the requested configuration
        if is_pool and set(frame.workers) != {job.workers}:
            raise ValueError(f'Job {job.job_id}: worker mismatch')

        # Reject zero, negative, missing or infinite execution times
        if not (frame.total_s.gt(0) & frame.total_s.lt(float('inf'))).all():
            raise ValueError(f'Job {job.job_id}: invalid runtime')

        return frame

    # Load the sequential baseline measurements
    base = read(single.iloc[0], 'timings.csv', False)

    # Initialise containers for aggregated results and dataset sizes
    rows = []
    sizes = list(base.csv_gb)

    # Prefer dedicated pool jobs when available.
    # Otherwise, use the one-worker pool measurements from the
    # controlled sequential-versus-pool comparison
    selected = pool if 1 in set(pool.workers) else pd.concat([single, pool])

    # Process each worker configuration independently
    for job in selected.itertuples(index=False):

        # Load the raw process-pool timing measurements
        runs = read(job, 'timings_pool.csv', True)

        # Record the processed data volume for consistency checks
        sizes.extend(runs.csv_gb)

        # Aggregate the repetitions into one summary row.
        # Use the median as the main runtime metric because it is
        # less sensitive to unusually slow or fast repetitions.
        # Retain minimum and maximum values to show variability.
        rows.append(dict(
            cpus_per_worker=cpw,
            workers=job.workers,
            cpus=job.cpus,
            runs=len(runs),
            job_id=job.job_id,
            source=job.kind,
            median_s=runs.total_s.median(),
            min_s=runs.total_s.min(),
            max_s=runs.total_s.max(),
            throughput_gb_s=runs.throughput_gb_s.median(),
            cpus_available_min=runs.cpus_available.min(),
            cpus_available_max=runs.cpus_available.max(),
            load_before_median=runs.load_1min_before.median(),
            load_after_median=runs.load_1min_after.median()
        ))

    # Verify that every configuration processed the same data volume.
    # A small tolerance accounts for floating-point rounding
    if max(sizes) - min(sizes) > 1e-6:
        raise ValueError(f'{path}: inconsistent CSV volume')

    # Return the original manifest, baseline measurements
    # and aggregated process-pool results
    return jobs, base, pd.DataFrame(rows)


def main():
    """Compare both CPU allocation strategies and generate output files."""

    # Define command-line arguments for the two submission manifests
    parser = argparse.ArgumentParser(description=__doc__)

    # Main strong scaling experiment: two Slurm CPUs per worker
    parser.add_argument(
        '--main',
        required=True,
        type=Path,
        help='2 CPUs/worker submission CSV'
    )

    # Additional strong scaling experiment: one Slurm CPU per worker
    parser.add_argument(
        '--extra',
        required=True,
        type=Path,
        help='1 CPU/worker submission CSV'
    )

    # Allow the results directory to be overridden if necessary
    parser.add_argument(
        '--results-dir',
        type=Path,
        default=ROOT / 'results'
    )

    args = parser.parse_args()

    # Load and independently validate both experimental series
    j2, b2, t2 = load_series(args.main, 2, args.results_dir)
    j1, b1, t1 = load_series(args.extra, 1, args.results_dir)

    # Require the same node and repetition count across submissions.
    # Each series keeps its own recorded commit below.
    for col in ['node', 'repetitions']:
        if set(j2[col]) != set(j1[col]):
            raise ValueError(f'Submissions differ in {col}')

    # Ensure that both experiments use the same memory per worker
    if j2.mem_gb.iloc[0] / j2.workers.iloc[0] != j1.mem_gb.iloc[0] / j1.workers.iloc[0]:
        raise ValueError('Different memory per worker')

    # Ensure that both experiments process the same CSV data volume
    if abs(b2.csv_gb.iloc[0] - b1.csv_gb.iloc[0]) > 1e-6:
        raise ValueError('Different CSV volumes')

    # Combine both experimental series into a single summary table
    table = pd.concat(
        [t2, t1],
        ignore_index=True
    ).sort_values(['cpus_per_worker', 'workers'])

    # Calculate speedup using the sequential baseline from the main
    # experiment as a common reference for both CPU allocation strategies.
    # Speedup = Sequential runtime / Parallel runtime
    table['speedup'] = b2.total_s.median() / table.median_s

    # Calculate parallel efficiency relative to the number of workers.
    # Efficiency = Speedup / Number of workers
    # This measures worker efficiency, not physical-core efficiency
    table['efficiency'] = table.speedup / table.workers

    # Calculate the requested CPU-hours for one representative run.
    # CPU-hours = Requested CPUs * Median runtime in hours
    # This measures allocated computational resources,
    # rather than actual CPU utilisation
    table['cpu_hours_per_run'] = table.cpus * table.median_s / 3600

    # Include experimental metadata to support reproducibility
    table['node'] = j2.node.iloc[0]
    table['commit'] = table['cpus_per_worker'].map({
        2: j2.commit.iloc[0],
        1: j1.commit.iloc[0],
    })
    table['csv_gb'] = b2.csv_gb.iloc[0]
    table['baseline_s'] = b2.total_s.median()
    table['extra_baseline_s'] = b1.total_s.median()

    # Create a dedicated output directory for the additional experiment
    out = args.results_dir / 'hyperthreading'
    out.mkdir(parents=True, exist_ok=True)

    # Include both submission names in the output filenames
    # to identify the experiments being compared
    stem = f'{args.main.stem}__{args.extra.stem}'

    # Save the complete aggregated results table
    table.to_csv(out / f'{stem}_summary.csv', index=False)

    # Perform two complementary comparisons:
    #
    # 1. Same number of workers:
    #    Compare the effect of requesting one versus two CPUs per worker.
    #
    # 2. Same number of requested CPUs:
    #    Compare different worker counts under the same CPU allocation.
    #    For example, 32 workers with two CPUs each versus
    #    64 workers with one CPU each.
    for key in ['workers', 'cpus']:

        # Match configurations with the same comparison key
        comparison = table[table.cpus_per_worker == 2].merge(
            table[table.cpus_per_worker == 1],
            on=key,
            suffixes=('_main', '_extra')
        )

        # Calculate the runtime ratio between both strategies.
        # A ratio greater than 1 means the extra experiment is faster.
        # A ratio below 1 means the main experiment is faster.
        comparison['runtime_ratio_main_over_extra'] = (
            comparison.median_s_main / comparison.median_s_extra
        )

        # Save each comparison as a separate CSV file
        comparison.to_csv(
            out / f'{stem}_same_{key}.csv',
            index=False
        )

    # Create a figure containing six complementary performance plots
    fig, axes = plt.subplots(2, 3, figsize=(15, 8))

    # Define the horizontal axis, measured metric and axis label
    # for each performance plot
    metrics = [
        ('workers', 'median_s', 'Runtime (s)'),
        ('workers', 'speedup', 'Speedup'),
        ('workers', 'efficiency', 'Efficiency per worker'),
        ('cpus', 'median_s', 'Runtime (s)'),
        ('cpus', 'cpu_hours_per_run', 'Requested CPU-hours'),
        ('workers', 'throughput_gb_s', 'Throughput (GB/s)')
    ]

    # Generate each performance plot
    for ax, (x, y, label) in zip(axes.flat, metrics):

        # Plot both CPU allocation strategies on the same axes
        for cpw, group in table.groupby('cpus_per_worker'):

            # Sort configurations before connecting the measurements
            group = group.sort_values(x)

            # Plot the selected performance metric
            ax.plot(
                group[x],
                group[y],
                marker='o',
                label=f'{cpw} CPU(s)/worker'
            )

            # For runtime plots, shade the minimum-to-maximum range
            # to visualise variability across repetitions.
            # This range is not a statistical confidence interval
            if y == 'median_s':
                ax.fill_between(
                    group[x].to_numpy(),
                    group.min_s.to_numpy(),
                    group.max_s.to_numpy(),
                    alpha=.15
                )

        # Use a base-2 logarithmic scale because worker counts
        # and CPU allocations increase in powers of two
        ax.set_xscale('log', base=2)

        # Display the actual experimental configurations as tick labels
        ax.set_xticks(
            sorted(table[x].unique()),
            labels=sorted(table[x].unique())
        )

        # Add descriptive axis labels, grid lines and a legend
        ax.set_xlabel(
            'Workers' if x == 'workers' else 'Requested Slurm CPUs'
        )
        ax.set_ylabel(label)
        ax.grid(alpha=.25)
        ax.legend()

    # Add the cluster node name to the overall figure title
    fig.suptitle(
        f'Process pool CPU allocation comparison — {j2.node.iloc[0]}'
    )

    # Adjust the layout and save the figure as a PNG file
    fig.tight_layout()
    fig.savefig(out / f'{stem}.png', dpi=160)

    # Release the memory associated with the figure
    plt.close(fig)

    # Display the aggregated results in the terminal
    print(table.to_string(index=False))

    # Report both sequential baseline medians to help identify
    # possible differences in experimental conditions
    print(
        'Main / extra baseline medians:',
        b2.total_s.median(),
        b1.total_s.median()
    )

    # Requesting one Slurm CPU per worker does not guarantee
    # a particular physical-core or hardware-thread placement.
    # Actual CPU affinity, node load and Slurm allocation must
    # be examined before attributing performance differences
    # to simultaneous multithreading (SMT / hyperthreading)
    print(
        'Check node load, actual CPU affinity and Slurm allocation '
        'before attributing differences to SMT.'
    )

    # Display the location of all generated output files
    print(f'Outputs: {out}')


# Execute the analysis only when this file is run directly
if __name__ == '__main__':
    main()

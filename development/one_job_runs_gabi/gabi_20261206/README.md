# Verified cluster results — 6 December 2026

Start with [the three-page results PDF](Gabi_Verified_Results.pdf). [The editable report contribution](Gabi_Report_Contribution.txt) is a section for the group report, rather than a complete team report.

| Job | Experiment | Raw timing rows |
|---|---|---:|
| 43119 | Dask strong scaling, fixed 132 months, 1–32 task threads | 35 |
| 43132 | Dask weak scaling, four months per thread | 60 |
| 43153 | Paired sequential CSV/Parquet, 132 months | 10 |
| 43186 | Process-pool weak scaling, four months per process, explicit `spawn` | 60 |

All four jobs completed with exit code `0:0` on `haskell`. The 165 raw timing records are marked `PASS`; every configuration has five repetitions. All 21 displayed aggregate rows were independently recomputed from the timing files and checked against the saved CSV/JSON summaries. The scaling jobs each reserved a fixed 64 logical CPUs and 32 GiB; the format comparison used two logical CPUs and 1 GiB.

The 24 files in [cluster-evidence/results](cluster-evidence/results) contain the raw timing CSVs, settings, summaries, job logs, conversion manifest and recorded pool placements. Measured source SHA-256 values remain in those settings and manifests; verification records are included alongside the figures. This folder contains no raw BTS flight dataset or converted flight-data files.

With the dependencies from [requirements-catchup.txt](../../requirements-catchup.txt) available in your chosen Python environment, regenerate the aggregates and figures **from the repository root**:

```bash
python results/gabi_20261206/build_benchmark_figures.py
```

This command reads the relative evidence folder, verifies five repetitions and recorded correctness, recomputes the statistics, and rewrites this folder's CSV/JSON and PNG outputs. It submits no cluster jobs. The analytical implementations, Slurm scripts and tests are in the project's [jobs](../../jobs) and [tests](../../tests) directories; see the main README for experiment setup.

The recorded Git fields deliberately retain `archive-snapshot` or `archive_snapshot_no_git`: the measurements were made from archive-based source copies. Publishing these files does not establish a Git commit for those historical measurements. Source hashes provide the recorded code identity.

[Benchmark notes](BENCHMARK_DATA_NOTES.txt) explain the limits: observed min/max are not confidence intervals; weak methods ran in separate jobs; four months per unit is approximate weak scaling; and Parquet's storage reduction includes selecting 14 of the 36 source columns. Original flight data and full analytical result tables remain outside this compact evidence folder.

# Gabriela Garcia-Yanes (Gabi, pc90)

##  Dask, weak scaling, CSV/Parquet conversion and benchmarking, correctness checks, figures and the report contribution - 6 December 2026

Shared work area with Mateo and Sofia: Dask, weak scaling, CSV/Parquet
conversion and benchmarking, correctness checks, figures and the report.

- Added Dask DataFrame execution using one complete month per partition and
  the existing analytical reducer. The measured course version uses
  task threads in one Python process.
- Ran full Dask strong scaling, with 132 months fixed, in job **43119**.
  Eight threads achieved the best median: **35.825 s**, or **2.737x** versus
  the **98.037 s** sequential reference measured in the same job.
- Ran Dask weak scaling in job **43132** and process-pool weak scaling in
  job **43186**, using four months per thread/process. At 32 units, recorded
  weak efficiencies were **8.15%** and **36.84%**, respectively.
- Ran the paired 132-month CSV/Parquet experiment in job **43153**.
  Parquet's median was **50.685 s** versus **83.911 s** for CSV; conversion
  cost **68.664 s**, giving an estimated break-even after **three analyses**.
- Checked all **165 supplied timing rows** and recomputed every summary
  median. All four jobs completed with exit code `0:0` on `haskell`.
- Prepared the comparison figures and a **661-word report contribution**.

## Results for the team

- [Verified results brief (PDF)](../../results/gabi_20261206/Gabi_Verified_Results.pdf)
- [Editable report contribution](../../results/gabi_20261206/Gabi_Report_Contribution.txt)
- [Dask strong-scaling figure](../../results/gabi_20261206/dask_strong_scaling.png)
- [Weak-scaling comparison](../../results/gabi_20261206/weak_scaling_comparison.png)
- [Parquet and break-even figure](../../results/gabi_20261206/parquet_benchmark.png)
- [Raw timing evidence and reproduction guide](../../results/gabi_20261206/README.md)
- [Code, tests and cluster commands](../../docs/gabi_verified_work.md)

## Interpretation and collaboration

The two weak methods ran in separate jobs under different node loads. Their
comparison is descriptive. Monthly data sizes also vary. The pool uses
explicit `spawn` and includes its startup time, so it remains separate from
the earlier pool strong-scaling series. The first slow one-process run is
retained; its excess was concentrated in measured startup.

The Parquet storage reduction includes selecting the 14 analysis columns
from the 36-column CSV source, encoding and compression. The supplied
report text is a contribution for integration into the complete team report.

AI assistance: OpenAI Codex helped prepare the added code, tests, benchmark
tooling, figures and draft text. Gabi executed the cluster commands using
`pc90`; the reported measurements come from actual completed Slurm jobs.
Automated known-answer and baseline-equivalence checks validate the results.
The final team report should use the acknowledgement format required by
the course syllabus.

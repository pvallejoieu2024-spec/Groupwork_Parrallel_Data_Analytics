# Dask, weak scaling and Parquet: what's done and what's left

Shared part of Gabi, Mateo and Sofía. Updated 6 December 2026.

**Everything under "Done" has already been run on the cluster. Please don't run it again.**
All four full jobs ran on haskell with 5 repetitions per configuration, and every timed run (165 in total) gave the same results as the sequential baseline.

## Done (Gabi)

| What | Job | Result | Files |
|---|---|---|---|
| Dask version of the analysis (one month per partition) and its correctness tests | – | Matches the baseline | `jobs/course_dask_benchmark.py`, `tests/test_course_dask.py` |
| Dask strong scaling, 132 months, 1–32 threads | 43119 | Fastest at 8 threads: 35.8 s vs 98.0 s sequential (2.74×). Slower with 16 and 32 threads. | `results/gabi_20261206/` |
| Dask weak scaling, 4 months per thread | 43132 | Weak efficiency 8.2% at 32 threads | `results/gabi_20261206/` |
| Process-pool weak scaling, 4 months per worker | 43186 | Weak efficiency 36.8% at 32 workers | `results/gabi_20261206/` |
| CSV → Parquet conversion and CSV vs Parquet timing, 132 months | 43153 | 83.9 s → 50.7 s (1.66×). Conversion took 68.7 s, so it pays off after 3 analyses. Size 13.16 GB → 0.30 GB (keeps the 14 columns the analysis uses, out of 36). | `results/gabi_20261206/` |
| Figures | – | Dask strong scaling, weak-scaling comparison, Parquet | `results/gabi_20261206/*.png` |
| Results summary (3-page PDF) | – | | `results/gabi_20261206/Gabi_Verified_Results.pdf` |
| Draft report section (661 words) | – | Draft, needs shortening | `results/gabi_20261206/Gabi_Report_Contribution.txt` |
| Check that a fresh download of this code works on the cluster | – | Passed on fortran (80 tests plus a 2-month run on real data) | `results/gabi_20261206/integration_validation.json` still says "pending" because it was written before this check ran |

## Still to do in this part (Mateo and Sofía)

1. **Explain the results** for the report and the presentation:
   - why Dask stops getting faster after 8 threads;
   - why Dask's weak-scaling efficiency drops to 8% while the process pool keeps 37%.
2. **Report section:** the 661-word draft is long for a 1,500-word team report. It needs shortening and merging into the team report.
3. **Slides** for Dask, weak scaling and Parquet (none made yet).
4. **Review** the results and the limits listed in `docs/gabi_verified_work.md` (section "Interpretation limits").
5. **Optional extra experiment, not run yet:** Dask reading Parquet instead of CSV. The script already supports it:

   ```bash
   INPUT_FORMAT=parquet PARQUET_DIR=<folder with the converted .parquet files> sbatch --job-name=dask-parquet jobs/course_dask_job.sh
   ```

   Gabi's converted files are on the cluster in `/home/pc90/Groupwork_Parrallel_Data_Analytics-main/data/OSPC_Flight_Data/parquet/43153`. If you can't open that folder from your account, `sbatch jobs/parquet_job.sh` makes your own copy (about 15 minutes on 2 CPUs). The Dask job asks for 64 CPUs, your whole account limit, so stop your Jupyter server after submitting it or it will wait in the queue.

## Where to look

- Short summary of Gabi's work: `members/ggarciayanesieu2024-code/README.md`
- Results, PDF, figures and raw timings: `results/gabi_20261206/README.md`
- How to rerun or check anything: `docs/gabi_verified_work.md`

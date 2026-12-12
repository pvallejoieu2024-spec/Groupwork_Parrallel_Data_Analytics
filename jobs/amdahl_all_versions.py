"""
Amdahl and Karp-Flatt analysis for every parallel version, not only the pool.

Reads the strong-scaling medians already measured on haskell
(results/comparison/strong_scaling_comparison.csv, speedup against the
sequential baseline, 102.76 s) and, for each version, computes:

    Amdahl fit   f   : serial fraction that best fits
                       speedup(W) = 1 / (f + (1 - f) / W)
    ceiling      1/f : the largest speedup Amdahl's law allows with that f
    Karp-Flatt   e(W): serial fraction measured at each worker count
                       e = (1/speedup - 1/W) / (1 - 1/W)        (W > 1)

If e(W) grows with W, the losses come from overhead or contention that
grows with the number of workers, not from a fixed serial part.

No new runs: it only reads results that are already in the repository.
Uses the same fit as jobs/plot_scaling.py (which does this for the pool only).

Outputs:
    results/amdahl/amdahl_summary.csv      one row per version
    results/amdahl/karp_flatt.csv          one row per version and worker count
    results/amdahl/amdahl_fit.png          measured speedup vs fitted Amdahl curve

Usage (from the repository root):
    python jobs/amdahl_all_versions.py
"""

from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
import numpy as np  # noqa: E402
import pandas as pd  # noqa: E402

from plot_scaling import amdahl_fit  # noqa: E402

ROOT = Path(__file__).resolve().parents[1]
INPUT = ROOT / "results" / "comparison" / "strong_scaling_comparison.csv"
OUT = ROOT / "results" / "amdahl"


def main():
    data = pd.read_csv(INPUT)
    OUT.mkdir(parents=True, exist_ok=True)

    summary, karp = [], []
    fig, ax = plt.subplots(figsize=(7, 4.6))
    w_line = np.logspace(0, np.log2(64), 200, base=2)

    for version, rows in data.groupby("version", sort=False):
        rows = rows.sort_values("workers")
        w = rows["workers"].to_numpy(dtype=float)
        s = rows["speedup"].to_numpy(dtype=float)

        f = amdahl_fit(w, s)
        summary.append({
            "version": version,
            "amdahl_serial_fraction": round(f, 4),
            "amdahl_ceiling": round(1 / f, 1) if f > 0 else float("inf"),
            "speedup_at_32": round(s[w == 32][0], 2),
            "best_speedup": round(s.max(), 2),
            "best_workers": int(w[s.argmax()]),
        })

        for wi, si in zip(w, s):
            e = (1 / si - 1 / wi) / (1 - 1 / wi) if wi > 1 else np.nan
            karp.append({"version": version, "workers": int(wi),
                         "speedup": round(si, 3), "efficiency": round(si / wi, 3),
                         "karp_flatt": round(e, 4)})

        line = ax.plot(w, s, "o", label=f"{version} (f = {f:.3f})")[0]
        ax.plot(w_line, 1 / (f + (1 - f) / w_line), "-", color=line.get_color(),
                alpha=0.6)

    ax.plot([1, 32], [1, 32], "k:", label="ideal (speedup = workers)")
    ax.set_xscale("log", base=2)
    ax.set_xticks([1, 2, 4, 8, 16, 32])
    ax.set_xticklabels([1, 2, 4, 8, 16, 32])
    ax.set_xlabel("Workers / threads")
    ax.set_ylabel("Speedup vs sequential baseline")
    ax.set_title("Measured speedup (points) and fitted Amdahl curves (lines)")
    ax.legend(fontsize=8)
    ax.grid(alpha=0.3)
    fig.tight_layout()
    fig.savefig(OUT / "amdahl_fit.png", dpi=150)

    summary = pd.DataFrame(summary)
    karp = pd.DataFrame(karp)
    summary.to_csv(OUT / "amdahl_summary.csv", index=False)
    karp.to_csv(OUT / "karp_flatt.csv", index=False)

    print(summary.to_string(index=False))
    print()
    print(karp.pivot(index="workers", columns="version", values="karp_flatt")
          .to_string())
    print(f"\nSaved to {OUT}")


if __name__ == "__main__":
    main()
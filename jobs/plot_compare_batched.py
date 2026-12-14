from pathlib import Path
import pandas as pd
import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt

out = Path("results/comparison")

original = pd.read_csv(
    out / "strong_scaling_comparison.csv"
)

batched = pd.read_csv(
    "results/duckdb_batched_scaling/46245/summary.csv"
)

baseline = 102.76

batched = batched.rename(columns={
    "threads": "workers",
    "speedup_vs_baseline": "speedup"
})

batched["version"] = "DuckDB v2 (batched)"
batched["efficiency"] = (
    batched["speedup"] / batched["workers"]
)

columns = [
    "version", "workers", "median_s",
    "min_s", "max_s", "speedup", "efficiency"
]

table = pd.concat(
    [original[columns], batched[columns]],
    ignore_index=True
)

table.to_csv(
    out / "strong_scaling_with_batched.csv",
    index=False
)

fig, (ax_time, ax_speedup) = plt.subplots(
    1, 2, figsize=(13, 5.5)
)

for version, group in table.groupby(
    "version", sort=False
):
    group = group.sort_values("workers")

    ax_time.errorbar(
        group.workers,
        group.median_s,
        yerr=[
            group.median_s - group.min_s,
            group.max_s - group.median_s
        ],
        fmt="o-",
        capsize=3,
        label=version
    )

    ax_speedup.plot(
        group.workers,
        group.speedup,
        "o-",
        label=version
    )

workers = [1, 2, 4, 8, 16, 32]

ax_time.axhline(
    baseline, color="grey",
    linestyle="--",
    label="Sequential baseline"
)

ax_speedup.plot(
    workers, workers,
    color="grey", linestyle="--",
    label="Ideal"
)

for ax, ylabel in [
    (ax_time, "Runtime (s), median and min-max"),
    (ax_speedup, "Speedup vs sequential baseline")
]:
    ax.set_xscale("log", base=2)
    ax.set_xticks(workers, [str(w) for w in workers])
    ax.set_xlabel("Workers / threads")
    ax.set_ylabel(ylabel)
    ax.grid(alpha=0.25)
    ax.legend(fontsize=8)

fig.suptitle(
    "Strong scaling: 132 months, Haskell, warm cache"
)

fig.text(
    0.5, 0.02,
    "DuckDB v2: fixed 32 GiB RAM and 64 logical CPUs. "
    "Original series: resources scale with workers.",
    ha="center", fontsize=9
)

fig.tight_layout(rect=[0, 0.06, 1, 0.95])

fig.savefig(
    out / "strong_scaling_with_batched.png",
    dpi=250, bbox_inches="tight"
)

print(table.round(3).to_string(index=False))
print("\nSUCCESS: Combined strong-scaling graph generated")

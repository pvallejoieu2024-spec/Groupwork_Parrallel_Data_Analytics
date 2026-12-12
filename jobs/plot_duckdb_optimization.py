from pathlib import Path
import re
import pandas as pd
import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt

root = Path("results/cold_cache")
out = Path("results/duckdb_optimization")
out.mkdir(parents=True, exist_ok=True)

configs = {
    44539: ("Historical original", 1),
    44984: ("Heavy months first", 1),
    44985: ("Batch 4", 4),
    44986: ("Batch 12", 12),
    44987: ("Batch 33", 33),
    45006: ("Batch 44", 44),
    45007: ("Batch 66 pilot", 66),
    45008: ("Batch 66 final", 66),
    45009: ("Original final", 1),
}

rows = []

for job, (name, batch) in configs.items():
    mode = None
    residency = None

    for line in (root / f"cold-vs-warm-{job}.out").read_text().splitlines():

        match = re.search(
            r"(cold|warm) rep (\d+):\s+([\d.]+)%",
            line
        )

        if match:
            mode = match.group(1)
            rep = int(match.group(2))
            residency = float(match.group(3))

        elif line.startswith("duckdb,"):
            v = line.split(",")

            assert mode is not None
            assert int(v[1]) == 32
            assert int(v[2]) == 132
            assert int(v[14]) == job
            assert residency == (0 if mode == "cold" else 100)

            rows.append({
                "job": job,
                "implementation": name,
                "batch_size": batch,
                "cache": mode,
                "rep": rep,
                "cache_percent": residency,
                "read_s": float(v[5]),
                "compute_s": float(v[6]),
                "merge_s": float(v[7]),
                "total_s": float(v[8]),
                "peak_memory_mib": float(v[10]),
            })

            mode = None

df = pd.DataFrame(rows)

for job in configs:
    expected = 5 if job in [44539, 44984, 45008, 45009] else 1

    for mode in ["cold", "warm"]:
        subset = df[(df.job == job) & (df.cache == mode)]
        assert len(subset) == expected, (job, mode)

df.to_csv(out / "all_runs.csv", index=False)

summary = df.groupby(
    ["job", "implementation", "batch_size", "cache"],
    as_index=False
).agg(
    repetitions=("total_s", "count"),
    median_s=("total_s", "median"),
    mean_s=("total_s", "mean"),
    std_s=("total_s", "std"),
    min_s=("total_s", "min"),
    max_s=("total_s", "max"),
    peak_memory_mib=("peak_memory_mib", "max"),
)

summary.to_csv(out / "summary.csv", index=False)

print(summary.to_string(index=False))

# Graph 1: final optimisation comparison
final = summary[
    summary.job.isin([44984, 45008, 45009])
]

order = [
    "Original final",
    "Heavy months first",
    "Batch 66 final"
]

times = final.pivot(
    index="implementation",
    columns="cache",
    values="median_s"
).reindex(order)[["cold", "warm"]]

ax = times.plot.bar(figsize=(10, 5), rot=0)
ax.set_ylabel("Median runtime (seconds)")
ax.set_xlabel("")
ax.set_title("DuckDB optimisation: cold vs warm cache")

for container in ax.containers:
    ax.bar_label(container, fmt="%.2f", padding=3)

ax.set_ylim(0, times.max().max() * 1.15)
plt.tight_layout()
plt.savefig(out / "optimization_comparison.png", dpi=200)
plt.close()

# Graph 2: batch-size exploration
pilot = summary[
    summary.job.isin([44985, 44986, 44987, 45006, 45007])
]

fig, ax = plt.subplots(figsize=(9, 5))

for mode in ["cold", "warm"]:
    d = pilot[pilot.cache == mode].sort_values("batch_size")
    ax.plot(d.batch_size, d.median_s, marker="o", label=mode)

ax.set_xlabel("Months per batch")
ax.set_ylabel("Runtime (seconds)")
ax.set_title("Batch-size exploration (one run per condition)")
ax.legend()
ax.grid(alpha=0.25)
plt.tight_layout()
plt.savefig(out / "batch_size_comparison.png", dpi=200)
plt.close()

# Graph 3: memory-performance trade-off
fig, ax = plt.subplots(figsize=(9, 5))

for mode in ["cold", "warm"]:
    d = pilot[pilot.cache == mode].sort_values("batch_size")

    ax.plot(
        d.peak_memory_mib / 1024,
        d.median_s,
        marker="o",
        label=mode
    )

    for _, row in d.iterrows():
        ax.annotate(
            str(row.batch_size),
            (row.peak_memory_mib / 1024, row.median_s),
            xytext=(5, 5),
            textcoords="offset points"
        )

ax.set_xlabel("Peak process memory (GiB)")
ax.set_ylabel("Runtime (seconds)")
ax.set_title("Memory-performance trade-off by batch size")
ax.legend()
ax.grid(alpha=0.25)
plt.tight_layout()
plt.savefig(out / "memory_tradeoff.png", dpi=200)
plt.close()

for mode in ["cold", "warm"]:
    original = times.loc["Original final", mode]
    optimized = times.loc["Batch 66 final", mode]

    print(f"\n{mode.upper()}")
    print(f"Speedup: {original / optimized:.3f}x")
    print(f"Reduction: {(1 - optimized / original)*100:.2f}%")

print("\nSUCCESS: Graphs and statistics generated")

from pathlib import Path
import pandas as pd
import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt

root = Path("results/duckdb_batched_scaling/46245")
baseline = 102.76
threads = [1, 2, 4, 8, 16, 32]

frames = []

for t in threads:
    d = pd.read_csv(
        root / f"threads_{t}" / "timings_duckdb.csv"
    )
    assert len(d) == 5
    assert (d["threads"] == t).all()
    assert (d["months"] == 132).all()
    assert set(d["repetition"]) == set(range(1, 6))
    assert (d["job_id"].astype(str) == "46245").all()
    frames.append(d)

df = pd.concat(frames, ignore_index=True)
assert len(df) == 30

df.to_csv(root / "all_runs.csv", index=False)

summary = df.groupby("threads", as_index=False).agg(
    repetitions=("total_s", "count"),
    median_s=("total_s", "median"),
    mean_s=("total_s", "mean"),
    std_s=("total_s", "std"),
    min_s=("total_s", "min"),
    max_s=("total_s", "max"),
    peak_mem_mib=("peak_mem_mib", "max"),
)

t1 = summary.loc[
    summary.threads == 1, "median_s"
].iloc[0]

summary["speedup_vs_baseline"] = (
    baseline / summary["median_s"]
)

summary["speedup_vs_own_t1"] = (
    t1 / summary["median_s"]
)

summary["efficiency_vs_own_t1"] = (
    summary["speedup_vs_own_t1"] / summary["threads"]
)

summary["peak_mem_gib"] = (
    summary["peak_mem_mib"] / 1024
)

summary.to_csv(root / "summary.csv", index=False)

print(summary.round(4).to_string(index=False))

# Strong scaling
fig, ax = plt.subplots(figsize=(10, 5))

s = summary["speedup_vs_baseline"]
lower = s - baseline / summary["max_s"]
upper = baseline / summary["min_s"] - s

ax.plot(
    threads, threads,
    linestyle="--", color="gray",
    label="Ideal speedup"
)

ax.errorbar(
    threads, s,
    yerr=[lower, upper],
    marker="o", linewidth=2.5,
    capsize=4, color="#1685D1",
    label="Batched DuckDB v2"
)

ax.set_xscale("log", base=2)
ax.set_xticks(threads)
ax.set_xticklabels(threads)
ax.set_xlabel("DuckDB threads")
ax.set_ylabel("Speedup vs sequential baseline")
ax.set_title("Batched DuckDB strong scaling")
ax.grid(alpha=0.25)
ax.legend()

plt.tight_layout()
plt.savefig(
    root / "batched_strong_scaling.png", dpi=250
)
plt.close()

# Runtime
fig, ax = plt.subplots(figsize=(10, 5))

ax.errorbar(
    threads, summary["median_s"],
    yerr=[
        summary["median_s"] - summary["min_s"],
        summary["max_s"] - summary["median_s"]
    ],
    marker="o", capsize=4,
    color="#1685D1", linewidth=2.5
)

ax.set_xscale("log", base=2)
ax.set_xticks(threads)
ax.set_xticklabels(threads)
ax.set_xlabel("DuckDB threads")
ax.set_ylabel("Median runtime (seconds)")
ax.set_title("Batched DuckDB: runtime by thread count")
ax.grid(alpha=0.25)

plt.tight_layout()
plt.savefig(root / "batched_runtime.png", dpi=250)
plt.close()

print("\nSUCCESS: Statistics and graphs generated")

"""Recompute figures from the received raw university-cluster timing files.

Terminal-pasted aggregates below are cross-checks, never invented run rows.
Run with the workspace tmp/catchup/venv Python; no cluster jobs are submitted.
"""

from __future__ import annotations

import csv
import hashlib
import json
import math
from pathlib import Path
import statistics

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.ticker import FixedLocator, FuncFormatter
import numpy as np


OUT = Path(__file__).resolve().parent
EVIDENCE = OUT / "cluster-evidence" / "results"
UNITS = np.array([1, 2, 4, 8, 16, 32])
BLUE = "#2364AA"
TEAL = "#007F75"
GRAY = "#657080"
ORANGE = "#C76A16"

BASELINE = dict(median_s=98.037, min_s=96.178, max_s=103.053)
STRONG = [
    (1, 100.25750526692718, 97.20172160398215, 104.810162643902),
    (2, 53.00984108261764, 52.431189524941146, 55.583634266629815),
    (4, 38.54100439697504, 37.85868833307177, 44.117646233178675),
    (8, 35.824964636936784, 35.14246211480349, 36.159487975761294),
    (16, 38.37029684800655, 37.189424781128764, 38.89000109676272),
    (32, 41.80625429563224, 40.2813298497349, 42.61635996680707),
]
# units, months, median, minimum, maximum, reported CSV GB per unit, weak efficiency
DASK_WEAK = [
    (1, 4, 3.1275970032438636, 2.2932136338204145, 3.483125480823219, 0.354, 1.0),
    (2, 8, 4.308043562807143, 3.7535545844584703, 4.658397058956325, 0.3675, 0.7259901060995553),
    (4, 16, 4.933347602374852, 4.4440030585974455, 5.223871201276779, 0.35725, 0.6339705318429777),
    (8, 32, 7.967278697527945, 7.599331634119153, 8.391925849951804, 0.3575, 0.39255524024963273),
    (16, 64, 17.84052831493318, 17.760785806924105, 18.86506608966738, 0.3965625, 0.17530854176700303),
    (32, 128, 38.37419118452817, 38.14045896846801, 40.083325755782425, 0.39740625, 0.08150261690739838),
]
POOL_WEAK = [
    (1, 4, 3.9909694883972406, 3.463904003612697, 11.931031493470073, 0.354, 1.0),
    (2, 8, 4.19862512499094, 4.040282561443746, 4.777300359681249, 0.3675, 0.9505419916253782),
    (4, 16, 5.149504135362804, 5.013799398206174, 5.524079660885036, 0.35725, 0.7750201540747108),
    (8, 32, 7.633752700872719, 7.477299368940294, 7.880363220348954, 0.3575, 0.5228057083825859),
    (16, 64, 7.7444448517635465, 7.43238375056535, 8.252887079492211, 0.3965625, 0.5153331923447588),
    (32, 128, 10.834665313363075, 10.499240018427372, 11.199477765709162, 0.39740625, 0.36835189394128554),
]
FORMATS = {
    "csv": dict(median_s=83.91066914889961, min_s=80.51637893076986, max_s=101.78772619646043),
    "parquet": dict(median_s=50.6854358157143, min_s=43.4508458385244, max_s=58.10877736005932),
}
CONVERSION_S = 68.66410613711923
SOURCE_GB = 13.156659351
PARQUET_GB = 0.304892661

# Preserve the independently supplied terminal values as a second cross-check.
# main() replaces every plotted input with an aggregate computed from raw CSV.
PASTED = {"baseline": BASELINE.copy(), "strong": STRONG.copy(),
          "dask_weak": DASK_WEAK.copy(), "pool_weak": POOL_WEAK.copy(),
          "formats": {name: values.copy() for name, values in FORMATS.items()},
          "conversion_s": CONVERSION_S, "source_gb": SOURCE_GB, "parquet_gb": PARQUET_GB}


def close(actual, expected, label):
    assert math.isclose(float(actual), float(expected), rel_tol=1e-12, abs_tol=1e-12), (label, actual, expected)


def load_csv(path):
    with path.open(newline="", encoding="utf-8-sig") as stream:
        return list(csv.DictReader(stream))


def group_rows(rows, job_id):
    groups = {}
    for row in rows:
        assert row["job_id"] == job_id
        assert row["node"] == "haskell"
        assert row["correctness"] == "PASS"
        assert float(row["total_s"]) > 0
        key = (row["version"], int(row["workers"]), int(row["months"]))
        groups.setdefault(key, []).append(row)
    for key, values in groups.items():
        assert len(values) == 5, (job_id, key, "not five runs")
        assert {int(row["repetition"]) for row in values} == {1, 2, 3, 4, 5}
    return groups


def stats(rows):
    values = [float(row["total_s"]) for row in rows]
    return {"median_s": statistics.median(values), "min_s": min(values), "max_s": max(values)}


def expected_course_summary(groups, weak):
    result = []
    for (version, units, months), rows in sorted(groups.items()):
        if weak and version == "baseline":
            continue
        times = stats(rows)
        reference_rows = groups[(version, 1, 4)] if weak else groups[("baseline", 1, months)]
        reference = stats(reference_rows)["median_s"]
        gb = float(rows[0]["csv_gb"])
        assert {float(row["csv_gb"]) for row in rows} == {gb}
        values = sorted(float(row["total_s"]) for row in rows)
        record = {"version": version, "workers": units, "months": months, "runs": 5,
                  **times, "q25_s": values[1], "q75_s": values[3],
                  "csv_gb": gb, "csv_gb_per_unit": gb / units,
                  "throughput_source_gb_s": gb / times["median_s"],
                  "allocated_cpu_hours": int(rows[0]["allocated_slurm_cpus"]) * times["median_s"] / 3600,
                  "reference_s": reference}
        if weak:
            record["weak_efficiency"] = reference / times["median_s"]
        else:
            own_reference = stats(groups[(version, 1, months)])["median_s"]
            record.update(speedup_vs_sequential=reference / times["median_s"],
                          strong_efficiency=reference / times["median_s"] / units,
                          speedup_vs_own_one_thread=own_reference / times["median_s"],
                          efficiency_vs_own_one_thread=own_reference / times["median_s"] / units)
        result.append(record)
    return result


def verify_course_summary(directory, expected):
    key = lambda row: (row["version"], int(row["workers"]), int(row["months"]))
    expected_map = {key(row): row for row in expected}
    for saved in [load_csv(directory / "summary.csv"), json.loads((directory / "summary.json").read_text())]:
        assert len(saved) == len(expected_map)
        assert {key(row) for row in saved} == set(expected_map)
        for row in saved:
            computed = expected_map[key(row)]
            assert set(row) == set(computed)
            for name, value in computed.items():
                if isinstance(value, str):
                    assert row[name] == value
                else:
                    close(row[name], value, f"{directory.name}/{key(row)}/{name}")


def load_actual_evidence():
    global BASELINE, STRONG, DASK_WEAK, POOL_WEAK, FORMATS, CONVERSION_S, SOURCE_GB, PARQUET_GB
    all_rows, conditions, all_groups = {}, {}, {}
    for experiment, job, subdir, count in [("strong", "43119", "course_dask", 35),
                                           ("dask_weak", "43132", "course_dask", 60),
                                           ("pool_weak", "43186", "course_pool", 60)]:
        directory = EVIDENCE / subdir / job
        rows = load_csv(directory / "timings.csv")
        assert len(rows) == count
        groups = group_rows(rows, job)
        condition = json.loads((directory / "conditions.json").read_text())
        assert condition["scope"] == "batch" and condition["node"] == "haskell" and condition["job_id"] == job
        assert condition["repetitions"] == 5
        assert condition["allocated_slurm_cpus"] == 64 and condition["allocated_memory_mib"] == 32768
        assert condition["arrow_cpu_threads"] == condition["arrow_io_threads"] == 1
        assert all(value == "1" for value in condition["native_thread_env"].values())
        assert all(pool["num_threads"] == 1 for pool in condition["native_threadpools"])
        for row in rows:
            assert int(row["allocated_slurm_cpus"]) == 64 and int(row["allocated_memory_mib"]) == 32768
            native_key = "native_threads_per_process" if experiment == "pool_weak" else "native_threads"
            assert int(row[native_key]) == 1
            assert int(row["active_physical_cores"]) == int(row["workers"])
        if experiment == "strong":
            expected_keys = {("baseline", 1, 132)} | {("dask_threads", int(w), 132) for w in UNITS}
        else:
            method = "pool_processes" if experiment == "pool_weak" else "dask_threads"
            expected_keys = {("baseline", 1, int(4*w)) for w in UNITS} | {(method, int(w), int(4*w)) for w in UNITS}
        assert set(groups) == expected_keys
        verify_course_summary(directory, expected_course_summary(groups, experiment != "strong"))
        all_rows[experiment], all_groups[experiment], conditions[experiment] = rows, groups, condition

    strong = all_groups["strong"]
    BASELINE = stats(strong[("baseline", 1, 132)])
    STRONG = [(int(w), *stats(strong[("dask_threads", int(w), 132)]).values()) for w in UNITS]
    for experiment, method in [("dask_weak", "dask_threads"), ("pool_weak", "pool_processes")]:
        groups = all_groups[experiment]
        reference = stats(groups[(method, 1, 4)])["median_s"]
        values = []
        for w in UNITS:
            rows = groups[(method, int(w), int(4*w))]
            s = stats(rows)
            values.append((int(w), int(4*w), *s.values(), float(rows[0]["csv_gb"]) / w, reference / s["median_s"]))
        if experiment == "dask_weak":
            DASK_WEAK = values
        else:
            POOL_WEAK = values

    directory = EVIDENCE / "parquet" / "43153"
    rows = load_csv(directory / "timings_formats.csv")
    assert len(rows) == 10
    groups = group_rows(rows, "43153")
    assert set(groups) == {("csv", 1, 132), ("parquet", 1, 132)}
    summary = json.loads((directory / "parquet_summary.json").read_text())
    manifest = json.loads((directory / "conversion_manifest.json").read_text())
    assert summary["correctness"] == "PASS" and summary["repetitions_per_format"] == 5
    assert len(manifest["files"]) == 132 and len(manifest["columns"]) == len(summary["parquet_columns"]) == 14
    FORMATS = {name: stats(groups[(name, 1, 132)]) for name in ["csv", "parquet"]}
    CONVERSION_S = manifest["conversion_s"]
    SOURCE_GB = sum(entry["csv_bytes"] for entry in manifest["files"]) / 1e9
    PARQUET_GB = sum(entry["parquet_bytes"] for entry in manifest["files"]) / 1e9
    close(summary["conversion_s"], CONVERSION_S, "conversion_s")
    close(summary["csv_gb"], SOURCE_GB, "source_gb")
    close(summary["parquet_gb"], PARQUET_GB, "parquet_gb")
    for name in FORMATS:
        for field in ["median_s", "min_s", "max_s"]:
            close(summary[f"{name}_{field}"], FORMATS[name][field], f"parquet summary {name}/{field}")
    saving = FORMATS["csv"]["median_s"] - FORMATS["parquet"]["median_s"]
    close(summary["median_saving_s"], saving, "format saving")
    close(summary["parquet_speedup"], FORMATS["csv"]["median_s"] / FORMATS["parquet"]["median_s"], "format speedup")
    assert summary["break_even_runs"] == math.ceil(CONVERSION_S / saving) == 3
    for repetition in range(1, 6):
        pair = [row for row in rows if int(row["repetition"]) == repetition]
        assert {row["version"] for row in pair} == {"csv", "parquet"}
        assert {int(row["order_in_pair"]) for row in pair} == {1, 2}
        first = next(row for row in pair if row["order_in_pair"] == "1")
        assert first["version"] == ("csv" if repetition % 2 else "parquet")
    for row in rows:
        assert int(row["allocated_slurm_cpus"]) == 2 and int(row["allocated_memory_mib"]) == 1024
        close(row["csv_gb"], SOURCE_GB, "raw format source_gb")
        close(row["format_gb"], SOURCE_GB if row["version"] == "csv" else PARQUET_GB, "raw format size")
    all_rows["formats"] = rows

    # Validate all supplied terminal aggregates against independent raw recomputation.
    for field in BASELINE:
        close(BASELINE[field], PASTED["baseline"][field], f"pasted baseline/{field}")
    for name, actual in [("strong", STRONG), ("dask_weak", DASK_WEAK), ("pool_weak", POOL_WEAK)]:
        for computed, pasted in zip(actual, PASTED[name], strict=True):
            for a, b in zip(computed, pasted, strict=True):
                close(a, b, f"pasted {name}/{computed[0]}")
    for kind in FORMATS:
        for field in FORMATS[kind]:
            close(FORMATS[kind][field], PASTED["formats"][kind][field], f"pasted format/{kind}/{field}")
    for label, value in [("conversion_s", CONVERSION_S), ("source_gb", SOURCE_GB), ("parquet_gb", PARQUET_GB)]:
        close(value, PASTED[label], f"pasted {label}")

    placement_path = EVIDENCE / "course_pool" / "43186" / "worker_placements.jsonl"
    placements = [json.loads(line) for line in placement_path.read_text().splitlines()]
    assert len(placements) == 30
    assert {(p["workers"], p["months"], p["repetition"]) for p in placements} == {(int(w), int(4*w), r) for w in UNITS for r in range(1, 6)}
    worker_count = 0
    for entry in placements:
        w = entry["workers"]
        workers = entry["placements"]
        assert entry["workers_started"] == len(workers) == w
        assert len({worker["pid"] for worker in workers}) == w
        expected_cpus = set(conditions["pool_weak"]["physical_core_representatives"][:w])
        assert {worker["assigned_cpu"] for worker in workers} == expected_cpus
        for worker in workers:
            assert worker["affinity"] == [worker["assigned_cpu"]]
            assert all(pool["num_threads"] == 1 for pool in worker["native_threadpools"])
        assert set(entry["workers_used"]) <= {worker["pid"] for worker in workers}
        worker_count += w
    assert worker_count == 315
    return {"rows": all_rows, "conditions": conditions, "format_summary": summary,
            "conversion_manifest": manifest, "pool_placement_records": len(placements),
            "pool_worker_initializations_checked": worker_count}


def phase_summaries(evidence):
    result = []
    phases = ["read_s", "compute_s", "combine_s", "total_s", "write_s", "graph_build_s", "work_s", "pool_start_s", "shutdown_s"]
    for experiment, rows in evidence["rows"].items():
        grouped = {}
        for row in rows:
            grouped.setdefault((row["version"], int(row["workers"]), int(row["months"])), []).append(row)
        for (method, units, months), records in sorted(grouped.items()):
            parallel = method in {"dask_threads", "pool_processes"}
            record = {"experiment": experiment, "method": method, "parallel_units": units, "months": months,
                      "job_id": records[0]["job_id"], "runs": len(records),
                      "read_compute_basis": "sum_of_task_elapsed_times_not_wall_or_CPU_seconds" if parallel else "sequential_elapsed_stage_times",
                      "median_aggregation_note": "Each phase median is independent; their sum need not equal median total."}
            for phase in phases:
                values = [float(row[phase]) for row in records if row.get(phase, "") != ""]
                if values:
                    record[f"median_{phase}"] = statistics.median(values)
            record["median_node_load_before"] = statistics.median(float(row["load_1min_before"]) for row in records)
            record["median_node_load_after"] = statistics.median(float(row["load_1min_after"]) for row in records)
            result.append(record)
    return result


def aggregates():
    records = []
    shared = dict(repetitions=5, provenance="Independently recomputed from received raw cluster timing CSV; checked against saved summaries and terminal pastes")
    records.append(dict(experiment="strong", method="sequential", job_id="43119", parallel_units=1,
                        unit_type="physical_core", months=132, **BASELINE,
                        reference_kind="same-job sequential median", reference_median_s=BASELINE["median_s"],
                        speedup_vs_sequential=1.0, speedup_vs_own_one_unit=1.0, **shared))
    own_reference = STRONG[0][1]
    for units, median, low, high in STRONG:
        records.append(dict(experiment="strong", method="dask_threads", job_id="43119", parallel_units=units,
                            unit_type="task_thread", months=132, median_s=median, min_s=low, max_s=high,
                            reference_kind="same-job sequential median", reference_median_s=BASELINE["median_s"],
                            speedup_vs_sequential=BASELINE["median_s"] / median,
                            speedup_vs_own_one_unit=own_reference / median, **shared))
    for method, job, values, unit_type in [("dask_threads", "43132", DASK_WEAK, "task_thread"),
                                          ("pool_processes_spawn", "43186", POOL_WEAK, "process")]:
        reference = values[0][2]
        for units, months, median, low, high, gb_per_unit, efficiency in values:
            assert months == 4 * units
            assert math.isclose(reference / median, efficiency, rel_tol=1e-12)
            records.append(dict(experiment="weak", method=method, job_id=job, parallel_units=units,
                                unit_type=unit_type, months=months, median_s=median, min_s=low, max_s=high,
                                reference_kind="same-method one-unit / four-month median",
                                reference_median_s=reference, weak_efficiency=efficiency,
                                csv_gb_per_unit=gb_per_unit, **shared))
    for kind, values in FORMATS.items():
        records.append(dict(experiment="format", method=kind, job_id="43153", parallel_units=1,
                            unit_type="sequential_analysis", months=132, **values,
                            reference_kind="same-job paired CSV median",
                            reference_median_s=FORMATS["csv"]["median_s"],
                            speedup_vs_sequential=FORMATS["csv"]["median_s"] / values["median_s"], **shared))
    for record in records:
        assert record["min_s"] <= record["median_s"] <= record["max_s"]
        assert record["repetitions"] == 5
    assert len(records) == 21
    return records


def panel_style(ax):
    ax.spines[["top", "right"]].set_visible(False)
    ax.grid(axis="y", color="#E2E7EB", linewidth=.8)
    ax.set_axisbelow(True)


def log_units(ax, months=False):
    ax.set_xscale("log", base=2)
    ax.xaxis.set_major_locator(FixedLocator(UNITS))
    ax.set_xticklabels([f"{n}\n({4*n} mo)" if months else str(n) for n in UNITS])
    ax.minorticks_off()
    ax.set_xlim(.85, 38)


def error_bounds(values):
    med = np.array([row[0] for row in values])
    low = np.array([row[1] for row in values])
    high = np.array([row[2] for row in values])
    return med, np.vstack((med - low, high - med))


def finish(fig, filename, caption):
    fig.subplots_adjust(left=.075, right=.97, top=.80, bottom=.23, wspace=.28)
    fig.text(.075, .045, caption, fontsize=8.5, color="#48525C", va="bottom", linespacing=1.5)
    fig.savefig(OUT / filename, dpi=190, facecolor="white")
    plt.close(fig)


def strong_figure():
    fig, axes = plt.subplots(1, 2, figsize=(11.6, 5.0))
    fig.suptitle("Dask strong scaling: 132 months", x=.075, ha="left", y=.985, fontsize=17, fontweight="bold")
    fig.text(.075, .90, "Five repetitions per configuration · fixed allocation · job 43119", fontsize=10.5, color=GRAY)
    med, errors = error_bounds([row[1:] for row in STRONG])
    axes[0].axhspan(BASELINE["min_s"], BASELINE["max_s"], color="#CDD3D9", alpha=.35)
    axes[0].axhline(BASELINE["median_s"], color=GRAY, linestyle="--", linewidth=1.3, label="Sequential median: 98.04 s")
    axes[0].errorbar(UNITS, med, yerr=errors, color=BLUE, marker="o", capsize=4,
                     linewidth=2, label="Dask median and min–max")
    axes[0].scatter([8], [med[3]], color=ORANGE, s=60, zorder=5)
    axes[0].annotate("Fastest: 8 threads\n35.82 s", xy=(8, med[3]), xytext=(8, 17),
                     ha="center", color=ORANGE, fontsize=10, fontweight="bold")
    axes[0].set_ylabel("Analysis runtime (seconds)")
    axes[0].set_ylim(0, 115)
    axes[0].legend(loc="upper right", frameon=False, fontsize=8.7)
    speed = BASELINE["median_s"] / med
    speed_low = BASELINE["median_s"] / np.array([row[3] for row in STRONG])
    speed_high = BASELINE["median_s"] / np.array([row[2] for row in STRONG])
    axes[1].plot(UNITS, UNITS, linestyle="--", color="#919AA3", label="Ideal linear scaling")
    axes[1].errorbar(UNITS, speed, yerr=np.vstack((speed - speed_low, speed_high - speed)),
                     color=BLUE, marker="o", capsize=4, linewidth=2, label="Vs sequential median")
    axes[1].plot(UNITS, med[0] / med, color=ORANGE, marker="s", markersize=4,
                  linewidth=1.25, linestyle=":", label="Vs Dask 1-thread median")
    axes[1].set_yscale("log", base=2)
    axes[1].set_yticks([1, 2, 4, 8, 16, 32], ["1", "2", "4", "8", "16", "32"])
    axes[1].set_ylim(.8, 38)
    axes[1].set_ylabel("Speedup (log scale)")
    axes[1].legend(loc="upper left", frameon=False, fontsize=8.7)
    for ax in axes:
        log_units(ax)
        ax.set_xlabel("Dask task threads (one process)")
        panel_style(ax)
    finish(fig, "dask_strong_scaling.png",
           "Job 43119 reserved 64 logical CPUs / 32 GiB; active threads used distinct physical cores. Both references were measured in this job.\n"
           "Bars show observed runtime min–max; speedup bars divide the fixed sequential median by runtime extrema. These are not confidence intervals.")


def weak_figure():
    fig, axes = plt.subplots(1, 2, figsize=(11.6, 5.1))
    fig.suptitle("Weak scaling: four months per parallel unit", x=.075, ha="left", y=.985, fontsize=17, fontweight="bold")
    fig.text(.075, .90, "Pool processes (spawn), job 43186 · Dask threads, job 43132", fontsize=10.5, color=GRAY)
    for label, rows, color in [("Dask threads", DASK_WEAK, BLUE), ("Pool processes (spawn)", POOL_WEAK, TEAL)]:
        med, errors = error_bounds([row[2:5] for row in rows])
        axes[0].errorbar(UNITS, med, yerr=errors, color=color, marker="o", capsize=4, linewidth=2, label=label)
        efficiency = np.array([row[6] for row in rows]) * 100
        axes[1].plot(UNITS, efficiency, color=color, marker="o", linewidth=2, label=label)
        axes[1].annotate(f"{efficiency[-1]:.1f}%", (32, efficiency[-1]), xytext=(-8, 9),
                         textcoords="offset points", ha="right", color=color, fontweight="bold", fontsize=10)
    axes[0].set_ylabel("Analysis runtime (seconds)")
    axes[0].set_ylim(0, 44)
    axes[0].legend(loc="upper left", frameon=False, fontsize=9)
    axes[0].annotate("1-process maximum: 11.93 s", xy=(1, POOL_WEAK[0][4]), xytext=(1.35, 14),
                     fontsize=8.7, color=TEAL, arrowprops={"arrowstyle": "-", "color": TEAL})
    axes[1].axhline(100, color="#919AA3", linestyle="--", linewidth=1.2, label="Ideal: 100%")
    axes[1].set_ylabel("Weak efficiency: T(1) / T(W) × 100%")
    axes[1].set_ylim(0, 111)
    axes[1].legend(loc="lower left", frameon=False, fontsize=8.7)
    for ax in axes:
        log_units(ax, months=True)
        ax.set_xlabel("Parallel units (months in parentheses)")
        panel_style(ax)
    finish(fig, "weak_scaling_comparison.png",
           "Separate jobs, not a paired comparison; each sweep reserved 64 logical CPUs / 32 GiB. Five repetitions; runtime bars show observed min–max.\n"
           "Monthly workloads are approximate: CSV GB per unit rose from 0.354 to 0.3974 (+12.3%). Every reported observation is retained.")


def parquet_figure():
    fig, axes = plt.subplots(1, 2, figsize=(11.6, 5.1))
    fig.suptitle("Parquet: repeated-analysis benefit and conversion cost", x=.075, ha="left", y=.985, fontsize=16.5, fontweight="bold")
    fig.text(.075, .90, "132 months · five CSV/Parquet pairs · job 43153", fontsize=10.5, color=GRAY)
    rows = [FORMATS["csv"], FORMATS["parquet"]]
    med, errors = error_bounds([(row["median_s"], row["min_s"], row["max_s"]) for row in rows])
    bars = axes[0].bar([0, 1], med, color=[GRAY, TEAL], width=.58, zorder=2)
    axes[0].errorbar([0, 1], med, yerr=errors, fmt="none", ecolor="#28333D", capsize=6, zorder=3)
    for bar, value in zip(bars, med):
        axes[0].text(bar.get_x() + bar.get_width()/2, value / 2, f"{value:.2f} s", ha="center", va="center",
                     color="white", fontsize=12, fontweight="bold")
    axes[0].set_xticks([0, 1], ["CSV", "Parquet"])
    axes[0].set_ylabel("Analysis runtime (seconds)")
    axes[0].set_ylim(0, 115)
    axes[0].set_xlabel("Same 14-column analysis; writing excluded")
    axes[0].set_title(f"Parquet speedup: {med[0]/med[1]:.2f}×", fontsize=11, loc="left")
    n = np.arange(0, 9)
    csv_cost = n * med[0]
    parquet_cost = CONVERSION_S + n * med[1]
    break_even = math.ceil(CONVERSION_S / (med[0] - med[1]))
    axes[1].plot(n, csv_cost, color=GRAY, marker="o", markersize=4, label="CSV analyses")
    axes[1].plot(n, parquet_cost, color=TEAL, marker="o", markersize=4, label="Conversion + Parquet analyses")
    axes[1].axvline(break_even, color=TEAL, linestyle="--", linewidth=1, alpha=.7)
    axes[1].annotate("Estimated break-even:\n3 analyses", (break_even, parquet_cost[break_even]),
                     xytext=(3.6, 120), color=TEAL, fontsize=9.5, fontweight="bold",
                     arrowprops={"arrowstyle": "->", "color": TEAL})
    axes[1].set_xlabel("Number of repeated analyses")
    axes[1].set_ylabel("Cumulative time from medians (seconds)")
    axes[1].set_title(f"One-time conversion: {CONVERSION_S:.2f} s", fontsize=11, loc="left")
    axes[1].set_xticks(n)
    axes[1].set_xlim(0, 8.3)
    axes[1].set_ylim(0, 730)
    axes[1].legend(loc="upper left", frameon=True, facecolor="white", edgecolor="white", framealpha=1, fontsize=8.7)
    for ax in axes:
        panel_style(ax)
    finish(fig, "parquet_benchmark.png",
           "Two logical CPUs / 1 GiB; analysis = loading + computation + combination. Bars show observed min–max over five runs; cumulative costs are estimates.\n"
           "13.157 GB source CSV (36 columns) → 0.305 GB Parquet (14 analysis columns): the size change includes column selection and compression.")


def main():
    OUT.mkdir(parents=True, exist_ok=True)
    plt.rcParams.update({"font.family": "DejaVu Sans", "font.size": 10,
                         "axes.titlesize": 11, "axes.labelsize": 10,
                         "xtick.labelsize": 9, "ytick.labelsize": 9,
                         "savefig.facecolor": "white"})
    evidence = load_actual_evidence()
    records = aggregates()
    fields = ["experiment", "method", "job_id", "parallel_units", "unit_type", "months", "repetitions",
              "median_s", "min_s", "max_s", "reference_kind", "reference_median_s",
              "speedup_vs_sequential", "speedup_vs_own_one_unit", "weak_efficiency", "csv_gb_per_unit", "provenance"]
    with (OUT / "benchmark_aggregates.csv").open("w", newline="", encoding="utf-8") as stream:
        writer = csv.DictWriter(stream, fieldnames=fields)
        writer.writeheader()
        writer.writerows(records)
    provenance = {
        "source": "Received raw cluster timing CSVs, saved summaries, conditions, conversion manifest and job logs; cross-checked against terminal pastes",
        "date": "2026-12-06",
        "raw_individual_run_csv_received": True,
        "raw_rows": {name: len(rows) for name, rows in evidence["rows"].items()},
        "raw_rows_total": sum(len(rows) for rows in evidence["rows"].values()),
        "raw_correctness": "PASS for all 165 received timing rows",
        "all_groups_have_five_repetitions": True,
        "saved_summary_recomputation": "Every course summary CSV/JSON numeric field, including quartiles and derived metrics, independently agrees with raw timings",
        "pool_worker_placement_records_checked": evidence["pool_placement_records"],
        "pool_worker_initializations_checked": evidence["pool_worker_initializations_checked"],
        "scope": "Actual university-cluster aggregate results; not local pilot results",
        "aggregation": "Median, observed minimum and maximum of five runs per configuration",
        "hardware": {"verified_node_from_raw_rows_and_conditions": "haskell", "model_from_received_job_logs": "AMD EPYC 9755 128-Core Processor",
                     "logical_cpus_per_physical_core": 2},
        "allocation": {"dask_strong_43119": {"logical_cpus": 64, "memory_gib": 32, "fixed_for_entire_sweep": True},
                       "dask_weak_43132": {"logical_cpus": 64, "memory_gib": 32, "fixed_for_entire_sweep": True},
                       "pool_weak_43186": {"logical_cpus": 64, "memory_gib": 32, "fixed_for_entire_sweep": True,
                                           "process_start_method": "spawn", "sacct_batch_MaxRSS_reported": "13865536K"},
                       "paired_formats_43153": {"logical_cpus": 2, "memory_gib": 1,
                                                "sacct_batch_MaxRSS_reported": "545820K"}},
        "important_limits": [
            "Weak methods ran in separate jobs, not as a paired method comparison.",
            "Four months per parallel unit is approximate weak scaling; reported CSV GB per unit vary by 12.26% from first to last configuration.",
            "Min/max values are observed run extrema, not confidence intervals.",
            "Pool startup includes explicit spawn/import/initialization and differs from the older archived fork-based pool series.",
            "Source CSV stores 36 columns; projected Parquet stores the 14 analysis columns. Storage reduction includes projection and compression.",
            "Untimed pre-reading does not establish a cold cache or guarantee resident cache contents.",
            "The 13.157 GB source dataset fits within each new 32 GiB scaling allocation; workload qualification must not claim otherwise.",
            "Pool one-process range includes the 11.931 s observation. Its recorded startup was 9.353 s versus 0.937–0.983 s in later repetitions; the underlying cause of slow startup is not established.",
            "Git commit identity was not established; the Parquet output explicitly reports archive_snapshot_no_git.",
        ],
        "cluster_conditions": evidence["conditions"],
        "evidence_sha256": {str(path.relative_to(OUT)): hashlib.sha256(path.read_bytes()).hexdigest()
                            for path in sorted(EVIDENCE.rglob("*")) if path.is_file()},
    }
    conversion = {
        "job_id": "43153", "months": 132, "conversion_s": CONVERSION_S,
        "source_csv_gb": SOURCE_GB, "projected_parquet_gb": PARQUET_GB,
        "source_column_count": 36, "projected_analysis_column_count": 14,
        "size_ratio_includes_projection": SOURCE_GB / PARQUET_GB,
        "median_saving_s_per_analysis": FORMATS["csv"]["median_s"] - FORMATS["parquet"]["median_s"],
        "parquet_speedup": FORMATS["csv"]["median_s"] / FORMATS["parquet"]["median_s"],
        "estimated_break_even_analyses": math.ceil(CONVERSION_S / (FORMATS["csv"]["median_s"] - FORMATS["parquet"]["median_s"])),
        "break_even_definition": "ceil(one-time conversion_s / (CSV median analysis_s - Parquet median analysis_s))",
        "runtime_definition": "loading + computation + combination; output writing recorded separately",
        "baseline_source_sha256_from_job_output": "053bc4b8f95372171536ec1b640207eb51ac988fcd98a0f04199c304dd2bf706",
        "parquet_benchmark_sha256_from_job_output": "5c1318e893e2a0510da1e42131fef31c2a8c6c2ffeece46752a3aed1aabc5e52",
    }
    (OUT / "benchmark_aggregates.json").write_text(json.dumps({"provenance": provenance, "aggregates": records,
                                                               "parquet_conversion": conversion}, indent=2) + "\n")
    phases = phase_summaries(evidence)
    pool_w1 = [row for row in evidence["rows"]["pool_weak"] if row["version"] == "pool_processes" and row["workers"] == "1"]
    phase_evidence = {
        "source": "Independently computed from received raw timing CSVs",
        "phase_medians": phases,
        "pool_one_process_all_repetitions": [{name: row[name] for name in ["repetition", "pool_start_s", "work_s", "shutdown_s", "combine_s", "total_s", "load_1min_before", "load_1min_after"]} for row in pool_w1],
        "interpretation_limits": [
            "Parallel read_s and compute_s are sums of task elapsed times, not wall stages or CPU seconds.",
            "Sequential read_s includes parsing and type conversion; it is not pure disk I/O.",
            "Each phase median is independent; their sum need not equal median total.",
            "Recorded stages identify startup as the slow part of the one-process outlier; the underlying startup cause still requires evidence.",
        ],
    }
    (OUT / "phase_comparisons.json").write_text(json.dumps(phase_evidence, indent=2) + "\n")
    strong_figure()
    weak_figure()
    parquet_figure()
    validation = {
        "status": "PASS", "date": "2026-12-06", "source": "Received raw university-cluster CSV/JSON/log evidence",
        "aggregate_rows": len(records), "raw_rows": provenance["raw_rows"], "raw_rows_total": provenance["raw_rows_total"],
        "checks": {"raw_correctness": "PASS for all 165 timing rows", "five_repetitions_per_group": "PASS for all 33 groups",
                   "saved_csv_json_summaries_recomputed": "PASS for all numeric fields",
                   "terminal_paste_values_cross_checked": "PASS for all 21 plotted aggregates",
                   "median_within_observed_min_max": "PASS for all 21 plotted rows",
                   "speedups_and_weak_efficiencies_recomputed": "PASS", "parquet_conversion_manifest": "PASS: 132 files, byte totals and 14 columns",
                   "parquet_pair_order": "PASS: CSV-first and Parquet-first alternate over five pairs",
                   "parquet_break_even_recomputed": "PASS: 3 analyses", "node_and_allocations": "PASS: haskell, fixed 64 CPU/32 GiB scaling; 2 CPU/1 GiB formats",
                   "native_arrow_thread_limits": "PASS: recorded pools limited to one", "pool_worker_placements": "PASS: 30 runs, 315 worker initializations, distinct assigned CPUs and recorded single-CPU affinity",
                   "visual_inspection": "PASS: all three rendered figures inspected; recomputed plotted values equal previously inspected values",
                   "no_confidence_intervals": True, "no_fabricated_individual_runs": True,
                   "storage_projection_disclosed": True, "separate_weak_jobs_disclosed": True,
                   "pool_one_process_maximum_retained": True},
        "figures": ["dask_strong_scaling.png", "weak_scaling_comparison.png", "parquet_benchmark.png"],
        "source_evidence_files": len(provenance["evidence_sha256"]),
        "limits": ["Timing correctness labels record the cluster's executed equivalence checks; the original analytical tables and 13-GB input data are not included in this compact evidence bundle.",
                   "Raw timing receipt does not establish a Git commit or satisfy the separate fresh-clone requirement."],
    }
    (OUT / "figure_validation.json").write_text(json.dumps(validation, indent=2) + "\n")
    print(json.dumps({"aggregate_rows": len(records), "figures": ["dask_strong_scaling.png", "weak_scaling_comparison.png", "parquet_benchmark.png"],
                      "best_dask_threads": 8, "best_dask_speedup_vs_sequential": BASELINE["median_s"] / STRONG[3][1],
                      "pool_weak_efficiency_32": POOL_WEAK[-1][6], "dask_weak_efficiency_32": DASK_WEAK[-1][6],
                      "parquet_speedup": conversion["parquet_speedup"], "break_even": conversion["estimated_break_even_analyses"]}, indent=2))


if __name__ == "__main__":
    main()

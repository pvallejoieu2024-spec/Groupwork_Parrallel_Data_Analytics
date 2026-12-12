"""
DuckDB version of the congestion analysis.

Same analysis and same output tables as jobs/baseline_congestion2.py,
but the work on each month is done by DuckDB, an in-process SQL
database that reads CSV files and runs queries with several threads.

How it works (same structure as the baseline, so the times compare):
    for each month, in date order:
        1. READ:    DuckDB loads the 14 needed columns of the CSV into a
                    temporary table (in parallel).
        2. COMPUTE: SQL queries reduce the month to the same small tables
                    of whole-number totals as the baseline.
    then the monthly tables are added up and turned into rates with the
    baseline's own functions (combine, finalize), so both versions compute
    the final numbers in exactly the same way.

Parallelism: DuckDB splits each query over --threads threads.
Memory: DuckDB is limited to --memory-limit (it writes to disk above it).

Usage:
    python jobs/duckdb_congestion.py --months 132 --threads 8 --repetition 1
"""

import argparse
import datetime
import os
import socket
import sys
import tempfile
import time
from pathlib import Path

import duckdb

sys.path.insert(0, str(Path(__file__).resolve().parent))
import baseline_congestion2 as base  # noqa: E402


# ============================================================
# 1. CONFIGURATION
# ============================================================

# Types of the 14 columns we read (the same columns as the baseline).
# Codes and dates as text; all numbers as DOUBLE (BTS stores them as
# decimals such as "1.00").
TYPES = {
    "FL_DATE": "VARCHAR",
    "DAY_OF_WEEK": "INTEGER",
    "OP_UNIQUE_CARRIER": "VARCHAR",
    "ORIGIN": "VARCHAR",
    "CRS_DEP_TIME": "DOUBLE",
    "DEP_DELAY": "DOUBLE",
    "DEP_DEL15": "DOUBLE",
    "TAXI_OUT": "DOUBLE",
    "CANCELLED": "DOUBLE",
    "CARRIER_DELAY": "DOUBLE",
    "WEATHER_DELAY": "DOUBLE",
    "NAS_DELAY": "DOUBLE",
    "SECURITY_DELAY": "DOUBLE",
    "LATE_AIRCRAFT_DELAY": "DOUBLE",
}

TYPES_SQL = "{" + ", ".join(f"'{c}': '{t}'" for c, t in TYPES.items()) + "}"

# What each valid departure adds to the totals (same as the baseline's
# FULL_AGG). Minutes are whole numbers in BTS; empty means 0 minutes.
MEASURES = {
    "valid_departures": "1",
    "delayed_flights": "DEP_DEL15",
    "dep_delay_min": "round(COALESCE(DEP_DELAY, 0))",
    "taxi_out_min": "round(COALESCE(TAXI_OUT, 0))",
    "taxi_out_flights": "CAST(TAXI_OUT IS NOT NULL AS INTEGER)",
    **{
        name: f"round(COALESCE({col}, 0))"
        for col, name in base.CAUSES.items()
    },
}

FULL = list(MEASURES)   # all totals
SHORT = FULL[:3]        # valid_departures, delayed_flights, dep_delay_min


def level_sql(column):
    """SQL for the congestion level (same bins as the baseline's pd.cut)."""

    cases = " ".join(
        f"WHEN {column} <= {upper} THEN '{label}'"
        for upper, label in zip(
            base.CONGESTION_BINS[1:], base.CONGESTION_LABELS
        )
    )
    return f"CASE {cases} END"


def sums(names):
    """SQL that sums the given totals as whole numbers."""

    return ", ".join(f"CAST(SUM({n}) AS BIGINT) AS {n}" for n in names)


# ============================================================
# 2. SQL QUERIES FOR ONE MONTH
# ============================================================

# Prepare the month: scheduled hour, flights in the same airport-date-hour
# (cancelled ones included), congestion level and valid departures.
# Totals are 0 for flights that are not valid departures, so every table
# below is a plain SUM.
PREPARE_SQL = f"""
CREATE OR REPLACE TEMP TABLE flights AS
WITH with_hour AS (
    SELECT *, CAST(floor(CRS_DEP_TIME / 100) AS INTEGER) AS HOUR
    FROM month
    WHERE FL_DATE IS NOT NULL
      AND ORIGIN IS NOT NULL
      AND CRS_DEP_TIME IS NOT NULL
),
counted AS (
    SELECT *,
        COUNT(*) OVER (PARTITION BY FL_DATE, ORIGIN, HOUR) AS FLIGHTS_IN_HOUR,
        COALESCE(CANCELLED = 0 AND DEP_DEL15 IN (0, 1), false) AS VALID
    FROM with_hour
    WHERE HOUR BETWEEN 0 AND 23
)
SELECT
    FL_DATE, ORIGIN, HOUR, OP_UNIQUE_CARRIER, DAY_OF_WEEK, VALID,
    {level_sql("FLIGHTS_IN_HOUR")} AS LEVEL,
    {", ".join(
        f"CAST(CASE WHEN VALID THEN {expr} ELSE 0 END AS BIGINT) AS {name}"
        for name, expr in MEASURES.items()
    )}
FROM counted
"""

# A. Per airport and hour
AIRPORT_HOUR_SQL = f"""
SELECT ORIGIN, HOUR, COUNT(*) AS scheduled_flights, {sums(FULL)}
FROM flights
GROUP BY ORIGIN, HOUR
"""

# C. Per congestion level: first one row per airport-date-hour, then
#    count those rows and add their totals per level
BY_LEVEL_SQL = f"""
WITH adh AS (
    SELECT ANY_VALUE(LEVEL) AS LEVEL, {sums(FULL)}
    FROM flights
    GROUP BY FL_DATE, ORIGIN, HOUR
)
SELECT LEVEL, COUNT(*) AS airport_date_hours, {sums(FULL)}
FROM adh
WHERE LEVEL IS NOT NULL
GROUP BY LEVEL
"""

# D. Per airline and congestion level (valid departures only)
CARRIER_LEVEL_SQL = f"""
SELECT OP_UNIQUE_CARRIER, LEVEL, {sums(SHORT)}
FROM flights
WHERE VALID AND LEVEL IS NOT NULL
GROUP BY OP_UNIQUE_CARRIER, LEVEL
"""

# E. Per day of week and congestion level (valid departures only)
WEEKDAY_LEVEL_SQL = f"""
SELECT DAY_OF_WEEK, LEVEL, {sums(SHORT)}
FROM flights
WHERE VALID AND LEVEL IS NOT NULL
GROUP BY DAY_OF_WEEK, LEVEL
"""

# F. Sums for the correlation between flights in an airport-date-hour (x)
#    and the share of its valid departures that were delayed (y)
CORR_SQL = """
WITH adh AS (
    SELECT CAST(COUNT(*) AS DOUBLE) AS x,
           CAST(SUM(delayed_flights) AS DOUBLE) / SUM(valid_departures) AS y
    FROM flights
    GROUP BY FL_DATE, ORIGIN, HOUR
    HAVING SUM(valid_departures) > 0
)
SELECT COUNT(*) AS n, SUM(x) AS sx, SUM(y) AS sy,
       SUM(x * x) AS sxx, SUM(y * y) AS syy, SUM(x * y) AS sxy
FROM adh
"""


# ============================================================
# 3. READ AND PROCESS ONE MONTH
# ============================================================

def read_month(con, path):
    """Load the 14 needed columns of one monthly CSV into DuckDB."""

    columns = ", ".join(TYPES)
    con.execute(f"""
        CREATE OR REPLACE TEMP TABLE month AS
        SELECT {columns}
        FROM read_csv('{path}', header = true, types = {TYPES_SQL})
    """)


def process_month(con):
    """Reduce the month to the same small tables as the baseline."""

    con.execute(PREPARE_SQL)

    def table(sql, index):
        return con.sql(sql).df().set_index(index).astype("int64")

    return {
        "airport_hour": table(AIRPORT_HOUR_SQL, ["ORIGIN", "HOUR"]),
        "by_level": table(BY_LEVEL_SQL, "LEVEL"),
        "carrier_level": table(
            CARRIER_LEVEL_SQL, ["OP_UNIQUE_CARRIER", "LEVEL"]
        ),
        "weekday_level": table(WEEKDAY_LEVEL_SQL, ["DAY_OF_WEEK", "LEVEL"]),
        "corr_sums": con.sql(CORR_SQL).df().iloc[0],
    }


# ============================================================
# 4. RUN THE WHOLE ANALYSIS
# ============================================================

def run_duckdb(files, threads, memory_limit):
    """Run the analysis with DuckDB and record execution times."""

    total_start = time.perf_counter()

    file_order = os.environ.get(
        "DUCKDB_FILE_ORDER", "chronological"
    )

    if file_order == "largest-first":
        files = sorted(
            files,
            key=lambda path: Path(path).stat().st_size,
            reverse=True
        )
    elif file_order != "chronological":
        raise ValueError(f"Unknown file order: {file_order}")

    # In-memory database inside this Python process. The thread count and
    # the memory limit MUST be set: by default DuckDB uses every core and
    # 80% of the RAM of the whole node, not what Slurm gave the job.
    con = duckdb.connect()
    con.execute(f"SET threads = {threads}")
    con.execute(f"SET memory_limit = '{memory_limit}'")
    spill = Path(tempfile.gettempdir()) / f"duckdb_{os.getpid()}"
    con.execute(f"SET temp_directory = '{spill}'")

    partials = []
    read_time = 0.0
    compute_time = 0.0

    for path in files:

        start = time.perf_counter()
        read_month(con, path)
        read_time += time.perf_counter() - start

        start = time.perf_counter()
        partials.append(process_month(con))
        compute_time += time.perf_counter() - start

    con.close()

    # Same combination and final rates as the baseline
    start = time.perf_counter()
    results, corr = base.finalize(base.combine(partials))
    combine_time = time.perf_counter() - start

    total_time = time.perf_counter() - total_start

    times = {
        "read_s": round(read_time, 3),
        "compute_s": round(compute_time, 3),
        "combine_s": round(combine_time, 3),
        "total_s": round(total_time, 3),
    }

    return results, corr, times


# ============================================================
# 5. MAIN
# ============================================================

def default_memory_limit():
    """75% of the job's memory (the rest is for Python and pandas)."""

    slurm_mib = os.environ.get("SLURM_MEM_PER_NODE")
    if slurm_mib:
        return f"{int(int(slurm_mib) * 0.75)}MiB"
    return "1GB"


def main():
    parser = argparse.ArgumentParser(description="DuckDB congestion analysis")
    parser.add_argument("--data-dir", type=Path, default=base.DEFAULT_DATA_DIR)
    parser.add_argument("--first-year", type=int, default=base.FIRST_YEAR)
    parser.add_argument("--last-year", type=int, default=base.LAST_YEAR)
    parser.add_argument("--months", type=int, default=132)
    parser.add_argument("--threads", type=int, required=True)
    parser.add_argument("--memory-limit", default=default_memory_limit())
    parser.add_argument("--repetition", type=int, default=1)
    parser.add_argument(
        "--results-dir", type=Path, default=base.PROJECT_ROOT / "results"
    )
    args = parser.parse_args()

    files = base.list_month_files(
        args.data_dir.expanduser(), args.months,
        args.first_year, args.last_year
    )

    load_before = round(os.getloadavg()[0], 2)

    results, corr, times = run_duckdb(files, args.threads, args.memory_limit)

    csv_gb = base.csv_size_gb(files)

    base.save_tables(args.results_dir, args.months, results, corr,
                     prefix="duckdb")

    base.save_timing(args.results_dir / "timings_duckdb.csv", {
        "version": "duckdb",
        "threads": args.threads,
        "months": args.months,
        "csv_gb": csv_gb,
        "repetition": args.repetition,
        **times,
        "throughput_gb_s": round(csv_gb / times["total_s"], 3),
        "peak_mem_mib": base.peak_memory_mib(),
        "memory_limit": args.memory_limit,
        "cpus_available": base.cpus_available(),
        "node": socket.gethostname(),
        "job_id": os.environ.get("SLURM_JOB_ID", "local"),
        "load_1min_before": load_before,
        "load_1min_after": round(os.getloadavg()[0], 2),
        "date": datetime.datetime.now().isoformat(timespec="seconds"),
    })

    print(f"duckdb  threads={args.threads:>2}  months={args.months}  "
          f"rep={args.repetition}  total={times['total_s']:.2f}s  "
          f"(read {times['read_s']:.2f}s, compute {times['compute_s']:.2f}s)  "
          f"peak {base.peak_memory_mib()} MiB")


if __name__ == "__main__":
    main()
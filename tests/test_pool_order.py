"""
The order in which the pool gets the months must not change the results.

Builds three small months of different sizes (so "largest first" really
changes the order), runs jobs/parallel_pool.py with --order chronological
and with --order largest-first, and checks that every saved table is equal.

Run:  python -m pytest tests/test_pool_order.py -v
"""

import random
import subprocess
import sys
from pathlib import Path

import pandas as pd

ROOT = Path(__file__).resolve().parents[1]

HEADER = ("FL_DATE,DAY_OF_WEEK,OP_UNIQUE_CARRIER,ORIGIN,CRS_DEP_TIME,DEP_DELAY,"
          "DEP_DEL15,TAXI_OUT,CANCELLED,CARRIER_DELAY,WEATHER_DELAY,NAS_DELAY,"
          "SECURITY_DELAY,LATE_AIRCRAFT_DELAY")

# Month name, month number, number of flights (February is the largest)
MONTHS = [("January", 1, 30), ("February", 2, 300), ("March", 3, 120)]


def make_month(month, n_rows, rng):
    rows = []
    for _ in range(n_rows):
        day = rng.randint(1, 28)
        delay = rng.randint(-10, 90)
        cancelled = 1 if rng.random() < 0.05 else 0
        late = 1 if delay >= 15 else 0
        causes = f"{delay}.00,0.00,0.00,0.00,0.00" if late else ",,,,"
        rows.append(
            f"2015-{month:02d}-{day:02d},{rng.randint(1, 7)},"
            f"{rng.choice(['AA', 'BB', 'CC'])},{rng.choice(['AAA', 'BBB', 'CCC'])},"
            f"{rng.randint(5, 22):02d}{rng.choice(['00', '30'])},"
            f"{'' if cancelled else f'{delay}.00'},{'' if cancelled else f'{late}.00'},"
            f"{rng.randint(5, 30)}.00,{cancelled}.00,{causes}"
        )
    return "\n".join([HEADER, *rows]) + "\n"


def run_pool(data_dir, order, results_dir):
    subprocess.run(
        [sys.executable, str(ROOT / "jobs" / "parallel_pool.py"),
         "--data-dir", str(data_dir), "--months", "3",
         "--first-year", "2015", "--last-year", "2015",
         "--workers", "2", "--order", order,
         "--results-dir", str(results_dir)],
        check=True, capture_output=True,
    )


def test_order_does_not_change_results(tmp_path):
    rng = random.Random(42)
    data = tmp_path / "raw"
    (data / "2015").mkdir(parents=True)
    for name, number, n_rows in MONTHS:
        (data / "2015" / f"BTS_Flights_{name}_2015.csv").write_text(
            make_month(number, n_rows, rng))

    run_pool(data, "chronological", tmp_path / "chronological")
    run_pool(data, "largest-first", tmp_path / "largest-first")

    tables = sorted(p.name for p in (tmp_path / "chronological").glob("pool_*.csv"))
    assert len(tables) == 5
    for name in tables:
        a = pd.read_csv(tmp_path / "chronological" / name)
        b = pd.read_csv(tmp_path / "largest-first" / name)
        pd.testing.assert_frame_equal(a, b, check_exact=False, rtol=1e-9)
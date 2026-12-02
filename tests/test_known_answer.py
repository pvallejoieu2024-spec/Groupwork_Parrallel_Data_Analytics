"""
Known-answer test (brief, Section 3.2): run the baseline and the process
pool on a tiny hand-made dataset whose results were computed by hand.

Run from the repository root (no data download needed, takes ~2 s):
    python -m pytest tests/test_known_answer.py -v

THE DATASET (2 months, 2015)

January 2015 (2015-01-01 is a Thursday, DAY_OF_WEEK = 4)
  #  airport carrier  sched.  DEP_DELAY DEL15 TAXI_OUT CANCELLED  causes (min)
  1  AAA     AA       08:00   20        1     10       0          carrier 5, NAS 10, late aircraft 5
  2  AAA     AA       08:30   -3        0     12       0          -
  3  AAA     AA       08:45   -         -     -        1          (cancelled)
  4  BBB     BB       14:00    0        0     -        0          (taxi-out missing)
  5  CCC     CC       24:00   99        1     5        0          (hour 24: invalid, dropped)
February 2015 (2015-02-02 is a Monday, DAY_OF_WEEK = 1)
  6  AAA     AA       08:15    5        0     20       0          -

EXPECTED RESULTS (by hand)
Congestion = flights SCHEDULED (cancelled included) from one airport in one
hour of one day:  AAA 2015-01-01 08h -> 3 (level "3-5"),
                  BBB 2015-01-01 14h -> 1 (level "1-2"),
                  AAA 2015-02-02 08h -> 1 (level "1-2").
Valid departures = not cancelled and DEL15 in {0, 1}: flights 1, 2, 4, 6.

airport_hour  AAA 8h: scheduled 4, valid 3, delayed 1, delay 20-3+5 = 22 min,
                      taxi-out 10+12+20 = 42 min over 3 flights (mean 14),
                      causes: carrier 5, NAS 10, late aircraft 5
                      -> delay share 1/3, mean delay 22/3,
                         cause shares 0.25 / 0.50 / 0.25
              BBB 14h: scheduled 1, valid 1, delayed 0, delay 0,
                       taxi-out known for 0 flights -> mean taxi-out NaN
              CCC: absent (invalid hour)
by_level      "1-2": 2 airport-date-hours, valid 2, delayed 0, delay 5 min
              "3-5": 1 airport-date-hour,  valid 2, delayed 1, delay 17 min
carrier_level (AA, "3-5"): 2 / 1 / 17   (AA, "1-2"): 1 / 0 / 5   (BB, "1-2"): 1 / 0 / 0
weekday_level (4, "3-5"): 2 / 1 / 17    (4, "1-2"): 1 / 0 / 0    (1, "1-2"): 1 / 0 / 5
correlation   x = flights scheduled, y = delay share, per airport-date-hour
              with departures: (3, 1/2), (1, 0), (1, 0)  ->  r = 1 exactly
"""

import math
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "jobs"))
import baseline_congestion2 as base  # noqa: E402
import parallel_pool  # noqa: E402

HEADER = ("FL_DATE,DAY_OF_WEEK,OP_UNIQUE_CARRIER,ORIGIN,CRS_DEP_TIME,DEP_DELAY,"
          "DEP_DEL15,TAXI_OUT,CANCELLED,CARRIER_DELAY,WEATHER_DELAY,NAS_DELAY,"
          "SECURITY_DELAY,LATE_AIRCRAFT_DELAY")

JANUARY = [
    "2015-01-01,4,AA,AAA,0800,20.00,1.00,10.00,0.00,5.00,0.00,10.00,0.00,5.00",
    "2015-01-01,4,AA,AAA,0830,-3.00,0.00,12.00,0.00,,,,,",
    "2015-01-01,4,AA,AAA,0845,,,,1.00,,,,,",
    "2015-01-01,4,BB,BBB,1400,0.00,0.00,,0.00,,,,,",
    "2015-01-01,4,CC,CCC,2400,99.00,1.00,5.00,0.00,99.00,0.00,0.00,0.00,0.00",
]
FEBRUARY = [
    "2015-02-02,1,AA,AAA,0815,5.00,0.00,20.00,0.00,,,,,",
]


@pytest.fixture(scope="module")
def files(tmp_path_factory):
    root = tmp_path_factory.mktemp("raw")
    (root / "2015").mkdir()
    for name, rows in [("January", JANUARY), ("February", FEBRUARY)]:
        (root / "2015" / f"BTS_Flights_{name}_2015.csv").write_text(
            "\n".join([HEADER, *rows]) + "\n")
    return base.list_month_files(root, 2, 2015, 2015)


@pytest.fixture(scope="module", params=["baseline", "pool"])
def output(request, files):
    if request.param == "baseline":
        results, corr, _ = base.run_baseline(files)
    else:
        results, corr, _ = parallel_pool.run_pool(files, 2)
    return results, corr


def row(table, key):
    return table.loc[key]


def test_airport_hour(output):
    table = output[0]["airport_hour"]
    assert sorted(map(str, table.index.get_level_values("ORIGIN"))) == ["AAA", "BBB"]

    aaa = row(table, ("AAA", 8))
    assert aaa["scheduled_flights"] == 4
    assert aaa["valid_departures"] == 3
    assert aaa["delayed_flights"] == 1
    assert aaa["dep_delay_min"] == 22
    assert aaa["taxi_out_min"] == 42 and aaa["taxi_out_flights"] == 3
    assert (aaa["carrier_delay_min"], aaa["nas_delay_min"], aaa["late_aircraft_delay_min"]) == (5, 10, 5)
    assert aaa["weather_delay_min"] == 0 and aaa["security_delay_min"] == 0
    assert aaa["delay_share"] == pytest.approx(1 / 3)
    assert aaa["mean_dep_delay_min"] == pytest.approx(22 / 3)
    assert aaa["mean_taxi_out_min"] == pytest.approx(14)
    assert aaa["carrier_share"] == pytest.approx(0.25)
    assert aaa["nas_share"] == pytest.approx(0.50)
    assert aaa["late_aircraft_share"] == pytest.approx(0.25)

    bbb = row(table, ("BBB", 14))
    assert (bbb["scheduled_flights"], bbb["valid_departures"], bbb["delayed_flights"]) == (1, 1, 0)
    assert bbb["dep_delay_min"] == 0 and bbb["taxi_out_flights"] == 0
    assert math.isnan(bbb["mean_taxi_out_min"])


def test_by_level(output):
    table = output[0]["by_level"]
    low, mid = row(table, "1-2"), row(table, "3-5")
    assert (low["airport_date_hours"], low["valid_departures"],
            low["delayed_flights"], low["dep_delay_min"]) == (2, 2, 0, 5)
    assert (mid["airport_date_hours"], mid["valid_departures"],
            mid["delayed_flights"], mid["dep_delay_min"]) == (1, 2, 1, 17)


@pytest.mark.parametrize("table,key,expected", [
    ("carrier_level", ("AA", "3-5"), (2, 1, 17)),
    ("carrier_level", ("AA", "1-2"), (1, 0, 5)),
    ("carrier_level", ("BB", "1-2"), (1, 0, 0)),
    ("weekday_level", (4, "3-5"), (2, 1, 17)),
    ("weekday_level", (4, "1-2"), (1, 0, 0)),
    ("weekday_level", (1, "1-2"), (1, 0, 5)),
])
def test_group_tables(output, table, key, expected):
    r = row(output[0][table], key)
    assert (r["valid_departures"], r["delayed_flights"], r["dep_delay_min"]) == expected


def test_correlation(output):
    assert output[1] == pytest.approx(1.0)

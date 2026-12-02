"""
Download BTS flight data (2015–2025) as monthly, 36-column CSV files.

Dataset:
    US Bureau of Transportation Statistics (BTS)
    Reporting Carrier On-Time Performance

Period:
    January 2015 – December 2025
    11 years = 132 months

Usage (from repository root):

    # Test January 2015
    python3 data/download_flights.py --test

    # Download all months from 2015 to 2025
    python3 data/download_flights.py

    # Download only selected years
    python3 data/download_flights.py --start-year 2015 --end-year 2017

Output:
    data/OSPC_Flight_Data/raw/2015/BTS_Flights_January_2015.csv
    data/OSPC_Flight_Data/raw/2015/BTS_Flights_February_2015.csv
    ...
    data/OSPC_Flight_Data/raw/2025/BTS_Flights_December_2025.csv

Notes:
    - Existing nonempty files are skipped.
    - Raw data should NOT be committed to GitHub.
    - The data directory should be included in .gitignore.
"""

import argparse
import calendar
import csv
import io
import time
import urllib.error
import urllib.request
import zipfile

from pathlib import Path


# ============================================================
# CONFIGURATION
# ============================================================

START_YEAR = 2015
END_YEAR = 2025

BASE_URL = (
    "https://www.transtats.bts.gov/PREZIP/"
    "On_Time_Reporting_Carrier_On_Time_Performance_1987_present"
)


# ============================================================
# SELECTED COLUMNS
# ============================================================

COLUMNS = [
    "YEAR",
    "MONTH",
    "DAY_OF_MONTH",
    "DAY_OF_WEEK",
    "FL_DATE",
    "OP_UNIQUE_CARRIER",
    "TAIL_NUM",
    "OP_CARRIER_FL_NUM",
    "ORIGIN_AIRPORT_ID",
    "ORIGIN",
    "ORIGIN_CITY_NAME",
    "DEST_AIRPORT_ID",
    "DEST",
    "DEST_CITY_NAME",
    "CRS_DEP_TIME",
    "DEP_TIME",
    "DEP_DELAY",
    "DEP_DELAY_NEW",
    "DEP_DEL15",
    "TAXI_OUT",
    "TAXI_IN",
    "CRS_ARR_TIME",
    "ARR_TIME",
    "ARR_DELAY",
    "ARR_DELAY_NEW",
    "ARR_DEL15",
    "CANCELLED",
    "CANCELLATION_CODE",
    "DIVERTED",
    "CRS_ELAPSED_TIME",
    "DISTANCE",
    "CARRIER_DELAY",

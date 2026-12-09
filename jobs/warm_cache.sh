#!/bin/bash
# Read every monthly CSV file once, BEFORE any measurement, so that all the
# measured runs start with the files in the page cache ("warm").
#
# Why: in the pilot (job 38293, 26 Nov 2026) the baseline ran first and read
# the files from disk in 87.4 s, while the pool with one worker, which ran
# right after it in the same job, read them in 53.8 s. The computing time was
# the same (28.1 s vs 27.8 s). Without this step, whichever version runs first
# is penalised.
#
# CORRECTION (9 Dec 2026): the page cache counts against the job's memory
# limit. A job with 1 GiB keeps only about 0.7 GB of the 13 GB in its page
# cache (fincore, job 44056), so this step only makes the runs really warm
# in jobs with enough memory (the pool with many workers, W GiB). The
# difference seen in the pilot did not come from the job's page cache.
# See README, "Page cache and memory limit".
#
# The time of this first ("cold") read is printed in the job's .out file,
# as a measurement of reading the data from disk. It is not part of any
# timing in the results.
#
# Sourced by the job scripts after DATA is set:  source jobs/warm_cache.sh

echo "--- Warming the file cache: reading every CSV in $DATA once (not timed in the results) ---"
WARM_START=$(date +%s.%N)
WARM_BYTES=$(find "$DATA" -name 'BTS_Flights_*.csv' -print0 | xargs -0 cat | wc -c)
WARM_END=$(date +%s.%N)
python - "$WARM_START" "$WARM_END" "$WARM_BYTES" <<'PY'
import sys
start, end, size = float(sys.argv[1]), float(sys.argv[2]), int(sys.argv[3])
print(f"Cold read: {size / 1e9:.3f} GB in {end - start:.1f} s "
      f"({size / 1e9 / (end - start):.3f} GB/s)")
PY
echo "Load after warm-up (1/5/15m): $(cut -d' ' -f1-3 /proc/loadavg)"
echo "------------------------------------------------------------------------------------"

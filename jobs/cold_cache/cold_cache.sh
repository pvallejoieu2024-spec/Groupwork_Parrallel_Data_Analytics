
#!/bin/bash

# Request eviction of dataset files from the Linux page cache.
# No sudo or administrator privileges required.
# Run before each measured repetition.
# Cache preparation is excluded from benchmark runtime.

echo "--- Preparing cold cache for $DATA ---"

python - "${DATA:?DATA directory must be set}" <<'PY' || exit 1

import os
import sys
import time
from pathlib import Path

data_dir = Path(sys.argv[1])

if not data_dir.is_dir():
    raise NotADirectoryError(data_dir)

# Select CSV and Parquet files
files = sorted(
    p for p in data_dir.rglob("*")
    if p.is_file()
    and p.suffix.lower() in (".csv", ".parquet")
)

if not files:
    raise RuntimeError("No dataset files found")

start = time.perf_counter()
total_bytes = 0

# Request eviction from the page cache
for path in files:
    with open(path, "rb") as f:
        os.posix_fadvise(
            f.fileno(),
            0,
            0,
            os.POSIX_FADV_DONTNEED
        )

    total_bytes += path.stat().st_size

elapsed = time.perf_counter() - start

print(f"Files processed: {len(files)}")
print(f"Dataset size: {total_bytes / 1e9:.3f} GB")
print(f"Cache preparation time: {elapsed:.3f} s")
print("Cache eviction requested successfully")

PY

echo "Node load (1/5/15m): $(cut -d' ' -f1-3 /proc/loadavg)"
echo "--- Cold cache preparation completed ---"

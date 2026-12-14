#!/usr/bin/env bash
# Download the public data, build the road table and run every benchmark.
# Spark rows need Java 11 or 17: export JAVA_HOME before running.
set -euo pipefail
cd "$(dirname "$0")"
PY=${PYTHON:-python}
for s in 01_download_osm 02_download_aadt 03_build_roads 04_benchmark_formats 05_query_engines 06_join_points 07_run_log; do
  echo "== $s"
  "$PY" "$s.py"
done

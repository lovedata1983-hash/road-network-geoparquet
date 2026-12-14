"""Shared paths and helpers for the scripts in this folder."""
import pathlib
import platform
import time

ROOT = pathlib.Path(__file__).resolve().parents[1]
RAW = ROOT / 'data' / 'raw'        # downloads (gitignored)
OUT = ROOT / 'data' / 'out'        # built tables and benchmark files (gitignored)
SAMPLE = ROOT / 'data' / 'sample'  # the one small file kept in git
RESULTS = ROOT / 'results'         # benchmark tables kept in git
for p in (RAW, OUT, RESULTS):
  p.mkdir(parents=True, exist_ok=True)

# Projected CRS for distances in meters: California Albers (NAD83)
METRIC_CRS = 'EPSG:3310'
USER_AGENT = 'road-network-geoparquet/0.1 (+https://github.com/lovedata1983-hash/road-network-geoparquet)'


def timed(fn, repeat=1):
  """Run fn repeat times; return the last result and the median time in seconds."""
  times, result = [], None
  for _ in range(repeat):
    t = time.perf_counter()
    result = fn()
    times.append(time.perf_counter() - t)
  return result, round(sorted(times)[len(times) // 2], 3)


def machine():
  import subprocess
  try:
    cpu = subprocess.run(['sysctl', '-n', 'machdep.cpu.brand_string'], capture_output=True, text=True).stdout.strip()
    mem = int(subprocess.run(['sysctl', '-n', 'hw.memsize'], capture_output=True, text=True).stdout) // 2**30
    return f'{cpu}, {mem} GB RAM, {platform.platform()}'
  except Exception:
    return platform.platform()

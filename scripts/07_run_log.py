"""Write results/run_log.md: date, machine, library versions and data vintages for the numbers in the README.

  python scripts/07_run_log.py
"""
import json
import platform
import subprocess
import time
from importlib.metadata import version

import pyogrio

from common import RAW, RESULTS, machine

osm = json.loads((RAW / 'osm_roads.json').read_text())['osm3s']['timestamp_osm_base']
libs = ['geopandas', 'pyogrio', 'pyarrow', 'pandas', 'duckdb', 'h3', 'datasets', 'pyspark', 'apache-sedona', 'shapely']
java = subprocess.run(['java', '-version'], capture_output=True, text=True).stderr.splitlines()[:1]
(RESULTS / 'run_log.md').write_text(
  f"# Run log\n\n- Run: {time.strftime('%Y-%m-%d %H:%M %Z')}\n- Machine: {machine()}\n"
  f"- Python {platform.python_version()}; " + ', '.join(f'{x} {version(x)}' for x in libs) +
  f"; GDAL {pyogrio.__gdal_version_string__}\n- Java for Spark: {java[0] if java else 'not found'} (from JAVA_HOME if set)\n"
  f"- OpenStreetMap extract: Overpass API, data as of {osm}\n- HPMS: FHWA HPMS_FULL_CA_2024 feature service, LA County (county_id 37)\n"
  "- Hour-of-week profile: Seattle DOT Traffic Count Studies by Hour Bins (cos-data.seattle.gov g32r-fjzp), non-holiday studies\n")
print((RESULTS / 'run_log.md').read_text())

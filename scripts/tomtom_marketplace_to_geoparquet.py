"""Optional: read your own TomTom free sample tables on Databricks Marketplace and write GeoParquet.

This repo ships no TomTom data and no output of this script. To use it, get the free Traffic Stats and
Traffic Volumes samples from Databricks Marketplace into your workspace, then run this script with your own
SQL warehouse. It writes two files:

  road_speeds.parquet    one row per directional segment: 24 weekday hourly median, p15 and p85 speeds (mph)
  road_volumes.parquet   one row per directional segment: AADT, AADT by day and 168 hourly values (hour of
                         week, starting Monday 00:00 local time)

Join key: Traffic Volumes segment_id equals Traffic Stats dseg_id (the directional segment). Traffic Stats
segment_id is a different key. The segment ids in both tables can be 19 digits.

Environment variables (from your Databricks workspace):
  DATABRICKS_HOST          https://<workspace>.cloud.databricks.com
  DATABRICKS_TOKEN         a personal access token
  DATABRICKS_WAREHOUSE_ID  the SQL warehouse id

  python scripts/tomtom_marketplace_to_geoparquet.py --out data/tomtom \
      --bbox -118.67 33.70 -118.15 34.34 --start 2025-09-08 --end 2025-09-12

Catalog names default to the names the Marketplace listing suggests; pass --stats-catalog and
--volumes-catalog if you installed the samples under other names.
"""
import argparse
import io
import json
import os
import pathlib
import time
import urllib.error
import urllib.request

import geopandas as gpd
import pyarrow as pa
import pyarrow.ipc as ipc
import shapely

SPEEDS_SQL = """
WITH seg AS (
  SELECT dseg_id, segment_id, frc, street_name, speed_limit_kph, has_verified_speed, bearing_deg, length_m, h3_r9, geometry_wkt
  FROM {stats}.traffic_stats_batch.segments
  WHERE min_lon >= {xmin} AND max_lon <= {xmax} AND min_lat >= {ymin} AND max_lat <= {ymax} AND frc <= {max_frc}
),
h AS (
  SELECT h.dseg_id,
         from_utc_timestamp(timestamp(h.observation_date) + make_interval(0, 0, 0, 0, h.hour_utc, 0, 0), '{tz}') AS local_ts,
         h.median_speed_kph, h.speed_percentiles_kph
  FROM {stats}.traffic_stats_batch.hourly_stats h
  JOIN seg USING (dseg_id)
  WHERE h.observation_date BETWEEN date_sub('{start}', 1) AND date_add('{end}', 1)
),
wk AS (
  SELECT dseg_id, hour(local_ts) AS hr,
         avg(median_speed_kph) AS med_kph,
         avg(speed_percentiles_kph[2]) AS p15_kph,
         avg(speed_percentiles_kph[16]) AS p85_kph,
         count(*) AS days
  FROM h
  WHERE to_date(local_ts) BETWEEN '{start}' AND '{end}' AND dayofweek(local_ts) BETWEEN 2 AND 6
  GROUP BY dseg_id, hour(local_ts)
),
arr AS (
  SELECT dseg_id,
         transform(sequence(0, 23), x -> round(element_at(map_from_entries(collect_list(struct(hr, med_kph))), x) / 1.609344, 1)) AS weekday_median_mph,
         transform(sequence(0, 23), x -> round(element_at(map_from_entries(collect_list(struct(hr, p15_kph))), x) / 1.609344, 1)) AS weekday_p15_mph,
         transform(sequence(0, 23), x -> round(element_at(map_from_entries(collect_list(struct(hr, p85_kph))), x) / 1.609344, 1)) AS weekday_p85_mph,
         transform(sequence(0, 23), x -> coalesce(element_at(map_from_entries(collect_list(struct(hr, days))), x), 0)) AS weekday_days_with_data
  FROM wk GROUP BY dseg_id
)
SELECT seg.dseg_id, seg.segment_id, seg.frc, seg.street_name,
       round(seg.speed_limit_kph / 1.609344) AS speed_limit_mph, seg.has_verified_speed,
       seg.bearing_deg, round(seg.length_m / 1609.344, 4) AS length_miles, seg.h3_r9,
       arr.weekday_median_mph, arr.weekday_p15_mph, arr.weekday_p85_mph, arr.weekday_days_with_data,
       seg.geometry_wkt
FROM seg JOIN arr USING (dseg_id)
"""

VOLUMES_SQL = """
SELECT segment_id, frc, gers_id, aadt, aadt_by_day, aadt_by_day_hour, round(length_m / 1609.344, 4) AS length_miles, h3_r9, geometry_wkt
FROM {volumes}.traffic_volumes.aadt_segments
WHERE vintage_year = {vintage} AND min_lon >= {xmin} AND max_lon <= {xmax} AND min_lat >= {ymin} AND max_lat <= {ymax}
  AND frc <= {max_frc}
"""


class Warehouse:
  """Minimal client for the Databricks SQL Statement Execution API; large results come back as Arrow."""

  def __init__(self):
    self.host = os.environ['DATABRICKS_HOST'].rstrip('/')
    self.warehouse = os.environ['DATABRICKS_WAREHOUSE_ID']
    self.head = {'Authorization': 'Bearer ' + os.environ['DATABRICKS_TOKEN'], 'Content-Type': 'application/json'}

  def _api(self, method, path, body=None):
    req = urllib.request.Request(self.host + path, json.dumps(body).encode() if body is not None else None, self.head, method=method)
    try:
      return json.load(urllib.request.urlopen(req, timeout=300))
    except urllib.error.HTTPError as e:
      raise RuntimeError(f'{e.code}: {e.read().decode()[:800]}') from e

  def arrow(self, sql):
    d = self._api('POST', '/api/2.0/sql/statements', {'statement': sql, 'warehouse_id': self.warehouse, 'wait_timeout': '50s',
                                                       'disposition': 'EXTERNAL_LINKS', 'format': 'ARROW_STREAM'})
    while d['status']['state'] in ('PENDING', 'RUNNING'):
      time.sleep(5)
      d = self._api('GET', '/api/2.0/sql/statements/' + d['statement_id'])
    if d['status']['state'] != 'SUCCEEDED':
      raise RuntimeError(json.dumps(d['status'])[:1500])
    tables = []
    for i in range(d['manifest'].get('total_chunk_count', 0)):
      for link in self._api('GET', f"/api/2.0/sql/statements/{d['statement_id']}/result/chunks/{i}")['external_links']:
        # presigned cloud storage links: no Databricks token on these requests
        data = urllib.request.urlopen(link['external_link'], timeout=600).read()
        tables.append(ipc.open_stream(io.BytesIO(data)).read_all())
    return pa.concat_tables(tables) if tables else pa.table({})


def to_geoparquet(tbl, path):
  df = tbl.to_pandas()
  gdf = gpd.GeoDataFrame(df.drop(columns=['geometry_wkt']), geometry=shapely.from_wkt(df['geometry_wkt']), crs='EPSG:4326')
  gdf.to_parquet(path, compression='zstd')
  return len(gdf)


def main():
  ap = argparse.ArgumentParser(description=__doc__.split('\n')[0])
  ap.add_argument('--out', required=True, type=pathlib.Path)
  ap.add_argument('--bbox', nargs=4, type=float, metavar=('XMIN', 'YMIN', 'XMAX', 'YMAX'), required=True)
  ap.add_argument('--start', required=True, help='first day, YYYY-MM-DD (weekdays in the range are averaged)')
  ap.add_argument('--end', required=True, help='last day, YYYY-MM-DD')
  ap.add_argument('--tz', default='America/Los_Angeles', help='time zone for the hours (default America/Los_Angeles)')
  ap.add_argument('--max-frc', type=int, default=2, help='keep road classes FRC 0 up to this value (default 2)')
  ap.add_argument('--vintage', type=int, default=2025, help='Traffic Volumes vintage year (default 2025)')
  ap.add_argument('--stats-catalog', default='tomtom_traffic_stats')
  ap.add_argument('--volumes-catalog', default='tomtom_traffic_volumes')
  ap.add_argument('--skip-speeds', action='store_true')
  ap.add_argument('--skip-volumes', action='store_true')
  a = ap.parse_args()
  a.out.mkdir(parents=True, exist_ok=True)
  xmin, ymin, xmax, ymax = a.bbox
  args = dict(xmin=xmin, ymin=ymin, xmax=xmax, ymax=ymax, max_frc=a.max_frc, tz=a.tz, start=a.start, end=a.end,
              vintage=a.vintage, stats=a.stats_catalog, volumes=a.volumes_catalog)
  wh = Warehouse()
  if not a.skip_speeds:
    n = to_geoparquet(wh.arrow(SPEEDS_SQL.format(**args)), a.out / 'road_speeds.parquet')
    print('road_speeds.parquet', n, 'segments')
  if not a.skip_volumes:
    n = to_geoparquet(wh.arrow(VOLUMES_SQL.format(**args)), a.out / 'road_volumes.parquet')
    print('road_volumes.parquet', n, 'segments')


if __name__ == '__main__':
  main()

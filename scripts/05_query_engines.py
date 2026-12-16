"""Read the GeoParquet road table with five tools and time the same question in each; then compare three
lakehouse layouts for the hourly values.

Question asked in every engine: weekday 8 am vehicles and daily vehicle-miles by road class.

Engines: pandas, GeoPandas, DuckDB (spatial extension), Hugging Face datasets, Spark with Apache Sedona.
Sedona needs Java 11 or 17: set JAVA_HOME, or the Spark rows are skipped and the reason is logged.

Output: results/query_engines.csv, results/storage_layouts.csv (kept).

  python scripts/05_query_engines.py
"""
import os
import shutil
import time

import duckdb
import geopandas as gpd
import numpy as np
import pandas as pd

from common import OUT, RESULTS, timed

SRC = OUT / 'la_county_roads_aadt.parquet'
rows = []


def add(engine, step, seconds, result=None, note=''):
  rows.append({'engine': engine, 'step': step, 'seconds': round(seconds, 3), 'result': result, 'note': note})
  print(rows[-1])


def summary(df):
  # check values every engine should agree on: sums of weekday 8 am volumes and of AADT x miles, all classes.
  # Not county totals: aadt holds both directions, so divided roads (two one-way lines) count twice
  return f"am8={int(df['am8'].sum()):,} vmt={df['vmt'].sum():,.0f}"


# pandas: geometry stays WKB bytes
def pandas_q():
  d = pd.read_parquet(SRC, columns=['highway', 'aadt', 'length_m', 'weekday_volume_by_hour'])
  d = d[d['aadt'].notna()].copy()
  d['am8'] = d['weekday_volume_by_hour'].map(lambda v: v[8])
  d['vmt'] = d['aadt'] * d['length_m'] / 1609.344
  return d.groupby('highway')[['am8', 'vmt']].sum()


r, t = timed(lambda: pd.read_parquet(SRC), repeat=3)
add('pandas', 'read all columns', t)
r, t = timed(pandas_q, repeat=3)
add('pandas', 'read + question', t, summary(r))


def geopandas_q():
  g = gpd.read_parquet(SRC)
  g = g[g['aadt'].notna()].copy()
  g['am8'] = np.stack(g['weekday_volume_by_hour'].to_numpy())[:, 8]
  g['vmt'] = g['aadt'] * g.to_crs('EPSG:3310').length / 1609.344
  return g.groupby('highway')[['am8', 'vmt']].sum()


r, t = timed(lambda: gpd.read_parquet(SRC), repeat=3)
add('GeoPandas', 'read to GeoDataFrame', t)
r, t = timed(geopandas_q, repeat=3)
add('GeoPandas', 'read + question (length from geometry)', t, summary(r))

con = duckdb.connect()
con.sql('INSTALL spatial; LOAD spatial;')
DQ = f"""
SELECT highway, sum(weekday_volume_by_hour[9]) AS am8,
       sum(aadt * ST_Length(ST_Transform(geometry, 'EPSG:4326', 'EPSG:3310', always_xy := true)) / 1609.344) AS vmt
FROM read_parquet('{SRC}') WHERE aadt IS NOT NULL GROUP BY highway"""
r, t = timed(lambda: con.sql(f"SELECT * FROM read_parquet('{SRC}')").df(), repeat=3)
add('DuckDB', 'read all columns to DataFrame', t)
r, t = timed(lambda: con.sql(DQ).df(), repeat=3)
add('DuckDB', 'question in SQL (length from geometry)', t, summary(r))
add('DuckDB', 'geometry column type', 0, str(con.sql(f"SELECT * FROM read_parquet('{SRC}') LIMIT 0").types[-1]))

from datasets import load_dataset  # noqa: E402


def hf_load():
  cache = OUT / 'hf_cache'
  shutil.rmtree(cache, ignore_errors=True)
  return load_dataset('parquet', data_files=str(SRC), split='train', cache_dir=str(cache))


ds, t = timed(hf_load, repeat=3)
add('Hugging Face datasets', 'load_dataset (cold cache)', t, len(ds))
_, t = timed(lambda: ds.to_pandas(), repeat=3)
add('Hugging Face datasets', 'to_pandas', t, None, f"geometry feature: {ds.features['geometry']}")

# Spark with Apache Sedona
try:
  t0 = time.perf_counter()
  from sedona.spark import SedonaContext
  conf = (SedonaContext.builder().master('local[*]').appName('road-network-geoparquet')
          .config('spark.jars.packages', 'org.apache.sedona:sedona-spark-shaded-3.5_2.12:1.9.1,'
                  'org.datasyslab:geotools-wrapper:1.9.1-33.5')
          .config('spark.driver.memory', '6g').config('spark.sql.session.timeZone', 'UTC').getOrCreate())
  sedona = SedonaContext.create(conf)
  sedona.sparkContext.setLogLevel('ERROR')
  add('Spark + Sedona', 'start session (jars cached)', time.perf_counter() - t0)
  SQ = """SELECT highway, sum(weekday_volume_by_hour[8]) AS am8,
                 sum(aadt * ST_LengthSpheroid(geometry) / 1609.344) AS vmt
          FROM roads WHERE aadt IS NOT NULL GROUP BY highway"""

  def spark_q():
    sedona.read.format('geoparquet').load(str(SRC)).createOrReplaceTempView('roads')
    return sedona.sql(SQ).toPandas()

  r, t = timed(lambda: sedona.read.format('geoparquet').load(str(SRC)).count(), repeat=3)
  add('Spark + Sedona', 'read geoparquet + count', t, r)
  r, t = timed(spark_q, repeat=3)
  add('Spark + Sedona', 'question in Spark SQL (length on spheroid)', t, summary(r))
  schema = sedona.read.format('geoparquet').load(str(SRC)).schema['geometry'].dataType.__class__.__name__
  add('Spark + Sedona', 'geometry column type', 0, schema)
  sedona.stop()
except Exception as e:
  add('Spark + Sedona', 'skipped', 0, None, f'{type(e).__name__}: {str(e)[:300]} (JAVA_HOME={os.environ.get("JAVA_HOME")})')

pd.DataFrame(rows).to_csv(RESULTS / 'query_engines.csv', index=False)

# Lakehouse layouts for the 168 hourly values: list column, wide columns, long table.
# Geometry and attributes stay in one segment table; the hourly table joins on segment_id.
g = pd.read_parquet(SRC, columns=['segment_id', 'highway', 'volume_by_hour_of_week'])
seg = g[['segment_id', 'highway']]
g = g[g['volume_by_hour_of_week'].notna()]
arr = np.stack(g['volume_by_hour_of_week'].to_numpy())
L = OUT / 'layouts'
L.mkdir(exist_ok=True)
seg.to_parquet(L / 'segments.parquet', compression='zstd')
g[['segment_id', 'volume_by_hour_of_week']].to_parquet(L / 'hourly_list.parquet', compression='zstd')
wide = pd.DataFrame(arr, columns=[f'h{i:03d}' for i in range(168)])
pd.concat([g[['segment_id']].reset_index(drop=True), wide], axis=1).to_parquet(L / 'hourly_wide.parquet', compression='zstd')
long = pd.DataFrame({'segment_id': np.repeat(g['segment_id'].to_numpy(), 168),
                     'day': np.tile(np.repeat(np.arange(7, dtype='int8'), 24), len(g)),
                     'hour': np.tile(np.arange(24, dtype='int8'), 7 * len(g)), 'volume': arr.reshape(-1)})
long.to_parquet(L / 'hourly_long.parquet', compression='zstd', row_group_size=1_000_000)
one = int(g['segment_id'].iloc[len(g) // 2])
S = f"read_parquet('{L / 'segments.parquet'}')"
queries = {
  'list': (f"SELECT s.highway, avg(h.volume_by_hour_of_week[9]) FROM read_parquet('{L / 'hourly_list.parquet'}') h "
           f"JOIN {S} s USING (segment_id) GROUP BY 1",
           f"SELECT unnest(volume_by_hour_of_week) FROM read_parquet('{L / 'hourly_list.parquet'}') WHERE segment_id = {one}"),
  'wide': (f"SELECT s.highway, avg(h.h008) FROM read_parquet('{L / 'hourly_wide.parquet'}') h JOIN {S} s USING (segment_id) GROUP BY 1",
           f"SELECT * FROM read_parquet('{L / 'hourly_wide.parquet'}') WHERE segment_id = {one}"),
  'long': (f"SELECT s.highway, avg(h.volume) FROM read_parquet('{L / 'hourly_long.parquet'}') h JOIN {S} s USING (segment_id) "
           f"WHERE day = 0 AND hour = 8 GROUP BY 1",
           f"SELECT volume FROM read_parquet('{L / 'hourly_long.parquet'}') WHERE segment_id = {one} ORDER BY day, hour"),
}
lay = []
for name, (q_all, q_one) in queries.items():
  f = L / f'hourly_{name}.parquet'
  _, t1 = timed(lambda q=q_all: con.sql(q).fetchall(), repeat=5)
  _, t2 = timed(lambda q=q_one: con.sql(q).fetchall(), repeat=5)
  lay.append({'layout': name, 'rows': con.execute(f"SELECT count(*) FROM read_parquet('{f}')").fetchall()[0][0],
              'size_mb': round(f.stat().st_size / 1e6, 1), 'monday_8am_by_class_s': t1, 'one_segment_week_s': t2})
  print(lay[-1])
pd.DataFrame(lay).to_csv(RESULTS / 'storage_layouts.csv', index=False)

"""Join points to road segments four ways and compare: each OSM shop, fuel station and restaurant gets the
nearest road segment within 50 m, and with it that segment's AADT.

  geopandas     sjoin_nearest in EPSG:3310 (the reference)
  duckdb_sql    spatial SQL in DuckDB: ST_DWithin join, nearest per point with QUALIFY
  duckdb_h3     H3 cells: segments and points get H3 resolution 10 cells, an equi-join on cell finds the
                candidates, then the exact distance picks the nearest (the pattern for engines without a
                spatial index)
  sedona_sql    spatial SQL in Spark with Apache Sedona (needs JAVA_HOME pointing at Java 11 or 17)

Output: results/joins.csv (kept).

  python scripts/06_join_points.py
"""
import time

import duckdb
import geopandas as gpd
import h3
import pandas as pd
import shapely

from common import METRIC_CRS, OUT, RESULTS, timed

MAX_M = 50
RES = 10
roads = gpd.read_parquet(OUT / 'la_county_roads_aadt.parquet', columns=['segment_id', 'aadt', 'geometry'])
pts = gpd.read_parquet(OUT / 'la_county_points.parquet')
results, timing = {}, []


def keep(name, df, seconds, note=''):
  results[name] = df.set_index('osm_node_id')['segment_id']
  timing.append({'method': name, 'seconds': round(seconds, 2), 'points_matched': len(df), 'note': note})
  print(timing[-1])


# 1. GeoPandas reference
def gp_join():
  r = roads.to_crs(METRIC_CRS)
  p = pts.to_crs(METRIC_CRS)
  j = gpd.sjoin_nearest(p, r[['segment_id', 'geometry']], max_distance=MAX_M, distance_col='d')
  j = j.sort_values(['osm_node_id', 'd', 'segment_id']).drop_duplicates('osm_node_id')
  return j[['osm_node_id', 'segment_id', 'd']]


df, t = timed(gp_join, repeat=3)
keep('geopandas', df, t, 'sjoin_nearest, EPSG:3310')

# 2. Spatial SQL in DuckDB
con = duckdb.connect()
con.sql('INSTALL spatial; LOAD spatial; INSTALL h3 FROM community; LOAD h3;')
R, P = OUT / 'la_county_roads_aadt.parquet', OUT / 'la_county_points.parquet'
T = "ST_Transform(geometry, 'EPSG:4326', 'EPSG:3310', always_xy := true)"
SQL = f"""
WITH r AS (SELECT segment_id, {T} AS g FROM read_parquet('{R}')),
     p AS (SELECT osm_node_id, {T} AS g FROM read_parquet('{P}'))
SELECT osm_node_id, segment_id, ST_Distance(p.g, r.g) AS d
FROM p JOIN r ON ST_DWithin(p.g, r.g, {MAX_M})
QUALIFY row_number() OVER (PARTITION BY osm_node_id ORDER BY d, segment_id) = 1"""
df, t = timed(lambda: con.sql(SQL).df(), repeat=3)
keep('duckdb_sql', df, t, 'ST_DWithin join + QUALIFY')


# 3. H3: cells along each segment (points every 25 m), then an equi-join on cell
def segment_cells():
  m = roads.to_crs(METRIC_CRS).geometry
  dense = shapely.segmentize(m.values, 25)
  coords, idx = shapely.get_coordinates(dense, return_index=True)
  ll = gpd.GeoSeries(gpd.points_from_xy(coords[:, 0], coords[:, 1]), crs=METRIC_CRS).to_crs('EPSG:4326')
  cells = [h3.latlng_to_cell(y, x, RES) for x, y in zip(ll.x.to_numpy(), ll.y.to_numpy(), strict=True)]
  out = pd.DataFrame({'segment_id': roads['segment_id'].to_numpy()[idx], 'cell': cells}).drop_duplicates()
  out['cell'] = out['cell'].map(h3.str_to_int).astype('uint64')
  return out


cells, t_prep = timed(segment_cells)
con.register('seg_cells', cells)
H3SQL = f"""
WITH p AS (SELECT osm_node_id, geometry, h3_latlng_to_cell(ST_Y(geometry), ST_X(geometry), {RES}) AS c FROM read_parquet('{P}')),
     pc AS (SELECT osm_node_id, unnest(h3_grid_disk(c, 1)) AS cell FROM p),
     cand AS (SELECT DISTINCT pc.osm_node_id, s.segment_id FROM pc JOIN seg_cells s USING (cell)),
     r AS (SELECT segment_id, {T} AS g FROM read_parquet('{R}'))
SELECT cand.osm_node_id, cand.segment_id, ST_Distance({T.replace('geometry', 'p.geometry')}, r.g) AS d
FROM cand JOIN p USING (osm_node_id) JOIN r USING (segment_id)
WHERE d <= {MAX_M}
QUALIFY row_number() OVER (PARTITION BY cand.osm_node_id ORDER BY d, cand.segment_id) = 1"""
df, t = timed(lambda: con.sql(H3SQL).df(), repeat=3)
keep('duckdb_h3', df, t, f'H3 res {RES}, ring 1; cell prep for {len(cells):,} segment cells took {t_prep:.2f} s (not included)')

# 4. Spatial SQL in Spark with Sedona
try:
  from sedona.spark import SedonaContext
  conf = (SedonaContext.builder().master('local[*]').appName('joins')
          .config('spark.jars.packages', 'org.apache.sedona:sedona-spark-shaded-3.5_2.12:1.9.1,'
                  'org.datasyslab:geotools-wrapper:1.9.1-33.5')
          .config('spark.driver.memory', '6g').getOrCreate())
  sedona = SedonaContext.create(conf)
  sedona.sparkContext.setLogLevel('ERROR')
  ST = "ST_Transform(geometry, 'EPSG:4326', 'EPSG:3310')"
  SSQL = f"""
  WITH r AS (SELECT segment_id, {ST} AS g FROM roads), p AS (SELECT osm_node_id, {ST} AS g FROM pts),
       j AS (SELECT p.osm_node_id, r.segment_id, ST_Distance(p.g, r.g) AS d FROM p JOIN r ON ST_DWithin(p.g, r.g, {MAX_M})),
       k AS (SELECT *, row_number() OVER (PARTITION BY osm_node_id ORDER BY d, segment_id) AS rn FROM j)
  SELECT osm_node_id, segment_id, d FROM k WHERE rn = 1"""

  def sedona_join():
    sedona.read.format('geoparquet').load(str(R)).createOrReplaceTempView('roads')
    sedona.read.format('geoparquet').load(str(P)).createOrReplaceTempView('pts')
    return sedona.sql(SSQL).toPandas()

  df, t = timed(sedona_join, repeat=3)
  keep('sedona_sql', df, t, 'ST_DWithin join + row_number, session already running')
  sedona.stop()
except Exception as e:
  timing.append({'method': 'sedona_sql', 'seconds': None, 'points_matched': None, 'note': f'skipped: {type(e).__name__}: {str(e)[:200]}'})

ref = results['geopandas']
for row in timing:
  r = results.get(row['method'])
  if r is not None:
    both = ref.index.intersection(r.index)
    row['same_segment_as_geopandas'] = round(float((ref.loc[both] == r.loc[both]).mean()), 4)
    row['points_only_here_or_only_in_geopandas'] = len(ref.index.symmetric_difference(r.index))
out = pd.DataFrame(timing)
out.insert(1, 'points', len(pts))
out.to_csv(RESULTS / 'joins.csv', index=False)
print(out.to_string(index=False))

# What the join gives: AADT of the nearest road to each point type
j = pd.DataFrame({'segment_id': ref}).reset_index().merge(pts[['osm_node_id', 'kind']], on='osm_node_id').merge(roads[['segment_id', 'aadt']], on='segment_id')
top = j[j['kind'].isin(['fuel', 'fast_food', 'restaurant', 'cafe', 'shop:supermarket', 'shop:convenience'])]
print(top.groupby('kind')['aadt'].agg(['count', 'median']).round(0).to_string())
top.groupby('kind')['aadt'].agg(points='count', median_aadt='median').round(0).to_csv(RESULTS / 'aadt_by_point_type.csv')
print('done', time.strftime('%H:%M'))

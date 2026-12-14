"""Build the road segment table: OSM roads split at junctions, HPMS AADT joined, hourly volume columns added.

Output (data/out, gitignored):
  la_county_roads_aadt.parquet   one row per road segment, GeoParquet, EPSG:4326
  la_county_points.parquet       OSM shops, fuel stations and restaurants (for the join demo)
Kept in git:
  data/sample/la_county_roads_aadt_sample.parquet  the same table without the 168-value column (13 MB);
                                                   rebuild that column from aadt and the profile below
  results/hour_of_week_profile.csv                 the 168-hour profile used for the hourly columns

Segment ids: each segment gets a 64-bit id hashed from (OSM way id, first node, last node). Many road data
providers use 64-bit integer ids of this size; they are the ids a shapefile cannot hold.

  python scripts/03_build_roads.py
"""
import collections
import hashlib
import json

import geopandas as gpd
import h3
import numpy as np
import pandas as pd
import shapely

from common import METRIC_CRS, OUT, RAW, RESULTS, SAMPLE

DAYS = ['mon', 'tue', 'wed', 'thu', 'fri', 'sat', 'sun']


def segment_id(way, a, b):
  # stable 64-bit id, kept positive so it fits a signed BIGINT
  h = hashlib.blake2b(f'{way}:{a}:{b}'.encode(), digest_size=8).digest()
  return int.from_bytes(h, 'big') & 0x7FFF_FFFF_FFFF_FFFF


# 1. Split OSM ways into segments at junctions (nodes shared by two or more ways)
ways = [e for e in json.loads((RAW / 'osm_roads.json').read_text())['elements'] if e['type'] == 'way']
uses = collections.Counter(n for w in ways for n in w['nodes'])
rows = []
for w in ways:
  nodes, pts, tags = w['nodes'], [(p['lon'], p['lat']) for p in w['geometry']], w.get('tags', {})
  start = 0
  for i in range(1, len(nodes)):
    if i == len(nodes) - 1 or uses[nodes[i]] > 1:
      if i > start:
        rows.append({
          'segment_id': segment_id(w['id'], nodes[start], nodes[i]),
          'osm_way_id': w['id'], 'from_node': nodes[start], 'to_node': nodes[i],
          'highway': tags.get('highway'), 'name': tags.get('name'), 'ref': tags.get('ref'),
          'oneway': tags.get('oneway') == 'yes' or tags.get('highway') == 'motorway',
          'lanes': pd.to_numeric(tags.get('lanes'), errors='coerce'), 'maxspeed': tags.get('maxspeed'),
          'geometry': shapely.LineString(pts[start:i + 1]),
        })
      start = i
roads = gpd.GeoDataFrame(rows, geometry='geometry', crs='EPSG:4326')
assert roads['segment_id'].is_unique, 'segment id collision'
metric = roads.to_crs(METRIC_CRS)
roads['length_m'] = metric.length.round(1)
mid = gpd.GeoSeries(metric.geometry.interpolate(0.5, normalized=True), crs=METRIC_CRS)
mid_ll = mid.to_crs('EPSG:4326')
roads['h3_r9'] = [h3.latlng_to_cell(p.y, p.x, 9) for p in mid_ll]
print('OSM ways', len(ways), '-> segments', len(roads))

# 2. Join HPMS AADT: nearest HPMS section to each segment's midpoint, matched by road class.
# Motorways only match HPMS freeways (F_SYSTEM 1-2) within 30 m, since HPMS draws a divided freeway as one
# line between the two OSM carriageways. Trunks (in Los Angeles mostly HPMS principal arterials) match
# F_SYSTEM 1-3 within 30 m. Main roads only match F_SYSTEM 3-7 within 15 m, so a road under a freeway does
# not take the freeway's AADT. Links match any section within 15 m.
hpms = gpd.read_file(RAW / 'hpms_ca_2024_la_county.geojson').to_crs(METRIC_CRS)
hpms = hpms[['route_id', 'f_system', 'aadt', 'geometry']].rename(columns={'route_id': 'hpms_route_id', 'f_system': 'hpms_f_system'})
rules = [
  (roads['highway'] == 'motorway', hpms['hpms_f_system'] <= 2, 30),
  (roads['highway'] == 'trunk', hpms['hpms_f_system'] <= 3, 30),
  (roads['highway'].isin(['primary', 'secondary', 'tertiary']), hpms['hpms_f_system'] >= 3, 15),
  (roads['highway'].str.endswith('_link'), hpms['hpms_f_system'] > 0, 15),
]
parts = []
for seg_mask, hpms_mask, dist in rules:
  j = gpd.sjoin_nearest(gpd.GeoDataFrame(geometry=mid[seg_mask.values]), hpms[hpms_mask.values], how='left',
                        max_distance=dist, distance_col='hpms_dist_m')
  parts.append(j[~j.index.duplicated(keep='first')])
j = pd.concat(parts).reindex(roads.index)
roads['aadt'] = j['aadt'].astype('Int32')
roads['hpms_route_id'] = j['hpms_route_id']
roads['hpms_f_system'] = j['hpms_f_system'].astype('Int8')
roads['hpms_dist_m'] = j['hpms_dist_m'].round(1)
match = roads.groupby('highway')['aadt'].apply(lambda s: s.notna().mean()).round(3).rename('share_with_aadt')
match.to_csv(RESULTS / 'aadt_match_by_class.csv')
print('HPMS sections', len(hpms), '; segments with AADT', int(roads['aadt'].notna().sum()), f"({roads['aadt'].notna().mean():.1%})")
print(match.to_string())

# 3. Hour-of-week profile from Seattle DOT hourly counts (WEEKDAY 1 = Sunday in SDOT's tables)
prof = pd.DataFrame(json.loads((RAW / 'seattle_hour_of_week.json').read_text()))
prof['weekday'] = prof['weekday'].astype(int)
mean = np.array([[float(r[f'h{h:02d}']) / float(r['studies']) for h in range(1, 25)] for _, r in prof.sort_values('weekday').iterrows()])
mean = np.roll(mean, -1, axis=0)                 # rows Sunday..Saturday -> Monday..Sunday
share = mean / (mean.sum() / 7)                  # one average day sums to 1
weekday_share = share[:5].mean(axis=0)
profile = [{'day': d, 'hour': h, 'share_of_aadt': round(share[i, h], 5)} for i, d in enumerate(DAYS) for h in range(24)]
pd.DataFrame(profile).to_csv(RESULTS / 'hour_of_week_profile.csv', index=False)

a = roads['aadt'].astype('float').to_numpy()
week = np.rint(a[:, None] * share.reshape(1, -1))
wkday = np.rint(a[:, None] * weekday_share.reshape(1, -1))
roads['weekday_volume_by_hour'] = [None if np.isnan(x[0]) else x.astype('int32') for x in wkday]
roads['volume_by_hour_of_week'] = [None if np.isnan(x[0]) else x.astype('int32') for x in week]

cols = ['segment_id', 'osm_way_id', 'from_node', 'to_node', 'highway', 'name', 'ref', 'oneway', 'lanes', 'maxspeed',
        'length_m', 'h3_r9', 'aadt', 'hpms_route_id', 'hpms_f_system', 'hpms_dist_m', 'weekday_volume_by_hour',
        'volume_by_hour_of_week', 'geometry']
roads = roads[cols]
roads.to_parquet(OUT / 'la_county_roads_aadt.parquet', compression='zstd', row_group_size=50_000)
roads.drop(columns='volume_by_hour_of_week').to_parquet(SAMPLE / 'la_county_roads_aadt_sample.parquet', compression='zstd', row_group_size=50_000)
ids = roads['segment_id']
print('segment ids >= 1e18 (19 digits):', f'{(ids >= 10**18).mean():.1%}', '; above 2^53:', f'{(ids > 2**53).mean():.1%}')

# 4. Points for the join demo
els = json.loads((RAW / 'osm_points.json').read_text())['elements']
pts = gpd.GeoDataFrame(
  [{'osm_node_id': e['id'], 'kind': e['tags'].get('shop') and 'shop:' + e['tags']['shop'] or e['tags'].get('amenity'),
    'name': e['tags'].get('name'), 'geometry': shapely.Point(e['lon'], e['lat'])} for e in els if e['type'] == 'node'],
  geometry='geometry', crs='EPSG:4326')
pts.to_parquet(OUT / 'la_county_points.parquet', compression='zstd')
print('points', len(pts))

"""Write the road table as GeoParquet, GeoJSON, shapefile and CSV; measure size, write time, load time and
whether the data comes back intact.

GeoParquet and GeoJSON keep the hourly values as lists (GeoJSON as JSON arrays). Shapefile and CSV cannot
hold lists, so they get one column per hour (24 weekday columns plus 168 hour-of-week columns). The shapefile
gets three tries: hourly columns with their own names, hourly columns renamed to 10 characters by hand, and
hourly values packed into text fields.

Correctness checks per format:
  ids_exact     every 64-bit segment id comes back unchanged
  hourly_exact  every hourly value comes back unchanged (matched by column position if names changed)
  names_kept    share of column names that come back unchanged
  crs_kept      the file says it is EPSG:4326

Output: results/format_benchmark.csv and results/format_notes.md (kept), files in data/out/formats (gitignored).

  python scripts/04_benchmark_formats.py
"""
import json
import time
import warnings

import geopandas as gpd
import numpy as np
import pandas as pd
import pyogrio
import shapely

from common import OUT, RESULTS, machine, timed

DIR = OUT / 'formats'
DIR.mkdir(exist_ok=True)
gdf = gpd.read_parquet(OUT / 'la_county_roads_aadt.parquet')
n = len(gdf)
WK = [f'weekday_volume_h{h:02d}' for h in range(24)]
HW = [f'volume_hour_of_week_{i:03d}' for i in range(168)]
lists = {'weekday_volume_by_hour': WK, 'volume_by_hour_of_week': HW}


def to_wide(g):
  # one column per hour; segments without AADT get empty cells
  flat = g.drop(columns=list(lists))
  for col, names in lists.items():
    arr = np.array([v if v is not None else np.full(len(names), np.nan) for v in g[col]], dtype='float64')
    wide = pd.DataFrame(arr, columns=names, index=g.index).astype('Int32')
    flat = pd.concat([flat.drop(columns='geometry'), wide, flat[['geometry']]], axis=1)
  return gpd.GeoDataFrame(flat, geometry='geometry', crs=g.crs)


def to_text(g):
  flat = g.copy()
  for col in lists:
    flat[col] = [None if v is None else ' '.join(map(str, v)) for v in g[col]]
  return flat


wide, text = to_wide(gdf), to_text(gdf)
# hand-made 10-character names for the hourly columns: wd_h00..wd_h23 and hw_000..hw_167
short = wide.rename(columns={c: f'wd_h{c[-2:]}' for c in WK} | {c: f'hw_{c[-3:]}' for c in HW})
ref_hourly = np.array([np.r_[a, b] for a, b in zip(gdf['weekday_volume_by_hour'], gdf['volume_by_hour_of_week'], strict=True) if a is not None])
has_aadt = gdf['weekday_volume_by_hour'].notna().to_numpy()


def hourly_back(back, fmt):
  if fmt in ('geoparquet', 'geojson'):
    return np.array([np.r_[a, b] for a, b in zip(back['weekday_volume_by_hour'], back['volume_by_hour_of_week'], strict=True) if a is not None])
  if fmt == 'shapefile (hourly as text)':
    cols = [c for c in back.columns if c.startswith('weekday_vo') or c.startswith('volume_by_')][:2]
    out = []
    for a, b in zip(back[cols[0]][has_aadt], back[cols[1]][has_aadt], strict=True):
      vals = (a or '').split() + (b or '').split()
      out.append(vals if len(vals) == 192 else None)
    return out
  # wide formats: hourly columns are the 192 columns after the base columns, by position
  base = len(gdf.columns) - 2 - 1
  cols = [c for c in back.columns if c != 'geometry'][base:base + 192]
  return back.loc[has_aadt, cols].to_numpy(dtype='float64')


def check(back, fmt):
  idcol = back.columns[0]
  ids = back[idcol]
  ids_ok = ids.dtype.kind in 'iu' and bool((ids.to_numpy() == gdf['segment_id'].to_numpy()).all())
  hb = hourly_back(back, fmt)
  if isinstance(hb, list):
    hourly_ok = all(v is not None for v in hb) and np.array_equal(np.array(hb, dtype='float64'), ref_hourly)
  else:
    hourly_ok = hb.shape == ref_hourly.shape and np.array_equal(hb, ref_hourly)
  src = written[fmt].columns
  names_kept = round(len(set(src) & set(back.columns)) / len(src), 3)
  crs_ok = getattr(back, 'crs', None) is not None and back.crs.to_epsg() == 4326
  return ids_ok, hourly_ok, names_kept, crs_ok


def size(path):
  if path.suffix == '.shp':
    return sum(path.with_suffix(s).stat().st_size for s in ('.shp', '.shx', '.dbf', '.prj', '.cpg') if path.with_suffix(s).exists())
  return path.stat().st_size


def read_csv(p):
  d = pd.read_csv(p)
  return gpd.GeoDataFrame(d.drop(columns='geometry'), geometry=shapely.from_wkt(d['geometry']), crs=None)


runs = {
  'geoparquet': (DIR / 'roads.parquet', lambda p: gdf.to_parquet(p, compression='zstd'), gpd.read_parquet),
  'geojson': (DIR / 'roads.geojson', lambda p: gdf.to_file(p, driver='GeoJSON', use_arrow=True), gpd.read_file),
  'shapefile (hourly columns)': (DIR / 'roads.shp', lambda p: wide.to_file(p), gpd.read_file),
  'shapefile (hourly columns, short names)': (DIR / 'roads_short.shp', lambda p: short.to_file(p), gpd.read_file),
  'shapefile (hourly as text)': (DIR / 'roads_text.shp', lambda p: text.to_file(p), gpd.read_file),
  'csv (WKT geometry)': (DIR / 'roads.csv', lambda p: wide.assign(geometry=wide.geometry.to_wkt()).to_csv(p, index=False), read_csv),
}
# the frame each format was written from: names_kept compares against it
written = {'geoparquet': gdf, 'geojson': gdf, 'shapefile (hourly columns)': wide,
           'shapefile (hourly columns, short names)': short, 'shapefile (hourly as text)': text, 'csv (WKT geometry)': wide}
rows, notes = [], []
for fmt, (path, write, read) in runs.items():
  for f in DIR.glob(path.stem + '.*'):
    f.unlink()
  t0 = time.time()
  with warnings.catch_warnings(record=True) as warns:
    warnings.simplefilter('always')
    try:
      _, t_w = timed(lambda w=write, p=path: w(p))
    except Exception as e:
      rows.append({'format': fmt, 'rows': n, 'size_mb': None, 'write_s': None, 'load_s': None, 'ids_exact': None,
                   'hourly_exact': None, 'names_kept': None, 'crs_kept': None, 'error': f'{type(e).__name__}: {e}'})
      notes.append(f'- {fmt}: write failed with {type(e).__name__}: {e}')
      print(rows[-1])
      continue
  back, t_r = timed(lambda r=read, p=path: r(p), repeat=3)
  ids_ok, hourly_ok, names_kept, crs_ok = check(back, fmt)
  rows.append({'format': fmt, 'rows': n, 'size_mb': round(size(path) / 1e6, 1), 'write_s': round(t_w, 2),
               'load_s': round(t_r, 2), 'ids_exact': ids_ok, 'hourly_exact': hourly_ok, 'names_kept': names_kept,
               'crs_kept': crs_ok, 'error': None})
  print(rows[-1], round(time.time() - t0), 's')
  w = sorted({str(x.message)[:160] for x in warns})
  if w:
    notes.append(f'- {fmt}: ' + ' | '.join(w[:4]) + (f' (+{len(w) - 4} more)' if len(w) > 4 else ''))
  if 'text' in fmt:
    cut = {c: int(text[c].str.len().gt(254).sum()) for c in lists}
    notes.append(f'- {fmt}: rows whose hourly text is longer than the 254-character dBase limit: {cut}')
  if fmt.startswith('shapefile'):
    idcol = back.columns[0]
    b = back[idcol]
    bad = int((b.astype('float64').round().astype('int64').to_numpy() != gdf['segment_id'].to_numpy()).sum()) if b.dtype.kind == 'f' else 0
    renamed = [c for c in back.columns if c not in written[fmt].columns]
    ex = gdf['segment_id'].iloc[0]
    notes.append(f'- {fmt}: segment_id comes back as {b.dtype}; {bad:,} of {n:,} ids changed '
                 f'(example {ex} -> {int(b.iloc[0]) if b.dtype.kind == "f" else b.iloc[0]}); {len(renamed)} column names changed, '
                 f'for example {renamed[:4]}')

bench = pd.DataFrame(rows)


def run_time():
  # Full date with the time zone, for example "Sunday, December 13, 2026, at 10:38 CET (UTC+0100)"
  return time.strftime('%A, %B ') + str(int(time.strftime('%d'))) + time.strftime(', %Y, at %H:%M %Z (UTC%z)')


first = gdf.dropna(subset=['aadt']).iloc[0]
example = {k: (v.tolist() if hasattr(v, 'tolist') else str(v)) for k, v in first.items() if k != 'geometry'}
bench.to_csv(RESULTS / 'format_benchmark.csv', index=False)
(RESULTS / 'format_notes.md').write_text(
  f"# Format benchmark notes\n\nRun on {run_time()} on {machine()}; GeoPandas {gpd.__version__}, "
  f"pyogrio {pyogrio.__version__}, GDAL {pyogrio.__gdal_version_string__}. Load time is the median of 3 reads to a "
  f"GeoDataFrame. \"none\" means no value (the write failed or there was no error).\n\n"
  + bench.astype(object).where(bench.notna(), None).to_markdown(index=False, missingval='none') + '\n\n## Warnings and changes\n\n' + '\n'.join(notes) + '\n'
  + '\n## Example row\n\n```json\n' + json.dumps(example, indent=1)[:1500] + '\n```\n')
print(bench.to_string(index=False))

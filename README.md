# Road network data as GeoParquet: formats, sizes and load times for traffic tables

Yes, there is sample road network data in Parquet you can load to test a pipeline. `data/sample/la_county_roads_aadt_sample.parquet` holds 128,282 OpenStreetMap road segments for Los Angeles County, with 2024 AADT (annual average daily traffic) from the Federal Highway Administration's Highway Performance Monitoring System (HPMS) on 111,481 of them and 24 weekday hourly volumes. It is a 13.5 MB GeoParquet file and loads into GeoPandas in 0.16 s.

```python
import geopandas as gpd

roads = gpd.read_parquet('data/sample/la_county_roads_aadt_sample.parquet')
```

The full table has 168 hour-of-week values per segment, starting Monday 00:00 local time. Stored as GeoParquet it is 23.4 MB and loads in 0.25 s. The same table is 196.8 MB as GeoJSON and 127.7 MB as CSV. A shapefile changes 127,536 of the 128,282 segment ids and either refuses the hourly columns or cuts them off.

Measured on December 13, 2026, on an Apple M2 Pro with 16 GB RAM (macOS 15.6.1, Python 3.12.3, GeoPandas 1.2.1, GDAL 3.12.4, DuckDB 2.0.1, Spark 3.5.10 with Sedona 1.9.1). Load times are the median of 3 reads into a GeoDataFrame. Full versions are in `results/run_log.md`.

| Format | Size | Write | Load | Ids exact | Hourly values exact | Column names kept | CRS kept |
|:--|--:|--:|--:|:--|:--|--:|:--|
| GeoParquet (hourly values as lists) | 23.4 MB | 0.78 s | 0.25 s | yes | yes | 100% | yes |
| GeoJSON (hourly values as arrays) | 196.8 MB | 4.68 s | 7.14 s | yes | yes | 100% | yes |
| Shapefile (one column per hour) | write failed | | | | | | |
| Shapefile (hourly columns renamed to 10 characters) | 322.0 MB | 7.75 s | 4.85 s | no | yes | 98.6% | yes |
| Shapefile (hourly values as text) | 150.2 MB | 1.89 s | 1.01 s | no | no | 73.7% | yes |
| CSV (WKT geometry, one column per hour) | 127.7 MB | 5.20 s | 0.64 s | yes | yes | 100% | no |

Source: `results/format_benchmark.csv`, with the warnings in `results/format_notes.md`.

## Who is this for?

Data engineers and data scientists who store, share or test road network data. Use it to:

- Load a real road network with traffic volumes in one line
- Choose a file format that keeps segment IDs and hourly columns intact
- Pick a table layout for hourly values in a lakehouse

## Is there sample road network data in Parquet?

`data/sample/la_county_roads_aadt_sample.parquet` (13.5 MB, EPSG:4326, zstd) has one row per road segment:

| Column | What it holds |
|:--|:--|
| `segment_id` | 64-bit integer id, hashed from the OSM way id and the first and last node (19 digits for 89.2% of rows) |
| `osm_way_id`, `from_node`, `to_node` | OpenStreetMap ids |
| `highway`, `name`, `ref`, `oneway`, `lanes`, `maxspeed` | OSM tags |
| `length_m`, `h3_r9` | length in meters and the H3 resolution 9 cell of the midpoint |
| `aadt` | annual average daily traffic, both directions together, also on rows with `oneway` = true (see [Adding up traffic](#adding-up-traffic-halve-the-divided-roads)). From HPMS 2024: estimates that the state department of transportation (DOT) reports to HPMS (Caltrans for California) |
| `hpms_route_id`, `hpms_f_system`, `hpms_dist_m` | the HPMS section that was matched and its distance from the segment midpoint |
| `weekday_volume_by_hour` | 24 integers: vehicles per hour on an average weekday |
| `geometry` | LineString |

Roads are OSM `motorway`, `trunk`, `primary`, `secondary` and `tertiary`, plus their links. Each way is split where it meets another road. Each segment then takes the AADT of the nearest HPMS section, matched by road class. Motorways only match HPMS freeways within 30 m (about 100 feet), because HPMS draws a divided freeway as one line between the two carriageways. Main roads only match HPMS functional classes 3 to 7 within 15 m (about 50 feet), so a street under a freeway does not take the freeway's AADT. Share of segments with AADT: motorway 91.4%, trunk 97.4%, primary 89.7%, secondary 91.2%, tertiary 76.6% (all classes in `results/aadt_match_by_class.csv`).

### Adding up traffic: halve the divided roads

HPMS gives one volume for both directions. OpenStreetMap draws a divided road as two one-way lines and each line carries that full volume here. That is fine for looking up the traffic on a road, but a sum over segments counts those vehicles twice. Summed as is, the table gives 274.7 million vehicle-miles a day. Halving the one-way rows gives 167.9 million:

```python
direction_aadt = roads['aadt'].astype('float').where(~roads['oneway'].astype(bool), roads['aadt'] / 2)
vehicle_miles = (direction_aadt * roads['length_m'] / 1609.344).sum()
```

Caltrans publishes 193.3 million for the county in 2024, local streets included ([California Public Road Data 2024](https://dot.ca.gov/-/media/dot-media/programs/research-innovation-system-information/documents/hpms/hpms-2024-prd-a11y.pdf), Table 6). The halved sum is rough. It also halves real one-way streets, and segments without AADT or on smaller streets are not in it. The 2024 HPMS file also repeats one value, 142,966, on I-405, I-605 and most of I-710 in the county, where Caltrans counts are higher. Check those freeways against Caltrans before you use them. The hourly columns come from `aadt`, so the same applies to them.

For a full example of the steps from AADT to vehicle-miles per segment, hour and area, see [Traffic exposure per road segment in pandas](https://dev.to/lovedata83/traffic-exposure-per-road-segment-in-pandas-hfc). More sources for traffic counts and speeds are in [awesome-traffic-data](https://github.com/lovedata1983-hash/awesome-traffic-data).

### How the hourly values are made

The hourly values are AADT multiplied by an hour-of-week share, for the 168 hours from Monday 00:00 to Sunday 23:00 local time. The share comes from Seattle DOT's public hourly count studies (446,135 non-holiday study days), because Los Angeles publishes no open hourly count table. The values have a realistic shape and size for testing a pipeline. They are not measured Los Angeles hourly counts. The sample leaves out the 168-value column to stay small. You can rebuild it from `aadt` and `results/hour_of_week_profile.csv`, to within 2 vehicles per hour:

```python
import numpy as np
import pandas as pd

share = pd.read_csv('results/hour_of_week_profile.csv')['share_of_aadt'].to_numpy()
roads['volume_by_hour_of_week'] = [None if pd.isna(a) else np.rint(a * share).astype('int32') for a in roads['aadt']]
```

The same file in DuckDB and Hugging Face datasets:

```sql
SELECT highway, count(*) AS segments, median(aadt) AS median_aadt
FROM 'data/sample/la_county_roads_aadt_sample.parquet'
GROUP BY 1 ORDER BY 2 DESC;
```

```python
from datasets import load_dataset

ds = load_dataset('parquet', data_files='data/sample/la_county_roads_aadt_sample.parquet', split='train')
```

### Reading the free traffic samples on Databricks Marketplace

Databricks Marketplace lists free samples of TomTom Traffic Stats (hourly speeds per directional road segment) and Traffic Volumes (AADT and hourly volumes per directional segment). Both samples cover the London area, Austin, Los Angeles and Melbourne. `scripts/tomtom_marketplace_to_geoparquet.py` reads your own copy of those tables through your SQL warehouse. It writes `road_speeds.parquet` (24 weekday hourly median, p15 and p85 speeds) and `road_volumes.parquet` (AADT, AADT by day and 168 hourly values starting Monday 00:00 local time). This repo contains no data from those samples and no output of the script.

```bash
export DATABRICKS_HOST=https://<workspace>.cloud.databricks.com DATABRICKS_TOKEN=... DATABRICKS_WAREHOUSE_ID=...
python scripts/tomtom_marketplace_to_geoparquet.py --out data/tomtom \
  --bbox -118.67 33.70 -118.15 34.34 --start 2025-09-08 --end 2025-09-12
```

Join the two tables on Traffic Volumes `segment_id` = Traffic Stats `dseg_id` (the directional segment). Traffic Stats also has a `segment_id` column, but it is a different key. The segment ids in both tables can be 19 digits, so the shapefile problem below applies to them too.

## How should I store road segment traffic data in a lakehouse?

Keep the geometry once, in a segment table with the 64-bit id as a `BIGINT` and the geometry as GeoParquet or WKB. Put the hourly values in a second table keyed by `segment_id`. We wrote the 168 hourly values for 111,481 segments in three layouts and timed two DuckDB queries on each: average Monday 8 am volume by road class (joined to the segment table) and the full week for one segment (median of 5 runs).

| Layout | Rows | Size | Monday 8 am by class | One segment, full week |
|:--|--:|--:|--:|--:|
| List column (`volume_by_hour_of_week INTEGER[]`) | 111,481 | 11.5 MB | 0.187 s | 0.047 s |
| Wide (168 columns `h000` to `h167`) | 111,481 | 23.0 MB | 0.014 s | 0.021 s |
| Long (`segment_id, day, hour, volume`) | 18,728,808 | 14.0 MB | 0.037 s | 0.005 s |

Source: `results/storage_layouts.csv`.

- **Long** is the layout to use for hourly facts in Delta, Iceberg or plain Parquet tables. It is close to the list in size, fast for both queries. A new week, day or data vintage is new rows, not a schema change. Partition or cluster it by date or by a coarse H3 cell.
- **List** is the smallest file and keeps one row per segment. It suits exchanging a single file (like the sample here), but every query that needs one hour has to read the whole list.
- **Wide** is fastest for a query on one fixed hour. It doubles the size and 168 column names are hard to work with in most tools.

All five readers we tried read the GeoParquet file as is. The check values (the sum of weekday 8 am volumes and the sum of AADT times miles over all segments) agree across engines. They test the engines. They are not traffic totals for the county, because divided roads count twice (see [Adding up traffic](#adding-up-traffic-halve-the-divided-roads)). The small differences in AADT times miles come from measuring length on the spheroid in Sedona and in California Albers elsewhere.

| Engine | Step | Time | Sum of 8 am volumes | Sum of AADT times miles |
|:--|:--|--:|--:|--:|
| pandas | read all columns | 0.120 s | | |
| pandas | read and answer | 0.074 s | 230,933,182 | 274,694,663 |
| GeoPandas | read to GeoDataFrame | 0.164 s | | |
| GeoPandas | read and answer (length from geometry) | 0.343 s | 230,933,182 | 274,694,637 |
| DuckDB 2.0.1 | read all columns to DataFrame | 0.372 s | | |
| DuckDB 2.0.1 | answer in SQL (length from geometry) | 0.078 s | 230,933,182 | 274,694,637 |
| Hugging Face datasets | `load_dataset` with an empty cache | 0.569 s | | |
| Spark 3.5 + Sedona 1.9.1 | start a local session (jars cached) | 7.73 s | | |
| Spark 3.5 + Sedona 1.9.1 | read GeoParquet and count | 0.152 s | | |
| Spark 3.5 + Sedona 1.9.1 | answer in Spark SQL (length on spheroid) | 0.554 s | 230,933,182 | 274,698,181 |

DuckDB reads the geometry column as `GEOMETRY('EPSG:4326')` without any setup. Sedona reads it as `GeometryType`. Hugging Face datasets sees the geometry as binary WKB: decode it with `shapely.from_wkb`. Source: `results/query_engines.csv`.

## Why a shapefile breaks segment ids

A shapefile stores attributes in a dBase file, with three limits that matter for traffic tables:

1. **Numbers with 19 or more digits come back as floats.** GDAL writes a 64-bit integer to a numeric field 19 characters wide and reads that field back as a double. A double holds integers exactly only up to 2^53 (16 digits). 89.2% of our segment ids have 19 digits and 99.9% are above 2^53. After a round trip, 127,536 of the 128,282 ids had changed: `5065116080174595019` came back as `5065116080174595072`. No warning is printed. A join on the id then misses those rows or matches the wrong ones.
2. **Column names are cut to 10 characters.** `hpms_route_id` becomes `hpms_route`. With one column per hour, `volume_hour_of_week_000` to `_167` all cut to the same 10 characters. GDAL tries to number them, then stops at the 100th: `FieldError: Error adding field 'volume_hour_of_week_100' to layer`. The file is not written. Renaming the columns to `hw_000` and similar by hand makes it work, but the result is 322 MB.
3. **Text fields hold 254 characters.** 168 hourly values packed into one text field need more than that in all 111,481 rows that have volumes, so every one of them is cut.

GeoParquet stores the id as `INT64`, the hourly values as `list<int32>` and the CRS in the file metadata, so none of the three limits apply. CSV keeps the ids and the values but loses the CRS. The geometry has to be parsed from WKT on every load.

## Joining roads to points with H3 or spatial SQL

For each of 24,886 OSM shops, fuel stations, restaurants and cafes in the county, we looked for the nearest road segment within 50 m (about 165 feet) and with it that segment's AADT. Four methods, timed as the median of 3 runs:

| Method | Time | Points matched | Same segment as GeoPandas |
|:--|--:|--:|--:|
| GeoPandas `sjoin_nearest` (EPSG:3310) | 0.38 s | 18,743 | reference |
| DuckDB spatial SQL (`ST_DWithin` join) | 0.13 s | 18,743 | 100% |
| DuckDB H3 equi-join, then exact distance | 0.40 s | 18,743 | 100% |
| Spark + Sedona spatial SQL (`ST_DWithin` join) | 1.45 s | 18,743 | 100% |

The other 6,143 points are more than 50 m (about 165 feet) from these road classes. Source: `results/joins.csv`. The H3 time leaves out the 2.33 s spent once to compute the 274,506 segment cells.

Spatial SQL, in DuckDB (the Sedona query is the same apart from `row_number()` in place of `QUALIFY`):

```sql
WITH r AS (SELECT segment_id, ST_Transform(geometry, 'EPSG:4326', 'EPSG:3310', always_xy := true) AS g FROM 'roads.parquet'),
     p AS (SELECT osm_node_id, ST_Transform(geometry, 'EPSG:4326', 'EPSG:3310', always_xy := true) AS g FROM 'points.parquet')
SELECT osm_node_id, segment_id, ST_Distance(p.g, r.g) AS d
FROM p JOIN r ON ST_DWithin(p.g, r.g, 50)
QUALIFY row_number() OVER (PARTITION BY osm_node_id ORDER BY d, segment_id) = 1;
```

H3 suits an engine without a spatial index, because the candidate step is a plain equi-join on a `BIGINT`. Each segment gets the resolution 10 cells of points every 25 m (about 80 feet) along it. Each point gets its cell and the ring around it (`h3_grid_disk(cell, 1)`), which covers anything within 50 m (about 165 feet). The join on cell gives candidate pairs and the exact distance picks the nearest. All four methods returned the same segment for every point. The full queries are in `scripts/06_join_points.py`.

What the join gives: the median AADT of the nearest road to 614 fuel stations is 24,728. For 2,397 fast food places it is 23,950 and for 1,213 cafes 20,714 (`results/aadt_by_point_type.csv`).

## Run it yourself

```bash
python3 -m venv .venv && .venv/bin/pip install -r requirements.txt
export JAVA_HOME=/path/to/jdk-17   # only for the Spark + Sedona rows
PYTHON=../.venv/bin/python scripts/run_all.sh
```

`run_all.sh` downloads OSM roads and points from the Overpass API (about 100 MB), HPMS 2024 for Los Angeles County from FHWA (82,975 sections, 43 MB) and the Seattle profile. It builds the table, then runs the format, engine and join benchmarks. On the machine above, the steps after the downloads took about 20 minutes. Without Java 11 or 17 the Spark rows are skipped and the reason is logged. Downloads and built files go to `data/raw` and `data/out`, which git ignores.

| Script | What it does |
|:--|:--|
| `01_download_osm.py` | OSM roads and points for Los Angeles County |
| `02_download_aadt.py` | HPMS 2024 AADT and the hour-of-week profile |
| `03_build_roads.py` | splits roads into segments, joins AADT, adds hourly values, writes the sample |
| `04_benchmark_formats.py` | GeoParquet, GeoJSON, shapefile and CSV: size, time and round-trip checks |
| `05_query_engines.py` | pandas, GeoPandas, DuckDB, Hugging Face datasets and Sedona; lakehouse layouts |
| `06_join_points.py` | points to segments with GeoPandas, DuckDB spatial SQL, H3 and Sedona |
| `07_run_log.py` | date, machine and versions |
| `tomtom_marketplace_to_geoparquet.py` | optional reader for your own Marketplace sample tables |

## Data and license

Code: Apache License 2.0 (`LICENSE`). Data keeps its own license (`DATA_LICENSE.md`):

- Road geometry, names, OSM ids and points: (c) OpenStreetMap contributors, Open Database License 1.0. The sample file is an ODbL derived database.
- AADT: FHWA Highway Performance Monitoring System, 2024 California submission by Caltrans, public domain.
- Hour-of-week profile: Seattle Department of Transportation traffic count studies, public domain.

## Documentation and related resources

- [GeoParquet specification](https://geoparquet.org/)
- [HPMS, federal road volumes and how they are collected](https://www.fhwa.dot.gov/policyinformation/hpms.cfm)
- [DuckDB documentation](https://duckdb.org/docs/stable/)
- [TomTom example notebooks for traffic and map data](https://github.com/tomtom-international/tomtom-data-examples)
- [awesome-traffic-data: where to get traffic, crash and flow data](https://github.com/lovedata1983-hash/awesome-traffic-data)
- [aadt-traffic-counts-to-roads: attach public traffic counts to road segments](https://github.com/lovedata1983-hash/aadt-traffic-counts-to-roads)
- [dbt-road-traffic: road traffic data as tested dbt models](https://github.com/lovedata1983-hash/dbt-road-traffic)

# Data licenses

The code in this repository is under the Apache License 2.0 (see `LICENSE`). The data keeps its own license.

## OpenStreetMap (ODbL)

Road geometry, road names and classes, OSM ids and the point layer come from OpenStreetMap.

> Map data (c) OpenStreetMap contributors, available under the Open Database License (ODbL) 1.0.
> https://www.openstreetmap.org/copyright

`data/sample/la_county_roads_aadt_sample.parquet` is a derived database of OpenStreetMap data and is
licensed under the ODbL 1.0 (https://opendatacommons.org/licenses/odbl/1-0/). If you share it or a database
made from it, keep the attribution above, keep it under the ODbL and offer the derived database or the means
to rebuild it (the scripts in this repository do that).

## HPMS AADT (public domain)

The `aadt`, `hpms_route_id` and `hpms_f_system` columns come from the Federal Highway Administration's
Highway Performance Monitoring System (HPMS), 2024 California submission (prepared by Caltrans), read from
FHWA's public ArcGIS service `HPMS_FULL_CA_2024`. US federal government data, not under copyright in the
United States.

## Seattle DOT hourly profile (public domain)

The hourly volume columns are AADT times an hour-of-week share computed from Seattle Department of
Transportation's "Traffic Count Studies by Hour Bins" (data.seattle.gov, dataset g32r-fjzp), published as
public domain. The share is in `results/hour_of_week_profile.csv`. It is a Seattle profile applied to Los
Angeles roads: use the hourly columns to test pipelines, not as measured Los Angeles hourly counts.

## Files that are not in this repository

`data/raw/` and `data/out/` are rebuilt by `scripts/run_all.sh` and are not tracked. The optional script
`scripts/tomtom_marketplace_to_geoparquet.py` reads tables from your own Databricks workspace; its output
falls under the terms of the listing you accepted and is not part of this repository.

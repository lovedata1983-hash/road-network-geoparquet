"""Download public traffic volumes for Los Angeles County.

1. HPMS 2024 (FHWA Highway Performance Monitoring System, California submission by Caltrans):
   AADT per road section, from FHWA's public ArcGIS service. US government data, public domain.
2. An hour-of-week profile (share of daily traffic per hour, Monday to Sunday) from Seattle DOT's public
   hourly traffic count studies (public domain). Los Angeles has no open hourly count table, so this profile
   is a stand-in: it shapes the hourly columns; it is not a measured Los Angeles profile.

  python scripts/02_download_aadt.py
"""
import json
import time

import requests

from common import RAW, USER_AGENT

HPMS = 'https://geo.dot.gov/server/rest/services/Hosted/HPMS_FULL_CA_2024/FeatureServer/0/query'
FIELDS = 'objectid,route_id,routename,f_system,facility_type,through_lanes,aadt,aadt_vd,speed_limit,county_id'
SEATTLE = 'https://cos-data.seattle.gov/resource/g32r-fjzp.json'
H = {'User-Agent': USER_AGENT}

path = RAW / 'hpms_ca_2024_la_county.geojson'
if not path.exists():
  # offset paging is slow on this service (about 90 s a page); fetch the ids, then pages of 1,000 ids
  where = 'county_id=37 AND aadt>0'
  ids = sorted(requests.get(HPMS, params={'where': where, 'returnIdsOnly': 'true', 'f': 'json'}, headers=H, timeout=300).json()['objectIds'])
  feats, t = [], time.time()
  for i in range(0, len(ids), 1000):
    params = {'objectIds': ','.join(map(str, ids[i:i + 1000])), 'outFields': FIELDS, 'outSR': 4326, 'f': 'geojson'}
    for attempt in range(4):
      try:
        feats += requests.post(HPMS, data=params, headers=H, timeout=300).json()['features']
        break
      except (requests.RequestException, ValueError, KeyError):
        if attempt == 3:
          raise
        time.sleep(10 * (attempt + 1))
  path.write_text(json.dumps({'type': 'FeatureCollection', 'features': feats}))
  print('HPMS sections', len(feats), round(time.time() - t), 's')

path = RAW / 'seattle_hour_of_week.json'
if not path.exists():
  sums = ','.join(f'sum(hr{h:02d}_total) as h{h:02d}' for h in range(1, 25))
  params = {'$select': f'weekday,count(*) as studies,{sums}', '$where': "holiday_yn='N'", '$group': 'weekday', '$order': 'weekday'}
  rows = requests.get(SEATTLE, params=params, headers=H, timeout=180).json()
  path.write_text(json.dumps(rows))
  print('Seattle profile rows', len(rows), 'studies', sum(int(r['studies']) for r in rows))

"""Download OpenStreetMap roads and retail points for Los Angeles County from the Overpass API.

Roads: highway = motorway, trunk, primary, secondary, tertiary and their links.
Points: shops, fuel stations, restaurants, cafes and fast food (used in the join demo).
OpenStreetMap data is (c) OpenStreetMap contributors, available under the ODbL.

  python scripts/01_download_osm.py
"""
import json
import time

import requests

from common import RAW, USER_AGENT

MIRRORS = ['https://overpass-api.de/api/interpreter', 'https://overpass.private.coffee/api/interpreter',
           'https://maps.mail.ru/osm/tools/overpass/api/interpreter']
AREA = 'area["wikidata"="Q104994"]->.la;'  # Los Angeles County
QUERIES = {
  'osm_roads.json': AREA + 'way(area.la)["highway"~"^(motorway|trunk|primary|secondary|tertiary)(_link)?$"];out geom;',
  'osm_points.json': AREA + '(node(area.la)["shop"];node(area.la)["amenity"~"^(fuel|restaurant|cafe|fast_food)$"];);out;',
}

for name, q in QUERIES.items():
  path = RAW / name
  if path.exists():
    print('have', path)
    continue
  t = time.time()
  data = None
  # public Overpass servers turn big queries away when busy: try each mirror, twice
  for url in MIRRORS * 2:
    try:
      r = requests.post(url, data={'data': '[out:json][timeout:600];' + q}, headers={'User-Agent': USER_AGENT}, timeout=900)
      r.raise_for_status()
      data = r.json()
      break
    except (requests.RequestException, ValueError) as e:
      print('  failed on', url, str(e)[:120])
      time.sleep(20)
  if data is None:
    raise SystemExit('all Overpass mirrors failed; try again later')
  path.write_text(json.dumps(data))
  print(name, len(data['elements']), 'elements', round(time.time() - t), 's', 'OSM base', data['osm3s']['timestamp_osm_base'])

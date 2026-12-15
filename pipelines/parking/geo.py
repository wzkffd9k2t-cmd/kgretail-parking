"""Map geometry from Arlington GIS (arlgis.arlingtonva.us Open_Data, public):

  county.geo.json        Arlington County boundary (od_County_Polygon)
  areas.geo.json         the five RB Metro station planning areas (od_Planning_Corridors layer 1, CORR_CODE = 'RB'),
                         names aligned to the meter feed's metroAreaName ('Court House' -> 'Courthouse')
  blocks_lines.geo.json  one feature per meter block (id = block_id): the street centerline segment(s) for that block,
                         nudged ~7 m toward the curb side named in the feed (NORTH/SOUTH/EAST/WEST; median and blank
                         stay on the centerline)

Block -> segment matching, in order:
  1. street segments with STBLOCK_HUNDRED = block number (rounded to 100) and STNAME = feed street (after aliases)
  2. nearest segment within 150 m of the block's meter centroid on the same street name
  3. nearest segment of any street within 40 m of the centroid
Unmatched blocks keep their dot in the app. Dec 14 2026 test: step 1 alone covered 98.8% of transactions.
"""
import json
import math
import os
import re
import time
import urllib.parse
import urllib.request
from collections import defaultdict

import config as C

ARC = 'https://arlgis.arlingtonva.us/arcgis/rest/services/Open_Data/'
GEO = os.path.join(C.WORK, 'geo')
ALIAS = {'LEE HWY': 'LANGSTON BLVD', 'FORT MYER': 'FORT MYER DR', 'NNELST': 'N NELSON ST', 'NQCYST': 'N QUINCY ST'}
AREA_NAME = {'Court House': 'Courthouse'}
SIDE_VEC = {'NORTH': (0, 1), 'SOUTH': (0, -1), 'EAST': (1, 0), 'WEST': (-1, 0)}
OFFSET_M = 7.0


def _pull(svc, lyr, fields, where='1=1', off=None):
    out, o = [], 0
    while True:
        p = {'where': where, 'outFields': fields, 'outSR': 4326, 'f': 'geojson', 'orderByFields': 'OBJECTID',
             'resultOffset': o, 'resultRecordCount': 2000, 'geometryPrecision': 6}
        if off:
            p['maxAllowableOffset'] = off
        u = f'{ARC}{svc}/FeatureServer/{lyr}/query?' + urllib.parse.urlencode(p)
        for t in range(5):
            try:
                with urllib.request.urlopen(u, timeout=300) as r:
                    j = json.load(r)
                break
            except Exception as e:  # noqa: BLE001
                err = e
                time.sleep(4 * (t + 1))
        else:
            raise RuntimeError(f'{svc}/{lyr}: {err}')
        fs = j.get('features', [])
        out += fs
        more = j.get('exceededTransferLimit') or (j.get('properties') or {}).get('exceededTransferLimit')
        if not fs or (len(fs) < 2000 and not more):
            return out
        o += len(fs)


def _norm(s):
    s = re.sub(r'\s+', ' ', (s or '').upper().strip())
    return ALIAS.get(s, s)


def _lines(g):
    return [g['coordinates']] if g['type'] == 'LineString' else list(g['coordinates'])


def _dist_m(lon, lat, line):
    """Distance from a point to a polyline, metres (local equirectangular)."""
    kx, ky = 111320 * math.cos(math.radians(lat)), 111320
    best = 1e18
    for (x1, y1), (x2, y2) in zip(line, line[1:]):
        ax, ay, bx, by = (x1 - lon) * kx, (y1 - lat) * ky, (x2 - lon) * kx, (y2 - lat) * ky
        dx, dy = bx - ax, by - ay
        t = 0 if dx == dy == 0 else max(0, min(1, -(ax * dx + ay * dy) / (dx * dx + dy * dy)))
        best = min(best, math.hypot(ax + t * dx, ay + t * dy))
    return best


def _offset(line, side):
    v = SIDE_VEC.get(side)
    if not v or len(line) < 2:
        return line
    lat = line[0][1]
    kx, ky = 111320 * math.cos(math.radians(lat)), 111320
    dx, dy = (line[-1][0] - line[0][0]) * kx, (line[-1][1] - line[0][1]) * ky
    n = math.hypot(dx, dy) or 1
    nx, ny = -dy / n, dx / n                       # left normal
    if nx * v[0] + ny * v[1] < 0:
        nx, ny = -nx, -ny
    if abs(nx * v[0] + ny * v[1]) < 0.35:         # side runs along the street (e.g. EAST on an east-west street)
        return line
    return [[round(x + nx * OFFSET_M / kx, 6), round(y + ny * OFFSET_M / ky, 6)] for x, y in line]


def build_geo(blocks):
    """blocks: list of dicts with block_id, block_nbr, street, side, lat, lon. Returns {name: FeatureCollection}."""
    os.makedirs(GEO, exist_ok=True)
    county = _pull('od_County_Polygon', 0, 'OBJECTID', off=0.00002)
    areas = _pull('od_Planning_Corridors', 1, 'CODE,NAME,CORR_CODE', "CORR_CODE='RB'", off=0.00001)
    streets = _pull('od_Street_Network', 0, 'STBLOCK_HUNDRED,STNAME')
    for f in areas:
        nm = f['properties'].get('NAME')
        f['properties'] = {'name': AREA_NAME.get(nm, nm), 'code': f['properties'].get('CODE')}
    for f in county:
        f['properties'] = {'name': 'Arlington County'}

    by_key, by_name = defaultdict(list), defaultdict(list)
    for f in streets:
        p = f['properties']
        nm = _norm(p.get('STNAME'))
        for ln in _lines(f['geometry']):
            by_key[(p.get('STBLOCK_HUNDRED') or 0, nm)].append(ln)
            by_name[nm].append(ln)
    all_lines = [ln for lst in by_name.values() for ln in lst]

    feats, how = [], defaultdict(int)
    for b in blocks:
        nm, hund = _norm(b['street']), int(b['block_nbr']) // 100 * 100
        segs = by_key.get((hund, nm))
        if segs:
            how['exact'] += 1
        elif b['lat'] is not None:
            cand = sorted(((_dist_m(b['lon'], b['lat'], ln), i) for i, ln in enumerate(by_name.get(nm, []))))
            if cand and cand[0][0] <= 150:
                segs = [by_name[nm][cand[0][1]]]
                how['same_street'] += 1
            else:
                d, ln = min(((_dist_m(b['lon'], b['lat'], ln), ln) for ln in all_lines), key=lambda t: t[0])
                if d <= 40:
                    segs = [ln]
                    how['nearest'] += 1
        if not segs:
            how['none'] += 1
            continue
        geom = [_offset(ln, (b['side'] or '').upper()) for ln in segs]
        feats.append({'type': 'Feature', 'id': b['block_id'], 'properties': {'id': b['block_id']},
                      'geometry': {'type': 'MultiLineString', 'coordinates': geom}})
    print('block lines:', dict(how))
    return {'county.geo.json': {'type': 'FeatureCollection', 'features': county},
            'areas.geo.json': {'type': 'FeatureCollection', 'features': areas},
            'blocks_lines.geo.json': {'type': 'FeatureCollection', 'features': feats}}, dict(how)

"""Context layers for the map: WMATA station entries/exits (5 RB stations) and VDOT traffic counts on metered streets.

Metro (WMATA Ridership Data Portal, public Tableau CSV export, no key):
  view TotalEntriesandExitsbyDay, filtered by "Station Name" and a list of dates ("Date=2026-11-01,2026-11-02,...").
  Daily faregate entries and exits (tap + estimated non-tap), history from 2023-01-01, about a 7-day lag.
  Holidays are not in this view (Nov 11 and Nov 26 2026 were absent); the app averages over the days present.
  Stored per month in work/agg/metro/YYYY-MM.parquet (synced to R2 agg/ with the other intermediates), so a refresh
  re-pulls only the last two months and any month still missing.

Traffic (VDOT_Bidirectional_Traffic_Volume_2025, VDOT Spatial Intelligence Group, public ArcGIS service):
  bidirectional ADT / AAWDT by road segment. Kept: segments with at least MIN_NEAR_M of length within NEAR_M of a
  metered block (blocks_lines), interstates and ramps dropped, the duplicate non-prime direction of divided roads dropped.

Station points: the OpenStreetMap station nodes the basemap draws (read from the OpenFreeMap tiles Dec 15 2026), so the
ring sits on the map's own station symbol.
"""
import csv
import datetime as dt
import io
import json
import math
import os
import time
import urllib.parse
import urllib.request

import duckdb

import config as C

WMATA = 'https://exttabanalytics.wmata.com/views/RidershipDataPortal-MetroRailRidershipSummary/TotalEntriesandExitsbyDay.csv'
METRO_FIRST = dt.date(2023, 1, 1)
# portal name -> (map label, meter-feed sub-area, lon, lat)
STATIONS = {
    'Rosslyn': ('Rosslyn', 'Rosslyn', -77.070910, 38.895980),
    'Court House': ('Court House', 'Courthouse', -77.085646, 38.890774),
    'Clarendon': ('Clarendon', 'Clarendon', -77.095249, 38.887074),
    'Virginia Sq-GMU': ('Virginia Square–GMU', 'Virginia Square', -77.103311, 38.882945),
    'Ballston-MU': ('Ballston–MU', 'Ballston', -77.111514, 38.882005),
    # the rest of Arlington's stations (rings on the map; not in the RB sub-area table)
    'Arlington Cemetery': ('Arlington Cemetery', None, -77.063084, 38.884619),
    'Pentagon': ('Pentagon', None, -77.054071, 38.869134),
    'Pentagon City': ('Pentagon City', None, -77.059425, 38.863044),
    'Crystal City': ('Crystal City', None, -77.050295, 38.857906),
    'Reagan National Airport': ('Ronald Reagan Washington National Airport', None, -77.044040, 38.853420),
    'East Falls Church': ('East Falls Church', None, -77.156821, 38.885980),
}
SHORT = {'Reagan National Airport': 'National Airport', 'Virginia Sq-GMU': 'Virginia Square', 'Ballston-MU': 'Ballston'}
METRO_DIR = os.path.join(C.AGG, 'metro')

VDOT = 'https://services.arcgis.com/p5v98VHDX9Atv3l7/ArcGIS/rest/services/VDOT_Bidirectional_Traffic_Volume_2025/FeatureServer/0/query'
ARL_BBOX = (-77.173, 38.827, -77.031, 38.935)
NEAR_M = 30.0          # a count segment counts as "on a metered street" where it runs within 30 m of a block line
MIN_NEAR_M = 60.0      # ... for at least 60 m of its length
_cache = {}


def _get(url, tries=5, timeout=180):
    for t in range(tries):
        try:
            req = urllib.request.Request(url, headers={'User-Agent': 'kgretail-parking/1.0'})
            return urllib.request.urlopen(req, timeout=timeout).read()
        except Exception as e:  # noqa: BLE001
            err = e
            time.sleep(5 * (t + 1))
    raise err


# ---------------------------------------------------------------- Metro
def _month_days(ym):
    d0 = dt.date.fromisoformat(ym + '-01')
    d1 = (d0.replace(day=28) + dt.timedelta(days=4)).replace(day=1)
    return [d0 + dt.timedelta(days=i) for i in range((d1 - d0).days)]


def pull_metro_month(ym):
    rows = []
    days = [d for d in _month_days(ym) if d <= dt.date.today()]
    for st in STATIONS:
        q = urllib.parse.urlencode({'Station Name': st, 'Date': ','.join(map(str, days))}, safe=',')
        body = _get(WMATA + '?' + q).decode('utf-8-sig')
        r = list(csv.reader(io.StringIO(body)))
        if not body.strip():                  # no data for these dates (before 2023-01, or not loaded yet)
            continue
        if r[0][:2] != ['Day of Date', 'Measure Names']:
            raise RuntimeError(f'WMATA export changed for {st} {ym}: {body[:200]!r}')
        vals = {}
        for day, m, v in r[1:]:
            d = dt.datetime.strptime(day, '%B %d, %Y').date()
            vals.setdefault(d, {})[m] = int(v.replace(',', '') or 0)
        for d, x in vals.items():
            rows.append((st, d, x.get('Entries', 0), x.get('Exits', 0)))
        time.sleep(0.5)
    os.makedirs(METRO_DIR, exist_ok=True)
    con = duckdb.connect()
    con.execute('create table m(station varchar, d date, entries integer, exits integer)')
    if rows:
        con.executemany('insert into m values (?, ?, ?, ?)', rows)
    con.execute(f"copy (select * from m order by station, d) to '{METRO_DIR}/{ym}.parquet' (format parquet)")
    return len(rows)


def refresh_metro(today=None):
    """Pull the last two months plus any month since 2023-01 with no file yet. Returns the months written."""
    today = today or dt.date.today()
    want, d = [], METRO_FIRST
    while d <= today:
        want.append(d.strftime('%Y-%m'))
        d = (d.replace(day=28) + dt.timedelta(days=4)).replace(day=1)
    have = set()
    if os.path.isdir(METRO_DIR):                # a month counts as done only if every station is in it
        con = duckdb.connect()
        for f in os.listdir(METRO_DIR):
            got = {r[0] for r in con.execute(f"select distinct station from read_parquet('{os.path.join(METRO_DIR, f)}')").fetchall()}
            if set(STATIONS) <= got:
                have.add(f[:7])
    todo = [m for m in want if m not in have] + [m for m in want[-2:] if m in have]
    for ym in todo:
        n = pull_metro_month(ym)
        print('metro', ym, n, flush=True)
    return todo


def metro_files(first_day, through, stage):
    """station x day file for the app (days first_day..through) and the station points."""
    files = sorted(os.path.join(METRO_DIR, f) for f in os.listdir(METRO_DIR)) if os.path.isdir(METRO_DIR) else []
    if not files:
        return []
    con = duckdb.connect()
    con.execute(f"""copy (select station, d, entries, exits from read_parquet({files})
                    where d >= '{first_day}' and d <= '{through}' order by station, d)
                    to '{stage}/metro.parquet' (format parquet, compression zstd)""")
    feats = [{'type': 'Feature', 'geometry': {'type': 'Point', 'coordinates': [lon, lat]},
              'properties': {'station': st, 'name': label, 'short': SHORT.get(st, label), 'area': area, 'rb': area is not None}}
             for st, (label, area, lon, lat) in STATIONS.items()]
    json.dump({'type': 'FeatureCollection', 'features': feats}, open(f'{stage}/metro_stations.geo.json', 'w'))
    return ['metro.parquet', 'metro_stations.geo.json']


# ---------------------------------------------------------------- traffic
def _xy(lon, lat, lat0):
    return (lon * 111320.0 * math.cos(math.radians(lat0)), lat * 110540.0)


def _seg_dist(p, a, b):
    ax, ay = a; bx, by = b; px, py = p
    dx, dy = bx - ax, by - ay
    L = dx * dx + dy * dy
    t = 0 if L == 0 else max(0, min(1, ((px - ax) * dx + (py - ay) * dy) / L))
    return math.hypot(px - ax - t * dx, py - ay - t * dy)


def _vdot_features():
    if 'vdot' in _cache:
        return _cache['vdot']
    out, off = [], 0
    while True:
        q = urllib.parse.urlencode({'where': '1=1', 'geometry': ','.join(map(str, ARL_BBOX)), 'geometryType': 'esriGeometryEnvelope',
                                    'inSR': 4326, 'outSR': 4326, 'spatialRel': 'esriSpatialRelIntersects', 'f': 'geojson',
                                    'outFields': 'ROUTE_COMMON_NAME,RTE_TYPE_CD,START_LABEL,END_LABEL,ADT,AAWDT,ADT_QUALITY,DATA_DATE',
                                    'orderByFields': 'OBJECTID', 'resultOffset': off, 'resultRecordCount': 2000})
        fc = json.loads(_get(VDOT + '?' + q))
        fs = fc.get('features', [])
        out += fs
        if len(fs) < 2000:
            break
        off += 2000
    _cache['vdot'] = out
    return out


# numbered state/US routes in Arlington -> the street name people use
ROUTE_NAMES = {'US-1': 'Richmond Hwy', 'US-29': 'Langston Blvd', 'US-50': 'Arlington Blvd', 'VA-120': 'Glebe Rd',
               'VA-237': 'Fairfax Dr / Washington Blvd', 'VA-27': 'Washington Blvd', 'VA-244': 'Columbia Pike',
               'VA-110': 'Richmond Hwy', 'VA-233': 'Airport Access Rd', 'VA-309': 'Old Dominion Dr', 'VA-124': 'Spout Run Pkwy'}


def _street(name):
    base = name.split(' (')[0].strip()
    code = base.rstrip('NSEWnsew') if base[:3] in ('US-', 'VA-', 'SR-') else None
    if code:
        return f"{ROUTE_NAMES[code]} ({code})" if code in ROUTE_NAMES else code
    words = []
    for w in base.split():
        lw = w.lower()
        words.append(w.upper() if lw in ('n', 's', 'e', 'w', 'ne', 'nw', 'se', 'sw') else lw if lw[:1].isdigit() else lw.capitalize())
    return ' '.join(words)


def traffic_file(blocks_lines, stage):
    lat0 = 38.88
    segs, grid = [], {}
    for f in blocks_lines['features']:
        g = f['geometry']
        lines = g['coordinates'] if g['type'] == 'MultiLineString' else [g['coordinates']]
        for ln in lines:
            pts = [_xy(x, y, lat0) for x, y in ln]
            for a, b in zip(pts, pts[1:]):
                i = len(segs); segs.append((a, b))
                for gx in range(int(min(a[0], b[0]) // 100) - 1, int(max(a[0], b[0]) // 100) + 2):
                    for gy in range(int(min(a[1], b[1]) // 100) - 1, int(max(a[1], b[1]) // 100) + 2):
                        grid.setdefault((gx, gy), []).append(i)

    def near(p):
        for i in grid.get((int(p[0] // 100), int(p[1] // 100)), []):
            if _seg_dist(p, *segs[i]) <= NEAR_M:
                return True
        return False

    keep, seen = [], set()
    for f in _vdot_features():
        a = f['properties']; g = f['geometry']
        name = a.get('ROUTE_COMMON_NAME') or ''
        if not g or not a.get('ADT') or a.get('RTE_TYPE_CD') == 'IS' or 'Ramp' in name or name.startswith(('I-', 'FR-')):
            continue
        key = (a.get('START_LABEL'), a.get('END_LABEL'), a.get('ADT'))
        if key in seen:                       # divided roads come twice (PR / NP or N / S): same counts, keep one
            continue
        lines = g['coordinates'] if g['type'] == 'MultiLineString' else [g['coordinates']]
        near_len = 0.0
        for ln in lines:
            pts = [_xy(x, y, lat0) for x, y in ln]
            for p, q in zip(pts, pts[1:]):
                L = math.hypot(q[0] - p[0], q[1] - p[1]); n = max(1, int(L // 10))
                for k in range(n):
                    m = (p[0] + (q[0] - p[0]) * (k + 0.5) / n, p[1] + (q[1] - p[1]) * (k + 0.5) / n)
                    if near(m):
                        near_len += L / n
        if near_len < MIN_NEAR_M:
            continue
        seen.add(key)
        street = _street(name)
        yr = dt.datetime.fromtimestamp(a['DATA_DATE'] / 1000, dt.timezone.utc).year if a.get('DATA_DATE') else None
        keep.append({'type': 'Feature', 'geometry': {'type': g['type'], 'coordinates':
                     [[[round(x, 6), round(y, 6)] for x, y in ln] for ln in g['coordinates']] if g['type'] == 'MultiLineString'
                     else [[round(x, 6), round(y, 6)] for x, y in g['coordinates']]},
                     'properties': {'street': street, 'from': a.get('START_LABEL'), 'to': a.get('END_LABEL'),
                                    'adt': a['ADT'], 'aawdt': a.get('AAWDT'), 'q': a.get('ADT_QUALITY'), 'year': yr}})
    json.dump({'type': 'FeatureCollection', 'features': keep}, open(f'{stage}/traffic.geo.json', 'w'), separators=(',', ':'))
    print('traffic segments on metered streets:', len(keep))
    return ['traffic.geo.json'], len(keep)

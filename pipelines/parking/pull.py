"""Pull raw parking transactions one local (America/New_York) day at a time into work/raw/YYYY-MM/YYYY-MM-DD.parquet.

Day boundaries are local midnights: the feed stores Eastern wall-clock time mislabeled with a 'Z' suffix.
Each call is one time slice; a slice that returns the 20,000-row cap is split in half and re-pulled.
The feed has no unique key, so rows are de-duplicated on all columns after the day is assembled.

  python pull.py 2025-10-01 2025-11-30            # pull a date range (skips days already on disk)
  python pull.py 2025-10-01 2025-11-30 --force    # re-pull even if on disk
"""
import argparse
import concurrent.futures as cf
import datetime as dt
import json
import os
import time
import urllib.parse
import urllib.request

import pyarrow as pa
import pyarrow.parquet as pq

import config as C

SCHEMA = pa.schema([(f, pa.string()) for f in C.FIELDS])


def _get(a_utc, b_utc):
    f = f"startDtm ge {a_utc:%Y-%m-%dT%H:%M:%S}.000Z and startDtm lt {b_utc:%Y-%m-%dT%H:%M:%S}.000Z"
    q = urllib.parse.urlencode({'$filter': f, '$select': ','.join(C.FIELDS), '$top': C.PAGE, '$orderby': 'startDtm'})
    err = None
    for t in range(6):
        try:
            with urllib.request.urlopen(C.API + '?' + q, timeout=300) as r:
                return json.load(r)
        except Exception as e:  # noqa: BLE001  (network, 5xx, truncated JSON)
            err = e
            time.sleep(5 * (t + 1))
    raise RuntimeError(f'pull failed {a_utc}..{b_utc}: {err}')


def _slice(a, b):
    rows = _get(a, b)
    if len(rows) >= C.PAGE:
        m = a + (b - a) / 2
        return _slice(a, m) + _slice(m, b)
    return rows


def utc_bounds(day):
    """The feed's timestamps are Eastern wall-clock time with a 'Z' suffix (verified Dec 11 2026: activity runs
    08:00-19:59 'Z' on blocks signed 8AM-8PM). So a local day is simply DAYT00:00Z to the next DAYT00:00Z."""
    a = dt.datetime.combine(day, dt.time(0))
    return a, a + dt.timedelta(days=1)


def day_path(day):
    return os.path.join(C.RAW, f'{day:%Y-%m}', f'{day:%Y-%m-%d}.parquet')


def pull_day(day, force=False):
    p = day_path(day)
    if os.path.exists(p) and not force:
        return day, None
    a, b = utc_bounds(day)
    rows = _slice(a, b)
    seen, out = set(), []
    for r in rows:
        rec = tuple(None if r.get(f) is None else str(r.get(f)) for f in C.FIELDS)
        if rec in seen:
            continue
        seen.add(rec)
        out.append(rec)
    cols = list(zip(*out)) if out else [[] for _ in C.FIELDS]
    tbl = pa.table({f: pa.array(list(c), pa.string()) for f, c in zip(C.FIELDS, cols)}, schema=SCHEMA)
    os.makedirs(os.path.dirname(p), exist_ok=True)
    tmp = p + '.tmp'
    pq.write_table(tbl, tmp, compression='zstd')
    os.replace(tmp, p)                      # never leaves a half-written day on disk
    return day, len(out)


def pull_range(d0, d1, force=False, workers=3):
    days = [d0 + dt.timedelta(days=i) for i in range((d1 - d0).days + 1)]
    with cf.ThreadPoolExecutor(workers) as ex:   # 3 parallel calls: polite to the county API
        for day, n in ex.map(lambda d: pull_day(d, force), days):
            if n is not None:
                print(f'{day} {n}', flush=True)


if __name__ == '__main__':
    ap = argparse.ArgumentParser()
    ap.add_argument('start'); ap.add_argument('end')
    ap.add_argument('--force', action='store_true')
    ap.add_argument('--workers', type=int, default=3)
    a = ap.parse_args()
    pull_range(dt.date.fromisoformat(a.start), dt.date.fromisoformat(a.end), a.force, a.workers)

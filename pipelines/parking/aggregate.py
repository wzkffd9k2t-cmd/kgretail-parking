"""Roll one month of raw transactions into three small per-month intermediates (work/agg/...):

  hourly/YYYY-MM.parquet      block_id, d, hr, sessions, occ_min, rev_c       (ALL days; quality flags applied later)
  daycounts/YYYY-MM.parquet   d, src, n                                        (drives feed-gap / holiday detection)
  blockstats/YYYY-MM.parquet  per block: area, lat, lon, est. paid spaces, rate mode, max hours, rows, first/last day

Block identity = blockNbr | street | side. Not meterId: ParkMobile rows carry no meterId, and single-space IPS meters were
swapped for Cale pay stations over time, so meter IDs do not survive the history. Block IDs come from an append-only
registry (blocks_registry.csv, committed to git) so a block keeps its ID forever and incremental runs never renumber.

Hour attribution:
  sessions  counted in the hour the session STARTS
  occ_min   paid minutes spread across every hour the session covers (capped at 12h) -> drives occupancy
  rev_c     revenue in cents, booked in the start hour
"""
import csv
import glob
import os
import sys

import duckdb

import appfix
import config as C


def load_registry():
    reg = {}
    if os.path.exists(C.REGISTRY):
        with open(C.REGISTRY, newline='') as f:
            for r in csv.DictReader(f):
                reg[r['block_key']] = int(r['block_id'])
    return reg


def save_registry(reg):
    tmp = C.REGISTRY + '.tmp'
    with open(tmp, 'w', newline='') as f:
        w = csv.writer(f)
        w.writerow(['block_id', 'block_key'])
        for k, v in sorted(reg.items(), key=lambda kv: kv[1]):
            w.writerow([v, k])
    os.replace(tmp, C.REGISTRY)


# Cleaned transaction view over one month of raw day files
CLEAN = """
create or replace temp view tx as
with r as (select * from read_parquet({files}, union_by_name=true))
select
  transactionSourceCode as src,
  cast(blockNbr as integer) || '|' || upper(trim(regexp_replace(sourceStreetDisplayName, '\\s+', ' ', 'g'))) || '|' || upper(coalesce(sideDirectionName, '')) as block_key,
  -- startDtm/endDtm are Eastern wall-clock time despite the trailing 'Z': read them as naive local timestamps
  cast(replace(startDtm, 'Z', '') as timestamp) as s,
  least(cast(replace(endDtm, 'Z', '') as timestamp),
        cast(replace(startDtm, 'Z', '') as timestamp) + interval {cap} minute) as e,
  cast(replace(endDtm, 'Z', '') as timestamp) as e_raw,
  round(coalesce(try_cast(transactionAmt as double), 0) * 100)::integer as amt_c,
  metroAreaName as area,
  try_cast(latitudeCrd as double) as lat, try_cast(longitudeCrd as double) as lon,
  zoneNbr as zone, try_cast(zoneSpaceCnt as double) as zone_spaces,
  try_cast(dollarPerHourRate as double) as rate, try_cast(maxHoursCnt as double) as max_hours,
  timeRestrictionDsc as restriction
from r
where blockNbr is not null and sourceStreetDisplayName is not null
  and endDtm > startDtm
"""


def aggregate_month(ym):
    files = sorted(glob.glob(os.path.join(C.RAW, ym, '*.parquet')))
    if not files:
        print(ym, 'no raw files'); return
    con = duckdb.connect()
    con.execute(CLEAN.format(files=files, cap=C.MAX_SESSION_MIN))
    con.execute("create temp table tx_m as select * from tx")

    reg = load_registry()
    new = [k for (k,) in con.execute('select distinct block_key from tx_m order by 1').fetchall() if k not in reg]
    nxt = max(reg.values(), default=0) + 1
    for k in new:
        reg[k] = nxt; nxt += 1
    if new:
        save_registry(reg)
        print(ym, 'new blocks', len(new))
    con.execute('create temp table reg(block_key varchar, block_id usmallint)')
    con.executemany('insert into reg values (?, ?)', list(reg.items()))

    for sub in ('hourly', 'daycounts', 'blockstats'):
        os.makedirs(os.path.join(C.AGG, sub), exist_ok=True)

    # hourly: explode each session over the hours it covers
    con.execute(f"""
    copy (
      with x as (
        select g.block_id, t.s, t.e, t.amt_c,
               unnest(generate_series(date_trunc('hour', t.s), date_trunc('hour', t.e - interval 1 second), interval 1 hour)) as hs
        from tx_m t join reg g using (block_key))
      select block_id, cast(hs as date) as d, hour(hs)::utinyint as hr,
             count(*) filter (where date_trunc('hour', s) = hs)::uinteger as sessions,
             round(sum(epoch(least(e, hs + interval 1 hour)) - epoch(greatest(s, hs))) / 60.0)::uinteger as occ_min,
             coalesce(sum(amt_c) filter (where date_trunc('hour', s) = hs), 0)::uinteger as rev_c
      from x group by all order by d, block_id, hr
    ) to '{os.path.join(C.AGG, 'hourly', ym + '.parquet')}' (format parquet, compression zstd)""")

    # one '_pulled' marker per raw day file, so a day that was pulled and came back empty still counts as a day
    pulled = [os.path.basename(f)[:10] for f in files]
    con.execute('create temp table pulled(d date)')
    con.executemany('insert into pulled values (?)', [(d,) for d in pulled])
    con.execute(f"""
    copy (select * from (
            select cast(s as date) as d, coalesce(src, 'unknown') as src, count(*)::uinteger as n from tx_m group by all
            union all select d, '_pulled', 0::uinteger from pulled) order by 1, 2)
    to '{os.path.join(C.AGG, 'daycounts', ym + '.parquet')}' (format parquet, compression zstd)""")

    # blockstats: est. paid spaces = sum over the block's zones of each zone's max zoneSpaceCnt this month
    con.execute(f"""
    copy (
      with z as (select block_key, zone, max(zone_spaces) as sp from tx_m where zone is not null group by all)
      select g.block_id, t.block_key,
             mode(t.area) as area,
             median(t.lat) as lat, median(t.lon) as lon,
             (select sum(sp) from z where z.block_key = t.block_key) as spaces,
             mode(t.rate) as rate, mode(t.max_hours) as max_hours, mode(t.restriction) as restriction,
             count(*)::uinteger as n, min(cast(t.s as date)) as first_d, max(cast(t.s as date)) as last_d
      from tx_m t join reg g using (block_key) group by all order by g.block_id
    ) to '{os.path.join(C.AGG, 'blockstats', ym + '.parquet')}' (format parquet, compression zstd)""")
    n = con.execute('select count(*) from tx_m').fetchone()[0]
    print(ym, 'rows', n, flush=True)
    # zone-hour paid time for the sensor comparison. Months inside the app-repair window get theirs from adjust_only.
    if ym >= C.SENSOR_FIRST_MONTH and not (C.ADJ_FIRST_MONTH <= ym <= C.ADJ_LAST_MONTH):
        appfix.zone_hour(con, ym, 'tx_m')


def month_shift(ym, k):
    y, m = int(ym[:4]), int(ym[5:7]) + k
    y, m = y + (m - 1) // 12, (m - 1) % 12 + 1
    return f'{y:04d}-{m:02d}'


def zone_only(ym):
    """Zone-hour paid time for one month of stored raw days, nothing else (months outside the app-repair window)."""
    files = sorted(glob.glob(os.path.join(C.RAW, ym, '*.parquet')))
    if not files:
        print(ym, 'no raw files'); return
    con = duckdb.connect()
    con.execute(CLEAN.format(files=files, cap=C.MAX_SESSION_MIN))
    con.execute("create temp table tx_m as select * from tx")
    con.execute('create temp table reg(block_key varchar, block_id usmallint)')
    con.executemany('insert into reg values (?, ?)', list(load_registry().items()))
    appfix.zone_hour(con, ym, 'tx_m')
    print(ym, 'zone-hour written', flush=True)


def adjust_only(ym):
    """Repaired app rows for one month -> agg/hourly_adj, agg/daycounts_adj, agg/adjstats (see appfix.py). The as-recorded
    intermediates are not touched. Prices are estimated from this month plus the month before and after it, so those
    raw months should be on disk too (run.py reagg fetches them); a missing neighbour only means fewer rows to learn from."""
    files = sorted(glob.glob(os.path.join(C.RAW, ym, '*.parquet')))
    if not files:
        print(ym, 'no raw files'); return
    near = [f for k in (-1, 1) for f in sorted(glob.glob(os.path.join(C.RAW, month_shift(ym, k), '*.parquet')))]
    con = duckdb.connect()
    con.execute(CLEAN.format(files=files + near, cap=C.MAX_SESSION_MIN))
    con.execute("create temp table tx_est as select * from tx")
    con.execute(CLEAN.format(files=files, cap=C.MAX_SESSION_MIN))
    con.execute("create temp table tx_m as select * from tx")
    con.execute('create temp table reg(block_key varchar, block_id usmallint)')
    con.executemany('insert into reg values (?, ?)', list(load_registry().items()))
    con.execute('create temp table pulled(d date)')
    con.executemany('insert into pulled values (?)', [(os.path.basename(f)[:10],) for f in files])
    print(ym, 'estimating from', len(files) + len(near), 'raw days', flush=True)
    appfix.adjust_month(con, ym, est='tx_est')


if __name__ == '__main__':
    for ym in sys.argv[1:] or sorted(os.listdir(C.RAW)):
        aggregate_month(ym)

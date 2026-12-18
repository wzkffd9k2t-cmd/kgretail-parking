"""County parking sensors -> per block and hour, next to the paid time for the same zones.

Source: Arlington County "Performance Parking History" (surface/in-ground sensors, the two Metro corridors). One row per
curb zone, day, hour and metric: occupancy_percent (share of the hour the zone's spaces were occupied), total_sessions,
average_dwell_time. Zones come from "Performance Parking Zones": curb_zone_id, num_spaces and cellzone, which is the
ParkMobile zone number the transaction feed carries as zoneNbr. That number is the join.

  agg/sensor/YYYY-MM.parquet   block_id, d, hr,
      sen_cap   space-minutes the sensors covered (spaces x 60, zone-hours with an occupancy reading)
      sen_min   space-minutes occupied (occupancy clipped to 0..1)
      sen_n     parking sessions the sensors counted
      paid_min  paid minutes in the same zones and hours (agg/zonehour: repaired app times where that applies)
      paid_n    paid sessions started in the same zones and hours

A zone is attached to the block where most of its paid sessions are. Sensor zones with no zone number, or whose zone
never appears in the transaction feed, cannot be placed on a block and are left out (counted in the printout).
Known quirks, left visible rather than smoothed: a few zone-days report occupancy above 100% (clipped); the session
count drops about 30% from Feb 2026 with little change in occupancy, so paid share is best read on minutes.
"""
import glob
import os
import urllib.request

import duckdb

import config as C

RAWDIR = os.path.join(C.WORK, 'sensor_raw')


def pull():
    os.makedirs(RAWDIR, exist_ok=True)
    for url in (C.SENSOR_ZONES_URL, C.SENSOR_HISTORY_URL):
        dst = os.path.join(RAWDIR, os.path.basename(url))
        with urllib.request.urlopen(url, timeout=600) as r, open(dst + '.tmp', 'wb') as f:
            while True:
                b = r.read(1 << 22)
                if not b:
                    break
                f.write(b)
        os.replace(dst + '.tmp', dst)
        print('sensor file', os.path.basename(dst), os.path.getsize(dst), flush=True)


def aggregate():
    """Reads the two bulk files and agg/zonehour/*. Writes agg/sensor/YYYY-MM.parquet. Returns the months written."""
    zh = sorted(glob.glob(os.path.join(C.AGG, 'zonehour', '*.parquet')))
    if not zh:
        print('no zone-hour files: sensors skipped'); return []
    os.makedirs(os.path.join(C.AGG, 'sensor'), exist_ok=True)
    con = duckdb.connect()
    con.execute("set preserve_insertion_order=false")
    hist = os.path.join(RAWDIR, os.path.basename(C.SENSOR_HISTORY_URL))
    zones = os.path.join(RAWDIR, os.path.basename(C.SENSOR_ZONES_URL))
    con.execute(f"""create table z as select curb_zone_id as zid, any_value(cellzone) as zone, max(try_cast(num_spaces as double)) as sp
                    from read_csv('{zones}', delim='|', header=true, all_varchar=true, quote='') group by 1""")
    cols = "{'curb_place_type':'varchar','curb_place_id':'varchar','metric_type':'varchar','date':'varchar','hour':'varchar','value':'varchar'}"
    con.execute(f"""create table h as
        select curb_place_id as zid, cast(date as date) as d, cast(hour as utinyint) as hr,
               max(try_cast(value as double)) filter (where metric_type = 'occupancy_percent') as occ,
               max(try_cast(value as double)) filter (where metric_type = 'total_sessions') as sess
        from read_csv('{hist}', delim='|', header=true, columns={cols}) group by all""")
    con.execute(f"create table zh as select * from read_parquet({zh})")
    # a zone goes to the block that holds most of its paid sessions
    con.execute("""create table zb as select zone, arg_max(block_id, n) as block_id from
                   (select zone, block_id, sum(sessions) as n from zh group by all) group by 1""")
    con.execute("""create table sz as
        select z.zone, h.d, h.hr, sum(z.sp * 60) as sen_cap, sum(least(greatest(h.occ, 0), 1) * z.sp * 60) as sen_min, coalesce(sum(h.sess), 0) as sen_n
        from h join z using (zid) where z.zone is not null and z.sp > 0 and h.occ is not null group by all""")
    con.execute("create table pz as select zone, d, hr, sum(occ_min) as paid_min, sum(sessions) as paid_n from zh group by all")
    st = con.execute("""select (select count(distinct zid) from h), (select count(distinct h.zid) from h join z using (zid) where z.zone is not null and z.sp > 0),
                               (select count(distinct zone) from sz), (select count(distinct zone) from sz where zone in (select zone from zb)), min(d), max(d) from sz""").fetchone()
    print('sensor zones in history', st[0], '| with a zone number and spaces', st[1], '| zone numbers', st[2], '| placed on a block', st[3], '|', st[4], '..', st[5], flush=True)
    months = [m for (m,) in con.execute("select distinct strftime(d, '%Y-%m') from sz order by 1").fetchall()]
    for ym in months:
        con.execute(f"""copy (
            select b.block_id, s.d, s.hr, round(sum(s.sen_cap))::uinteger as sen_cap, round(sum(s.sen_min))::uinteger as sen_min, round(sum(s.sen_n))::uinteger as sen_n,
                   round(coalesce(sum(p.paid_min), 0))::uinteger as paid_min, round(coalesce(sum(p.paid_n), 0))::uinteger as paid_n
            from sz s join zb b using (zone) left join pz p on p.zone = s.zone and p.d = s.d and p.hr = s.hr
            where strftime(s.d, '%Y-%m') = '{ym}' group by all order by 2, 1, 3
        ) to '{os.path.join(C.AGG, 'sensor', ym + '.parquet')}' (format parquet, compression zstd)""")
    print('sensor months written:', len(months), months[:1], months[-1:], flush=True)
    return months


if __name__ == '__main__':
    pull()
    aggregate()

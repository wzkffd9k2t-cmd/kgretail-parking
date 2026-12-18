"""Build the browser-facing files in work/out/ from the per-month intermediates in work/agg/.

  day_quality.parquet   one row per calendar day: source counts, same-weekday medians, flag, holiday name, era
  month_days.parquet    ym x dow: number of clean ('ok') days and all days -> per-day normalization for the cube
  hourly/YYYY-MM.parquet block_id x date x hour (all days; the browser joins day_quality to drop flagged days)
  cube.parquet          block_id x month x dow x hour, clean days only (long ranges, 2017-present in one file)
  block_month.parquet   block_id x month totals, clean days only (trendlines; loaded at startup)
  blocks.parquet/.geojson  block attributes + point geometry
  rate_hist.parquet     block_id x month modal $/hr (rate changes shown on the trendline)
  manifest.json         content-hashed file names, years present, data_through date. Uploaded last.

Every metric the app shows is normalized PER CLEAN DAY, so windows with dropped days (ParkMobile feed gaps, holidays,
storms) and windows of different length compare fairly.
"""
import datetime as dt
import glob
import hashlib
import json
import os
import shutil

import duckdb
import holidays

import config as C
import extra
import geo


def _files(sub, adjusted=False):
    """Per-month intermediates of one kind. adjusted: a month that has a repaired file (agg/<sub>_adj, see appfix.py)
    uses it in place of the as-recorded one."""
    fs = sorted(glob.glob(os.path.join(C.AGG, sub, '*.parquet')))
    if adjusted:
        fs = [a if os.path.exists(a) else f for f in fs for a in [os.path.join(C.AGG, sub + '_adj', os.path.basename(f))]]
    return fs


def _hash_name(path, out):
    h = hashlib.sha256(open(path, 'rb').read()).hexdigest()[:10]
    base, ext = os.path.splitext(path)
    if base.endswith('.geo'):
        base, ext = base[:-4], '.geo' + ext
    new = f'{base}.{h}{ext}'
    os.replace(path, new)
    return os.path.relpath(new, out).replace(os.sep, '/')


def build(first_day=None, out_dir=None, adjusted=False, sensors=False):
    """adjusted: use the repaired app rows where they exist. sensors: add the county sensor files. Both off = the
    build the live site has always had, byte for byte."""
    first_day = first_day or C.FIRST_DAY
    out_dir = out_dir or C.OUT
    stage = out_dir + '.tmp'
    shutil.rmtree(stage, ignore_errors=True)
    os.makedirs(os.path.join(stage, 'hourly'))
    con = duckdb.connect()
    first = first_day.isoformat()

    # ---------- day quality
    con.execute(f"create table dc as select * from read_parquet({_files('daycounts', adjusted)}) where d >= '{first}'")
    # data_through = the last day every MAJOR source has reached. The county loads ParkMobile and meter (Cale) rows on
    # different schedules (Dec 15 2026: ParkMobile through Dec 13, Cale through Dec 6); publishing past the slower one
    # would show a fake ~25% drop. Major = at least 5% of rows in the 60 days before the newest row (excludes the
    # retired IPS meters, last seen Nov 16 2026).
    through = con.execute("""
        with top as (select max(d) as t from dc where src <> '_pulled'),
        recent as (select src, sum(n) as n, max(d) as m from dc, top where src <> '_pulled' and d > t - interval 60 day group by src)
        select min(m) from recent where n >= 0.05 * (select sum(n) from recent)""").fetchone()[0]
    # spine = every day that was actually pulled (empty days included), up to the last day with data
    spine = [d for (d,) in con.execute(f"select distinct d from dc where src = '_pulled' and d <= '{through}' order by 1").fetchall()]
    con.execute('create table spine(d date)')
    con.executemany('insert into spine values (?)', [(d,) for d in spine])
    hol = holidays.US(subdiv='VA', years=range(first_day.year, through.year + 1))
    con.execute('create table hol(d date, name varchar)')
    con.executemany('insert into hol values (?, ?)', list(hol.items()))
    era_case = 'case ' + ' '.join(f"when s.d between '{a}' and '{b}' then '{n}'" for n, a, b in C.ERAS) + ' end'
    W = C.MEDIAN_WEEKS
    con.execute(f"""
    create table dq as
    with p as (
      select s.d, isodow(s.d)::utinyint as dow,
             coalesce(sum(n), 0)::uinteger as n_total,
             coalesce(sum(n) filter (where src = 'ParkMobile'), 0)::uinteger as n_pm,
             coalesce(sum(n) filter (where src not in ('ParkMobile', '_pulled')), 0)::uinteger as n_other
      from spine s left join dc using (d) group by s.d),
    m as (
      select *,
        median(n_total) over (partition by dow order by d range between interval {W*7} day preceding and interval {W*7} day following exclude current row) as med_total,
        median(n_pm)    over (partition by dow order by d range between interval {W*7} day preceding and interval {W*7} day following exclude current row) as med_pm,
        median(n_other) over (partition by dow order by d range between interval {W*7} day preceding and interval {W*7} day following exclude current row) as med_other,
        median(n_total) over (partition by dow order by d range between interval {W*7} day preceding and interval 1 day preceding) as med_before,
        median(n_total) over (partition by dow order by d range between interval 1 day following and interval {W*7} day following) as med_after
      from p)
    select m.d, m.dow, n_total, n_pm, n_other, med_total, med_pm, med_other,
      case
        -- ParkMobile (the app, ~2/3 of rows) missing while meters/pay stations look normal: a feed gap, not real demand
        when med_pm > 50 and n_pm < {C.GAP_RATIO} * med_pm and n_other >= {C.OTHER_OK_RATIO} * med_other then 'feed_gap'
        -- low vs BOTH neighbouring months of the same weekday: an isolated dip (holiday, storm, outage).
        -- A regime change (COVID shutdown) is low vs only one side and is kept as real data.
        when least(coalesce(med_before, med_after), coalesce(med_after, med_before)) > 50
             and n_total < {C.LOW_RATIO} * least(coalesce(med_before, med_after), coalesce(med_after, med_before)) then 'low'
      end as flag,
      h.name as holiday,
      {era_case.replace('s.d', 'm.d')} as era
    from m left join hol h on h.d = m.d order by m.d""")
    con.execute("alter table dq add column ok boolean; update dq set ok = flag is null")
    con.execute(f"copy dq to '{stage}/day_quality.parquet' (format parquet, compression zstd)")

    con.execute("""create table md as select date_trunc('month', d)::date as ym, dow,
                   count(*) filter (where ok)::usmallint as ok_days, count(*)::usmallint as all_days
                   from dq group by all order by 1, 2""")
    con.execute(f"copy md to '{stage}/month_days.parquet' (format parquet, compression zstd)")

    # ---------- hourly (re-aggregate: a session spilling past midnight on the last day lands in the next month's file)
    con.execute(f"""create view h as select block_id, d, hr, sum(sessions)::uinteger as sessions,
                    sum(occ_min)::uinteger as occ_min, sum(rev_c)::uinteger as rev_c
                    from read_parquet({_files('hourly', adjusted)}) where d >= '{first}' and d <= '{through}' group by all""")
    con.execute('create table hh as select * from h')
    years = [y for (y,) in con.execute('select distinct year(d) from hh order by 1').fetchall()]
    hmonths = [m for (m,) in con.execute("select distinct strftime(d, '%Y-%m') from hh order by 1").fetchall()]
    for ym in hmonths:
        # one file per month (~0.5-0.7 MB): a 13-week comparison loads ~8 small files, not two whole years
        con.execute(f"""copy (select * from hh where strftime(d, '%Y-%m') = '{ym}' order by d, block_id, hr)
                        to '{stage}/hourly/{ym}.parquet' (format parquet, compression zstd)""")

    # ---------- cube + block_month (clean days only)
    con.execute("""create table cube as
                   select block_id, date_trunc('month', d)::date as ym, isodow(d)::utinyint as dow, hr,
                          sum(sessions)::uinteger as sessions, sum(occ_min)::uinteger as occ_min, sum(rev_c)::uinteger as rev_c
                   from hh join dq using (d) where dq.ok group by all""")
    con.execute(f"copy (select * from cube order by block_id, ym, dow, hr) to '{stage}/cube.parquet' (format parquet, compression zstd, row_group_size 100000)")
    con.execute(f"""copy (select block_id, ym, sum(sessions)::uinteger as sessions, sum(occ_min)::uinteger as occ_min, sum(rev_c)::uinteger as rev_c
                    from cube group by all order by 1, 2) to '{stage}/block_month.parquet' (format parquet, compression zstd)""")

    # ---------- county sensors (test build): occupied space-minutes next to paid minutes for the same zones and hours
    sen = None
    sfiles = [f for f in _files('sensor') if os.path.basename(f)[:7] >= first[:7]] if sensors else []
    if sfiles:
        os.makedirs(os.path.join(stage, 'sensor'))
        cols = 'sum(sen_cap)::uinteger as sen_cap, sum(sen_min)::uinteger as sen_min, sum(sen_n)::uinteger as sen_n, sum(paid_min)::uinteger as paid_min, sum(paid_n)::uinteger as paid_n'
        con.execute(f"""create table sen as select block_id, d, hr, {cols} from read_parquet({sfiles})
                        where d >= '{first}' and d <= '{through}' group by all""")
        smonths = [m for (m,) in con.execute("select distinct strftime(d, '%Y-%m') from sen order by 1").fetchall()]
        for ym in smonths:
            con.execute(f"""copy (select * from sen where strftime(d, '%Y-%m') = '{ym}' order by d, block_id, hr)
                            to '{stage}/sensor/{ym}.parquet' (format parquet, compression zstd)""")
        con.execute(f"""copy (select block_id, date_trunc('month', d)::date as ym, isodow(d)::utinyint as dow, hr, {cols}
                        from sen join dq using (d) where dq.ok group by all order by 1, 2, 3, 4)
                        to '{stage}/sensor_cube.parquet' (format parquet, compression zstd, row_group_size 100000)""")
        s0, s1, nb = con.execute('select min(d), max(d), count(distinct block_id) from sen').fetchone()
        sen = {'first': str(s0), 'through': str(s1), 'months': smonths, 'blocks': nb}

    # ---------- blocks
    # only months inside this build's window, so a 2017+ build never picks up blocks seen only before 2017
    bfiles = [f for f in _files('blockstats') if os.path.basename(f)[:7] >= first[:7]]
    con.execute(f"create table bs as select * from read_parquet({bfiles}, filename=true)")
    con.execute(f"""
    create table blocks as
    with recent as (select * from bs where last_d >= (select max(last_d) from bs) - interval 365 day)
    select b.block_id, any_value(b.block_key) as block_key,
           cast(split_part(any_value(b.block_key), '|', 1) as integer) as block_nbr,
           split_part(any_value(b.block_key), '|', 2) as street,
           split_part(any_value(b.block_key), '|', 3) as side,
           arg_max(b.area, b.n) as area,
           arg_max(b.lat, b.n) as lat, arg_max(b.lon, b.n) as lon,
           (select max(r.spaces) from recent r where r.block_id = b.block_id) as spaces,
           arg_max(b.rate, b.last_d) as rate, arg_max(b.max_hours, b.last_d) as max_hours,
           arg_max(b.restriction, b.last_d) as restriction,
           min(b.first_d) as first_d, max(b.last_d) as last_d, sum(b.n)::uinteger as rows_all
    from bs b group by b.block_id""")
    rb = ','.join(f"'{a}'" for a in C.RB_AREAS)
    con.execute(f"alter table blocks add column rb boolean; update blocks set rb = area in ({rb})")
    con.execute(f"copy (select * from blocks order by block_id) to '{stage}/blocks.parquet' (format parquet, compression zstd)")
    con.execute(f"""copy (select b.block_id, cast(split_part(filename, '/', -1)[1:7] || '-01' as date) as ym, b.rate
                    from bs b order by 1, 2) to '{stage}/rate_hist.parquet' (format parquet, compression zstd)""")
    feats = []
    for r in con.execute('select block_id, block_nbr, street, side, area, rb, lat, lon, spaces, rate, max_hours, restriction, first_d, last_d from blocks where lat is not null order by block_id').fetchall():
        (bid, nbr, st, side, area, isrb, lat, lon, sp, rate, mh, rs, f0, f1) = r
        feats.append({'type': 'Feature', 'id': bid,
                      'geometry': {'type': 'Point', 'coordinates': [round(lon, 6), round(lat, 6)]},
                      'properties': {'id': bid, 'name': f'{nbr} {st.title()}' + (f' ({side.title()} side)' if side else ''),
                                     'area': area, 'rb': isrb, 'spaces': sp, 'rate': rate, 'max_hours': mh,
                                     'restriction': rs, 'first': str(f0), 'last': str(f1)}})
    json.dump({'type': 'FeatureCollection', 'features': feats}, open(f'{stage}/blocks.geo.json', 'w'), separators=(',', ':'))

    # ---------- map geometry: county outline, RB station areas, block street segments (Arlington GIS)
    blist = [dict(zip(['block_id', 'block_nbr', 'street', 'side', 'lat', 'lon'], r)) for r in
             con.execute('select block_id, block_nbr, street, side, lat, lon from blocks order by block_id').fetchall()]
    geo_files, geo_match = geo.build_geo(blist)
    for name, fc in geo_files.items():
        json.dump(fc, open(f'{stage}/{name}', 'w'), separators=(',', ':'))

    # ---------- context layers: WMATA station entries/exits, VDOT counts on metered streets
    extra.metro_files(first, through, stage)
    _, n_traffic = extra.traffic_file(geo_files['blocks_lines.geo.json'], stage)

    # ---------- manifest (hashed names -> immutable caching; manifest itself is no-cache)
    files = {}
    for p in sorted(glob.glob(os.path.join(stage, '**', '*.*'), recursive=True)):
        rel = os.path.relpath(p, stage).replace(os.sep, '/')
        files[rel] = None
    shutil.rmtree(out_dir, ignore_errors=True)
    os.replace(stage, out_dir)
    out = {}
    for rel in files:
        out[rel] = _hash_name(os.path.join(out_dir, rel), out_dir)
    counts = {k: v for k, v in zip(['hourly_rows', 'cube_rows', 'blocks', 'days', 'ok_days'], con.execute(
        "select (select count(*) from hh), (select count(*) from cube), (select count(*) from blocks), (select count(*) from dq), (select count(*) from dq where ok)").fetchone())}
    manifest = {'built': dt.datetime.now(dt.timezone.utc).isoformat(timespec='seconds'), 'data_through': str(through),
                'first_day': first, 'years': years, 'hourly_months': hmonths, 'rb_areas': C.RB_AREAS, 'files': out, 'counts': counts,
                'sizes': {k: os.path.getsize(os.path.join(out_dir, v)) for k, v in out.items()}, 'geo_match': geo_match,
                'traffic_segments': n_traffic}
    if sen:
        manifest['sensor'] = sen
    afiles = _files('adjstats') if adjusted else []
    if afiles:                                     # what the app-row repair changed, for the methodology panel
        keys = ['app_rows', 'a_rows', 'a_rows_priced', 'a_rows_changed', 'a_min_before', 'a_min_after', 'b_free_dropped', 'b_free_min', 'b_fee_rows', 'b_fee_cents']
        r = con.execute(f"select min(ym), max(ym), count(*), {', '.join(f'sum({k})::bigint' for k in keys)} from read_parquet({afiles})").fetchone()
        manifest['adjusted'] = dict(zip(['from', 'to', 'months'] + keys, r))
    json.dump(manifest, open(os.path.join(out_dir, 'manifest.json'), 'w'), indent=1)
    print(json.dumps({'data_through': manifest['data_through'], 'counts': counts}, default=str))
    return manifest


if __name__ == '__main__':
    build()

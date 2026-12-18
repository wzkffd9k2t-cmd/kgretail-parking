"""Repairs to app (ParkMobile) rows in the county feed. Output is a PARALLEL set of intermediates (agg/*_adj), so the
original intermediates stay exactly as the feed gave them and a build can use either set.

What is wrong in the feed (found Dec 17 2026, verified against raw rows):

  A. Mar 18 2024 .. Dec 9 2025   endDtm = startDtm + transactionAmt / dollarPerHourRate, and dollarPerHourRate is the
     posted BASE rate. Once performance parking changed the price of a zone, paid time is off by actual price / base
     rate. Example: Oct 15 2025, 4100 Wilson Blvd north side, 2-hour limit, $8.50 paid -> 291 minutes recorded
     (8.50 / 1.75); at the $4.25 the app charged it is 120. Amounts and session counts are right.
  B. Dec 10 2025 .. Jan 21 2026  end times are right, but every amount includes the app's transaction fee (45 cents,
     55 cents from the evening of Dec 31) and the feed also carries free-period sessions: fee only, running to the next
     enforcement start (a Saturday-morning session in a Mon-Fri zone "ends" Monday 7:59 AM).
  From Jan 22 2026 the rows need no repair.

Repair B is arithmetic: drop the fee-only sessions, take the fee off the rest. Checked against the weeks after Jan 22:
sessions per day, paid time and dollars per session then line up hour by hour.

Repair A needs the price the app actually charged, which the feed does not carry. Pay-station (Cale) rows show the
pay-station price, but the app's price table is not always the same (Feb 2026: same price for 84% of app rows; the
usual gap is 50 cents). So the app price is ESTIMATED from the app's own amounts, per zone, day class, start hour and
price period, by maximum likelihood over 25-cent prices: under the true price p, amount / p is a whole number of
minutes, the popular choices (60, 120, 30, 90 ...) dominate, and almost nothing runs past the posted time limit.
Two rounding rules exist in the feed: most zones charge to the cent; legacy zones round UP to the next nickel.
A light prior prefers the pay-station price, the posted base rate and 50-cent steps from it.

App prices change on the county's price-change dates, the same day as the pay stations (checked on Mar 10 and Jun 9
2025), and hold until the next one. So a month is estimated together with the months before and after it, inside the
same price period; the short halves of a month that holds a price change get enough rows that way.

Tested where the truth is visible: Oct 2025 estimates against the prices the same zones show in Feb 2026, when the
feed's end times are right. Cells that are not clear are LEFT AS RECORDED and counted in adjstats, so the repair is
conservative: it removes most of the overstatement and leaves the rest in place.
"""
import os

import config as C

CAND = [x / 4 for x in range(2, 21)]            # candidate prices: $0.50 .. $5.00 in 25-cent steps
STATS = ['ym', 'app_rows', 'a_rows', 'a_rows_priced', 'a_rows_changed', 'a_min_before', 'a_min_after',
         'b_free_dropped', 'b_free_min', 'b_fee_rows', 'b_fee_cents']


def _w(m):
    """Relative popularity of a paid duration of m whole minutes (m is a SQL integer expression)."""
    return f"""(case when {m} <= 0 then 0.02 when {m} > coalesce(max_hours, 24) * 60 + 1 then 0.02
                 when {m} in (60, 120) then 10.0 when {m} in (30, 90, 180, 240) then 5.0
                 when {m} in (15, 45, 75, 105, 150, 300, 360, 480, 600, 720) then 3.0
                 when {m} % 12 = 0 then 2.0 when {m} % 5 = 0 or {m} % 3 = 0 then 1.5 else 1.0 end)"""


def _ts(t):
    return f"timestamp '{t:%Y-%m-%d %H:%M:%S}'"


def _prep(con, src, dst):
    """src: cleaned rows (aggregate.CLEAN). dst: the same rows plus recorded minutes, start hour, day class, price period, fee."""
    per = ' + '.join(f"(cast(s as date) >= date '{d}')::integer" for d in C.PRICE_CHANGE_DATES)
    fee = 'case ' + ' '.join(f"when src = 'ParkMobile' and s >= {_ts(a)} and s < {_ts(b)} then {c}" for a, b, c in C.APP_FEE_WINDOWS) + ' else 0 end'
    con.execute(f"""create or replace temp table {dst} as
        select t.*, (epoch(e_raw) - epoch(s)) / 60.0 as mins, hour(s)::integer as hr,
               case when isodow(s) = 6 then 'sat' when isodow(s) = 7 then 'sun' else 'wk' end as dc,
               ({per}) as per, {fee} as fee_c
        from {src} t""")


def app_prices(con):
    """Reads e0 (the rows to estimate from). Writes ap(zone, dc, hr, per, p, how): the app price per cell, where clear."""
    con.execute('create or replace temp table cand as select unnest(%s)::double as p' % CAND)
    pm = f"src = 'ParkMobile' and amt_c > 0 and zone is not null and s >= {_ts(C.APP_BASE_RATE_START)} and s < {_ts(C.APP_BASE_RATE_END)}"
    # rounding rule per zone and price period; the zone's usual posted (base) rate
    con.execute(f"""create or replace temp table zrule as
        select zone, per, avg(case when amt_c % 5 = 0 then 1.0 else 0 end) >= 0.97 as nickel,
               (select b.rate from e0 b where b.zone = a.zone and b.rate is not null group by b.rate order by count(*) desc, b.rate limit 1) as zbase
        from e0 a where {pm} group by all""")
    # pay-station price per cell (prior only)
    con.execute("""create or replace temp table cale as
        select zone, dc, hr, per, cp, cn from (
          select *, sum(k) over (partition by zone, dc, hr, per) as cn,
                 row_number() over (partition by zone, dc, hr, per order by k desc, cp) as rk
          from (select zone, dc, hr, per, round(amt_c / 100.0 / (mins / 60) * 4) / 4 as cp, count(*) as k
                from e0 where src = 'Cale' and amt_c > 0 and mins >= 5 and mins <= 720 and zone is not null group by all))
        where rk = 1""")
    nick = 'greatest(' + ', '.join(f"case when tm - (fl - {k}) < 3.0 / p then {_w(f'(fl - {k})')} else 0.02 end" for k in range(6)) + ')'
    cent = f"case when abs(tm - rd) <= least(0.3 / p + 0.02, 0.35) then {_w('rd')} else 0.02 end"
    con.execute(f"""create or replace temp table sc as
        select zone, dc, hr, per, p, count(*) as n, sum(ln(case when nickel then {nick} else {cent} end)) as ll, min(zbase) as base
        from (select t.zone, t.dc, t.hr, t.per, t.max_hours, z.zbase, c.p, z.nickel, t.amt_c / (100 * c.p) * 60 as tm,
                     cast(floor(t.amt_c / (100 * c.p) * 60 + 1e-9) as integer) as fl, cast(round(t.amt_c / (100 * c.p) * 60) as integer) as rd
              from e0 t join zrule z using (zone, per), cand c where {pm})
        group by all""")
    con.execute("""create or replace temp table sc2 as
        select s.*, ll + n * (case when k.cn >= 3 and s.p = k.cp then 0.25 when k.cn >= 3 and abs(s.p - k.cp) <= 0.5 then 0.10 else 0 end
                              + case when s.p = s.base then 0.15 else 0 end
                              + case when s.base is not null and abs((s.p - s.base) / 0.5 - round((s.p - s.base) / 0.5)) < 0.01 then 0.10 else 0 end) as post
        from sc s left join cale k using (zone, dc, hr, per)""")
    con.execute("""create or replace temp table best as
        select zone, dc, hr, per, n, p, base, (post - post2) / n as margin
        from (select *, row_number() over w as rk, lead(post) over w as post2 from sc2
              window w as (partition by zone, dc, hr, per order by post desc, abs(p - coalesce(base, 1.75)), p))
        where rk = 1""")
    con.execute(f"alter table best add column ok boolean; update best set ok = n >= {C.ADJ_MIN_ROWS} and margin >= {C.ADJ_MIN_MARGIN}")
    # a clear cell at exactly twice or half its zone's dominant price is the classic misread (60 min read as 30): snap it
    con.execute("""create or replace temp table zdom as
        select zone, dc, per, p as zp, zn * 1.0 / sum(zn) over (partition by zone, dc, per) as share
        from (select zone, dc, per, p, sum(n) as zn from best where ok group by all)
        qualify row_number() over (partition by zone, dc, per order by zn desc, p) = 1""")
    con.execute("""create or replace temp table ap as
        select b.zone, b.dc, b.hr, b.per,
               case when z.share >= 0.6 and (b.p = 2 * z.zp or 2 * b.p = z.zp) then z.zp else b.p end as p, 'cell' as how
        from best b left join zdom z using (zone, dc, per) where b.ok""")
    # an unclear cell in a short price period takes its own price from the periods before and after when those agree
    con.execute("""insert into ap
        select b.zone, b.dc, b.hr, b.per, lo.p, 'period'
        from best b join ap lo on lo.zone = b.zone and lo.dc = b.dc and lo.hr = b.hr and lo.per = b.per - 1 and lo.how = 'cell'
                    join ap hi on hi.zone = b.zone and hi.dc = b.dc and hi.hr = b.hr and hi.per = b.per + 1 and hi.how = 'cell'
        where not b.ok and lo.p = hi.p""")
    # an unclear cell takes the price of the clear hours around it: both sides agree (any distance), or one side within
    # ADJ_FILL_ONE_SIDED_HOURS hours when there is no clear hour on the other side
    one = C.ADJ_FILL_ONE_SIDED_HOURS
    con.execute(f"""insert into ap
        select zone, dc, hr, per, coalesce(lo_p, hi_p), 'neighbour' from (
          select b.zone, b.dc, b.hr, b.per,
                 (select a.p from ap a where a.zone = b.zone and a.dc = b.dc and a.per = b.per and a.hr < b.hr order by a.hr desc limit 1) as lo_p,
                 (select a.hr from ap a where a.zone = b.zone and a.dc = b.dc and a.per = b.per and a.hr < b.hr order by a.hr desc limit 1) as lo_h,
                 (select a.p from ap a where a.zone = b.zone and a.dc = b.dc and a.per = b.per and a.hr > b.hr order by a.hr limit 1) as hi_p,
                 (select a.hr from ap a where a.zone = b.zone and a.dc = b.dc and a.per = b.per and a.hr > b.hr order by a.hr limit 1) as hi_h
          from best b where not b.ok and not exists (select 1 from ap x where x.zone = b.zone and x.dc = b.dc and x.hr = b.hr and x.per = b.per))
        where (lo_p is not null and hi_p is not null and lo_p = hi_p)
           or (lo_p is not null and hi_p is null and hr - lo_h <= {one}) or (hi_p is not null and lo_p is null and hi_h - hr <= {one})""")
    # Saturday cells still unpriced take the weekday price of the same zone and hour
    con.execute("""insert into ap
        select b.zone, b.dc, b.hr, b.per, w.p, 'weekday'
        from best b join ap w on w.zone = b.zone and w.per = b.per and w.hr = b.hr and w.dc = 'wk'
        where b.dc = 'sat' and not exists (select 1 from ap x where x.zone = b.zone and x.dc = b.dc and x.hr = b.hr and x.per = b.per)""")


def zone_hour(con, ym, src):
    """agg/zonehour/YYYY-MM.parquet: paid sessions and paid minutes per ParkMobile zone and hour (src: rows with zone,
    block_key, s, e). The county's parking sensors report by zone, so this is the level paid time is compared at."""
    os.makedirs(os.path.join(C.AGG, 'zonehour'), exist_ok=True)
    con.execute(f"""
    copy (
      with x as (
        select t.zone, g.block_id, t.s, t.e,
               unnest(generate_series(date_trunc('hour', t.s), date_trunc('hour', t.e - interval 1 second), interval 1 hour)) as hs
        from {src} t join reg g using (block_key) where t.zone is not null and t.e > t.s)
      select zone, block_id, cast(hs as date) as d, hour(hs)::utinyint as hr,
             count(*) filter (where date_trunc('hour', s) = hs)::uinteger as sessions,
             round(sum(epoch(least(e, hs + interval 1 hour)) - epoch(greatest(s, hs))) / 60.0)::uinteger as occ_min
      from x group by all order by d, zone, block_id, hr
    ) to '{os.path.join(C.AGG, 'zonehour', ym + '.parquet')}' (format parquet, compression zstd)""")


def adjust_month(con, ym, est='tx_m'):
    """Needs temp tables tx_m (this month's cleaned rows, with e_raw), reg and pulled in con. `est` names the cleaned
    rows the prices are estimated from: this month plus its neighbours when they are on disk (see aggregate.adjust_only).
    Writes agg/hourly_adj, agg/daycounts_adj and agg/adjstats for the month."""
    for sub in ('hourly_adj', 'daycounts_adj', 'adjstats'):
        os.makedirs(os.path.join(C.AGG, sub), exist_ok=True)
    start_a, end_a = _ts(C.APP_BASE_RATE_START), _ts(C.APP_BASE_RATE_END)
    _prep(con, 'tx_m', 'a0')
    _prep(con, est, 'e0')
    # 'used' = the hourly rate the feed's end time was computed at, when the row is amount / rate for a posted or standard base rate
    fits = lambda b: f"abs(mins - amt_c / (100 * {b}) * 60) <= greatest(1.5, 0.03 * amt_c / (100 * {b}) * 60)"
    con.execute(f"""alter table a0 add column used double; update a0 set used = case
        when amt_c <= 0 or mins <= 0 then null
        when rate > 0 and {fits('rate')} then rate
        {' '.join(f"when {fits(b)} then {b}" for b in (1.75, 1.5, 1.25, 1.0, 0.75))} end""")
    app_prices(con)
    # paid minutes: recorded, unless the row is an app row whose recorded time is just amount / base rate and the app
    # clearly charged something else. Fee-only rows (free-period sessions) are dropped; the fee comes off the rest.
    in_a = f"a.src = 'ParkMobile' and a.s >= {start_a} and a.s < {end_a} and a.amt_c > 0"
    con.execute(f"""create or replace temp table adj as
        select a.block_key, a.src, a.s, a.e, a.zone, a.mins, a.rate, a.used, a.amt_c as amt_raw, a.amt_c - a.fee_c as amt_c, a.fee_c,
               ap.p as app_p, ap.how, {in_a} as in_a,
               case when {in_a} and a.mins > 0 and ap.p is not null and a.used is not null and abs(ap.p - a.used) >= 0.2
                    then a.amt_c / (100 * ap.p) * 60 else a.mins end as mins2
        from a0 a left join ap on ap.zone = a.zone and ap.dc = a.dc and ap.hr = a.hr and ap.per = a.per
        where not (a.fee_c > 0 and a.amt_c <= a.fee_c)""")
    # rows that are not re-timed keep the exact end the as-recorded files use
    con.execute(f"""create or replace temp table adj2 as
        select block_key, zone, src, s, amt_c,
               case when mins2 <> mins then s + to_seconds(cast(round(least(mins2, {C.MAX_SESSION_MIN}) * 60) as bigint)) else e end as e
        from adj""")
    con.execute(f"""
    copy (
      with x as (
        select g.block_id, t.s, t.e, t.amt_c,
               unnest(generate_series(date_trunc('hour', t.s), date_trunc('hour', t.e - interval 1 second), interval 1 hour)) as hs
        from adj2 t join reg g using (block_key) where t.e > t.s)
      select block_id, cast(hs as date) as d, hour(hs)::utinyint as hr,
             count(*) filter (where date_trunc('hour', s) = hs)::uinteger as sessions,
             round(sum(epoch(least(e, hs + interval 1 hour)) - epoch(greatest(s, hs))) / 60.0)::uinteger as occ_min,
             coalesce(sum(amt_c) filter (where date_trunc('hour', s) = hs), 0)::uinteger as rev_c
      from x group by all order by d, block_id, hr
    ) to '{os.path.join(C.AGG, 'hourly_adj', ym + '.parquet')}' (format parquet, compression zstd)""")
    con.execute(f"""
    copy (select * from (
            select cast(s as date) as d, coalesce(src, 'unknown') as src, count(*)::uinteger as n from adj2 where e > s group by all
            union all select d, '_pulled', 0::uinteger from pulled) order by 1, 2)
    to '{os.path.join(C.AGG, 'daycounts_adj', ym + '.parquet')}' (format parquet, compression zstd)""")
    if ym >= C.SENSOR_FIRST_MONTH:
        zone_hour(con, ym, 'adj2')
    # one row of bookkeeping per month: how much was changed, and how much could not be
    cap = C.MAX_SESSION_MIN
    con.execute(f"""
    copy (
      select '{ym}' as ym,
        (select count(*) from a0 where src = 'ParkMobile')::bigint as app_rows,
        count(*) filter (where in_a)::bigint as a_rows,
        count(*) filter (where in_a and app_p is not null)::bigint as a_rows_priced,
        count(*) filter (where in_a and mins2 <> mins)::bigint as a_rows_changed,
        coalesce(round(sum(least(mins, {cap})) filter (where in_a)), 0)::bigint as a_min_before,
        coalesce(round(sum(least(mins2, {cap})) filter (where in_a)), 0)::bigint as a_min_after,
        (select count(*) from a0 where fee_c > 0 and amt_c <= fee_c)::bigint as b_free_dropped,
        (select coalesce(round(sum(least(mins, {cap}))), 0) from a0 where fee_c > 0 and amt_c <= fee_c)::bigint as b_free_min,
        count(*) filter (where fee_c > 0)::bigint as b_fee_rows,
        coalesce(sum(fee_c) filter (where fee_c > 0), 0)::bigint as b_fee_cents
      from adj
    ) to '{os.path.join(C.AGG, 'adjstats', ym + '.parquet')}' (format parquet, compression zstd)""")
    r = con.execute(f"select * from read_parquet('{os.path.join(C.AGG, 'adjstats', ym + '.parquet')}')").fetchone()
    print(ym, 'app repair', dict(zip(STATS, r)), flush=True)

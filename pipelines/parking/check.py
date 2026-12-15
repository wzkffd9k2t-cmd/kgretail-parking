"""Publish guard. Any failure raises, so the workflow stops before upload and the site keeps the last good data."""
import datetime as dt
import os

import duckdb

import config as C


def check(man, max_lag_days=None, out_dir=None):
    out_dir = out_dir or C.OUT
    p = lambda k: os.path.join(out_dir, man['files'][k])
    con = duckdb.connect()
    errs = []
    through = dt.date.fromisoformat(man['data_through'])
    lag = (dt.date.today() - through).days
    if max_lag_days is None:
        max_lag_days = int(os.environ.get('MAX_LAG_DAYS', '14'))
    if lag > max_lag_days:
        errs.append(f'data_through {through} is {lag} days old')
    if man['counts']['blocks'] < 300:
        errs.append(f"only {man['counts']['blocks']} blocks")
    # hourly totals must reconcile with the raw day counts for clean days (sessions counted once, by start hour)
    a = con.execute(f"""select sum(sessions) from read_parquet('{os.path.join(out_dir, 'hourly')}/*.parquet')""").fetchone()[0]
    b = con.execute(f"select sum(n_total) from read_parquet('{p('day_quality.parquet')}')").fetchone()[0]
    if b and abs(a - b) / b > 0.002:      # small gap allowed: rows with no block or end<=start are dropped
        errs.append(f'hourly sessions {a} vs raw rows {b}')
    c = con.execute(f"select sum(sessions) from read_parquet('{p('cube.parquet')}')").fetchone()[0]
    d = con.execute(f"""select sum(h.sessions) from read_parquet('{os.path.join(out_dir, 'hourly')}/*.parquet') h
                        join read_parquet('{p('day_quality.parquet')}') q using (d) where q.ok""").fetchone()[0]
    if c != d:
        errs.append(f'cube {c} != hourly clean-day sessions {d}')
    # newest 7 clean weekdays should not collapse vs the 8 weeks before (catches a silent feed break)
    r = con.execute(f"""with q as (select * from read_parquet('{p('day_quality.parquet')}') where dow <= 5)
        select (select avg(n_total) from (select n_total from q order by d desc limit 5)),
               (select median(n_total) from (select n_total from q order by d desc limit 40 offset 5))""").fetchone()
    if r[1] and r[0] < 0.5 * r[1]:
        errs.append(f'latest weekdays avg {r[0]:.0f} vs prior median {r[1]:.0f}')
    if errs:
        raise SystemExit('CHECK FAILED: ' + '; '.join(errs))
    print('check ok', {'sessions': a, 'raw_rows': b, 'lag_days': lag})

"""Orchestrator.

  python run.py backfill 2017-01 2018-12     pull + aggregate those months, push raw/agg to R2 (no publish)
  python run.py refresh                      weekly: re-pull trailing 35 days, re-aggregate touched months,
                                             fetch all agg months, build, check, publish
  python run.py local                        build + check from whatever is in work/ (no network, no R2)
Add --no-r2 to any mode to skip R2 (local testing).
"""
import datetime as dt
import sys

import aggregate
import build
import check
import config as C
import extra
import pull


def months_between(a, b):
    y, m = a
    while (y, m) <= b:
        yield f'{y:04d}-{m:02d}'
        y, m = (y + 1, 1) if m == 12 else (y, m + 1)


def main():
    argv = [a for a in sys.argv[1:] if not a.startswith('--')]
    use_r2 = '--no-r2' not in sys.argv
    mode = argv[0] if argv else 'refresh'
    s3 = None
    if use_r2:
        import r2
        s3 = r2.client()
        r2.preflight(s3)

    if mode == 'backfill':
        a = tuple(map(int, argv[1].split('-'))); b = tuple(map(int, argv[2].split('-')))
        ms = list(months_between(a, b))
        for ym in ms:
            d0 = dt.date.fromisoformat(ym + '-01')
            d1 = (d0.replace(day=28) + dt.timedelta(days=4)).replace(day=1) - dt.timedelta(days=1)
            d1 = min(d1, dt.date.today())
            pull.pull_range(d0, d1)
            aggregate.aggregate_month(ym)
            if s3:                                 # upload each month as it finishes: a late failure keeps earlier months
                r2.up_dir_months(s3, C.RAW, 'raw/', [ym])
                r2.up_dir_months(s3, C.AGG, 'agg/', [ym])
        return

    if mode == 'refresh':
        today = dt.date.today()
        d0 = today - dt.timedelta(days=C.REFRESH_DAYS)
        if s3:
            r2.down_agg(s3)                        # all history intermediates (small)
        ms = sorted({(d0 + dt.timedelta(days=i)).strftime('%Y-%m') for i in range((today - d0).days + 1)})
        if s3:
            r2.down_raw(s3, ms)                    # whole months, then re-pull the trailing window on top
        m0 = d0.replace(day=1)
        if m0 < d0:                                # any day of that first month still missing anywhere: pull it (not forced)
            pull.pull_range(m0, d0 - dt.timedelta(days=1), force=False)
        pull.pull_range(d0, today, force=True)
        for ym in ms:
            aggregate.aggregate_month(ym)
        if s3:
            r2.up_dir_months(s3, C.RAW, 'raw/', ms)
            r2.up_dir_months(s3, C.AGG, 'agg/', ms)
        try:                                       # WMATA export is unofficial: a failure keeps the last good months
            mm = extra.refresh_metro()
            if s3:
                r2.up_dir_months(s3, C.AGG, 'agg/', mm)
        except Exception as e:  # noqa: BLE001
            print('WARNING metro pull failed, keeping stored months:', e, flush=True)

    man = build.build()
    check.check(man)                               # raises -> nothing published, last good data stays live
    if s3:
        r2.publish(s3)
    # full history (2014-06-23 on) for the test site, same intermediates, its own manifest
    full = C.OUT + '-full'
    man = build.build(C.FULL_FIRST_DAY, full)
    check.check(man, out_dir=full)
    if s3:
        r2.publish(s3, full, 'manifest-test.json')


if __name__ == '__main__':
    main()

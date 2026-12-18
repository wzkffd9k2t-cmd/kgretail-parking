"""Orchestrator.

  python run.py backfill 2017-01 2018-12     pull + aggregate those months, push raw/agg to R2 (no publish)
  python run.py refresh                      weekly: re-pull trailing 35 days, re-aggregate touched months,
                                             fetch all agg months, sensors, build, check, publish live and test
  python run.py reagg 2023-12 2026-12        from stored raw days: repaired app rows (agg/*_adj) for the months inside the
                                             repair window, zone-hour paid time for the rest. Pushes to R2, no publish
  python run.py sensors                      pull the county sensor files, aggregate to blocks, push agg/sensor to R2
  python run.py testbuild                    build, check and publish the TEST site data only (manifest-test.json)
  python run.py repair 2023-12 2026-12       reagg + sensors + testbuild in one run. The live site is not touched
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
import sensors


def months_between(a, b):
    y, m = a
    while (y, m) <= b:
        yield f'{y:04d}-{m:02d}'
        y, m = (y + 1, 1) if m == 12 else (y, m + 1)


def reagg(s3, ms):
    """Repaired app rows for months in the repair window; zone-hour paid time for the other months since sensors began."""
    win = [m for m in ms if C.ADJ_FIRST_MONTH <= m <= C.ADJ_LAST_MONTH]
    other = [m for m in ms if m >= C.SENSOR_FIRST_MONTH and m not in win]
    if s3:                                         # a repaired month is estimated with the months on either side of it
        import r2
        r2.down_raw(s3, sorted(set(win + other + [aggregate.month_shift(m, k) for m in win for k in (-1, 1)])))
    for m in win:
        aggregate.adjust_only(m)
    for m in other:
        aggregate.zone_only(m)
    if s3:
        r2.up_dir_months(s3, C.AGG, 'agg/', win + other)


def do_sensors(s3):
    if s3:
        import r2
        r2.down_agg(s3)                            # needs agg/zonehour
    sensors.pull()
    ms = sensors.aggregate()
    if s3 and ms:
        r2.up_dir_months(s3, C.AGG, 'agg/', ms)


def test_build(s3):
    """Full history (2014-06-23 on) for the test site, same intermediates, its own manifest."""
    full = C.OUT + '-full'
    man = build.build(C.FULL_FIRST_DAY, full, adjusted=C.ADJUST_TEST, sensors=C.SENSORS_TEST)
    check.check(man, out_dir=full)
    if s3:
        import r2
        r2.publish(s3, full, 'manifest-test.json')


def main():
    argv = [a for a in sys.argv[1:] if not a.startswith('--')]
    use_r2 = '--no-r2' not in sys.argv
    mode = argv[0] if argv else 'refresh'
    s3 = None
    if use_r2:
        import r2
        s3 = r2.client()
        r2.preflight(s3)
    span = lambda: list(months_between(tuple(map(int, argv[1].split('-'))), tuple(map(int, argv[2].split('-')))))

    if mode == 'backfill':
        ms = span()
        for ym in ms:
            d0 = dt.date.fromisoformat(ym + '-01')
            d1 = (d0.replace(day=28) + dt.timedelta(days=4)).replace(day=1) - dt.timedelta(days=1)
            d1 = min(d1, dt.date.today())
            pull.pull_range(d0, d1)
            aggregate.aggregate_month(ym)
            if s3:                                 # upload each month as it finishes: a late failure keeps earlier months
                r2.up_dir_months(s3, C.RAW, 'raw/', [ym])
                r2.up_dir_months(s3, C.AGG, 'agg/', [ym])
        reagg(s3, [m for m in ms if C.ADJ_FIRST_MONTH <= m <= C.ADJ_LAST_MONTH])   # re-pulled months get their repair redone
        return

    if mode in ('reagg', 'repair'):
        reagg(s3, span())
        if mode == 'reagg':
            return
    if mode in ('sensors', 'repair'):
        do_sensors(s3)
        if mode == 'sensors':
            return
    if mode in ('testbuild', 'repair'):
        if s3:
            r2.down_agg(s3)
        test_build(s3)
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
        try:                                       # county sensor files: a failure keeps the stored sensor months
            sensors.pull()
            sm = sensors.aggregate()
            if s3 and sm:
                r2.up_dir_months(s3, C.AGG, 'agg/', sm)
        except Exception as e:  # noqa: BLE001
            print('WARNING sensor pull failed, keeping stored months:', e, flush=True)

    man = build.build(adjusted=C.ADJUST_LIVE, sensors=C.SENSORS_LIVE)
    check.check(man)                               # raises -> nothing published, last good data stays live
    if s3:
        r2.publish(s3)
    test_build(s3)


if __name__ == '__main__':
    main()

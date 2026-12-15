"""Shared settings for the RB Corridor parking pipeline.

Source: Arlington County DataHub v2, ParkingMeter/ParkingTransactions (OData).
Verified Dec 10 2026: records start 2014-06-23, ~45.0M rows total, $top caps at 20,000 rows per call,
$apply (server-side groupby) is NOT supported, $count ignores $filter. So every pull is a time slice.
"""
import datetime as dt
import os
from zoneinfo import ZoneInfo

API = 'https://datahub-v2.arlingtonva.us/api/ParkingMeter/ParkingTransactions'
PAGE = 20000                       # server cap per call; a full slice is split in half and re-pulled
FIELDS = [
    'transactionSourceCode', 'meterId', 'zoneNbr', 'startDtm', 'endDtm', 'transactionAmt',
    'paymentTypeName', 'transactionStatusCode', 'blockNbr', 'sourceStreetDisplayName', 'sideDirectionName',
    'latitudeCrd', 'longitudeCrd', 'timeRestrictionDsc', 'maxHoursCnt', 'meterTypeDsc',
    'dollarPerHourRate', 'activeStatusInd', 'zoneSpaceCnt', 'metroAreaName',
]
TZ = ZoneInfo('America/New_York')

FIRST_DAY = dt.date(2017, 1, 1)    # live app history starts here (serve/manifest.json)
FULL_FIRST_DAY = dt.date(2014, 6, 23)   # first record in the feed; test app reads serve/manifest-test.json built from here
REFRESH_DAYS = 35                  # incremental run re-pulls this many trailing days (late rows, feed backfills)

# RB Corridor = these metroAreaName values (exact strings in the feed). Everything else is still kept (county-wide).
RB_AREAS = ['Rosslyn', 'Courthouse', 'Clarendon', 'Virginia Square', 'Ballston']

# Day-quality thresholds (same 40% rule the current 13-week Arlington map uses)
GAP_RATIO = 0.40                   # ParkMobile rows < 40% of its same-weekday median while other sources look normal -> feed_gap
OTHER_OK_RATIO = 0.60
LOW_RATIO = 0.40                   # total rows < 40% of same-weekday median -> low (holiday, storm, COVID shutdown)
MEDIAN_WEEKS = 4                   # median of same weekday, +/- 4 weeks around the day

# Analysis eras: an analytical convention for presets, not a claim about enforcement dates
ERAS = [('pre_covid', dt.date(2014, 1, 1), dt.date(2020, 2, 29)),
        ('covid', dt.date(2020, 3, 1), dt.date(2021, 12, 31)),
        ('post', dt.date(2022, 1, 1), dt.date(2099, 12, 31))]

MAX_SESSION_MIN = 720              # occupancy minutes per session are capped at 12h (bad end times)

HERE = os.path.dirname(os.path.abspath(__file__))
WORK = os.environ.get('PARKING_WORK', os.path.join(HERE, 'work'))
RAW = os.path.join(WORK, 'raw')          # raw/YYYY-MM/YYYY-MM-DD.parquet  (immutable copy of the API rows)
AGG = os.path.join(WORK, 'agg')          # agg/{hourly,daycounts,blockstats}/YYYY-MM.parquet
OUT = os.path.join(WORK, 'out')          # files served to the browser (uploaded to R2 serve/)
REGISTRY = os.path.join(HERE, 'blocks_registry.csv')   # block_key -> block_id, append-only, committed to git

# R2 (S3 API). Set as GitHub Actions secrets.
R2_ACCOUNT = os.environ.get('R2_ACCOUNT_ID', '')
R2_KEY = os.environ.get('R2_ACCESS_KEY_ID', '')
R2_SECRET = os.environ.get('R2_SECRET_ACCESS_KEY', '')
R2_BUCKET = os.environ.get('R2_BUCKET', 'kgretail-parking')

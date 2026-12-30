# Pipeline (see the repo README for deploy)

Python + DuckDB ETL for kgretail.com/arlington-parking. Setup, deploy and local testing are in the repo root README.md.

## Files

| Path | What |
|---|---|
| `pipelines/parking/config.py` | API, fields, thresholds, RB area list, paths, R2 env vars |
| `pipelines/parking/pull.py` | one local day per call set, DST-correct, split at the 20,000-row cap, de-duplicated, written to `work/raw/YYYY-MM/YYYY-MM-DD.parquet` |
| `pipelines/parking/aggregate.py` | per month: `agg/hourly`, `agg/daycounts`, `agg/blockstats`; assigns permanent block IDs |
| `pipelines/parking/blocks_registry.csv` | created on first run, append-only, committed by the workflows. Never edit IDs by hand |
| `pipelines/parking/appfix.py` | repaired app (ParkMobile) rows for Jan 2024 to Jan 2026: `agg/hourly_adj`, `agg/daycounts_adj`, `agg/adjstats`; zone-hour paid time `agg/zonehour` |
| `pipelines/parking/sensors.py` | county sensor history -> `agg/sensor` (block and hour: space-minutes covered, occupied, paid) |
| `pipelines/parking/build.py` | day quality flags, hourly monthly files, cube, block_month, blocks, rate history, manifest |
| `pipelines/parking/check.py` | publish guard: freshness, reconciliation (hourly sessions = raw rows), cube = clean-day hourly, feed-break test |
| `pipelines/parking/r2.py` | R2 S3-API sync: `down-agg`, `up-agg`, `up-raw`, `publish` (data first, manifest last, prune stale) |
| `pipelines/parking/run.py` | `backfill FROM TO`, `refresh`, `reagg FROM TO`, `sensors`, `testbuild`, `repair FROM TO`, `local`; `--no-r2` for offline |
| `.github/workflows/parking-backfill.yml` | manual: mode `backfill`, `reagg`, `sensors`, `testbuild` or `repair` |
| `.github/workflows/parking-refresh.yml` | weekly, Tuesdays |


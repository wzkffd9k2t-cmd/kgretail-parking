# kgretail-parking: RB Corridor Parking Explorer

Public app at **kgretail.com/arlington-parking/**. Its own Worker (`kgretail-parking`) on the route `kgretail.com/arlington-parking*`.
A Worker route takes precedence over a Custom Domain on the same hostname, so the `kgretail-landing` Worker that serves
kgretail.com is not changed. Data lives in R2 bucket `kgretail-parking` (prefix `serve/`) and is served by this Worker at
`/arlington-parking/data/*`, same origin, so no CORS policy is needed.

The site was at kgretail.com/rb-parking/ until Dec 30 2026. Old links redirect; the test site is still at /rb-parking/test/.

## Layout

| Path | What |
|---|---|
| `wrangler.jsonc` | Worker name, route, static assets, R2 binding |
| `src/worker.js` | routes `/arlington-parking/data/*` to R2, everything else under `/arlington-parking/` to static assets |
| `src/parking_data.js` | HEAD + HTTP Range GET from R2 (DuckDB-Wasm reads Parquet with range requests) |
| `public/arlington-parking/` | the app: index.html + app.js (MapLibre 4.7.1, DuckDB-Wasm 1.32.0 from jsdelivr, uPlot) |
| `pipelines/parking/` | Python + DuckDB ETL: pull, aggregate, build, check, publish to R2 |
| `.github/workflows/parking-backfill.yml` | manual history load, one span of months per run |
| `.github/workflows/parking-refresh.yml` | weekly (Tuesdays): re-pull 35 days, rebuild, check, publish |

Data updates never redeploy the Worker: the app reads `manifest.json` on load and every data file has a content-hashed name.

## One-time setup

1. Enable R2: dash.cloudflare.com > R2 Object Storage > enable.
2. Bucket: `npx wrangler r2 bucket create kgretail-parking`
3. R2 > Manage API tokens > Create token: Object Read & Write, this bucket only. Keep Access Key ID, Secret, account ID.
4. New GitHub repo (e.g. `wzkffd9k2t-cmd/kgretail-parking`) with these files. Settings > Secrets and variables > Actions:
   `R2_ACCOUNT_ID`, `R2_ACCESS_KEY_ID`, `R2_SECRET_ACCESS_KEY`.
5. Actions > Parking backfill: run 2017-01..2017-12, then each year through the current month (they queue one after another).
6. Actions > Parking refresh > Run workflow (builds + publishes).
7. Deploy the Worker, either way:
   - `npm install && npx wrangler deploy` from a clone (same as the landing page), or
   - Workers & Pages > Create > Import a repository > this repo (deploys on every push).
8. Open kgretail.com/arlington-parking/.

## Local test

```
cd pipelines/parking && pip install -r requirements.txt
python pull.py 2026-08-17 2026-12-06 && python pull.py 2025-08-18 2025-12-07
python aggregate.py && MAX_LAG_DAYS=30 python run.py local --no-r2
# load work/out into a local R2 and run the Worker:
cd ../.. && npm install
cd pipelines/parking/work/out && for f in $(find . -type f | sed 's|^\./||'); do (cd ../../../.. && npx wrangler r2 object put "kgretail-parking/serve/$f" --file "pipelines/parking/work/out/$f" --local); done
cd ../../../.. && npx wrangler dev     # open http://localhost:8787/arlington-parking/
```

## Data repairs and sensors (test site first)

The test site (`/rb-parking/test/`, `serve/manifest-test.json`) is built with two things the live site does not have yet:

- **App end times, 2024 to January 2026.** The county feed wrote the end of a ParkMobile session as start + amount /
  the feed's base rate for the zone, so paid time is wrong wherever the app charged a different price. `appfix.py`
  estimates the app's price from the app's own amounts and re-times those rows; it also removes the transaction fee and
  the fee-only sessions the feed carried from Dec 10 2025 to Jan 21 2026. The as-recorded intermediates are kept; the
  repaired ones sit beside them in `agg/*_adj`. Method, tests and limits are in the docstring of `appfix.py`.
- **County parking sensors.** `sensors.py` reads Arlington's Performance Parking History (hourly occupancy by curb
  zone, from Dec 31 2023) and puts occupied time next to paid time for the same zones and hours.
  **Known gap:** the county's public file stops at July 11 2026 (checked Dec 30 2026). The county says the sensors
  still work, the publishing step broke, and it expects to backfill. Treat later dates as missing, not as zero. The
  test site shows the gap note until the file catches up to within three weeks of the parking data.

`ADJUST_LIVE` and `SENSORS_LIVE` in `config.py` are off. Turn them on only when the test site has been approved.

## License

Code: MIT, see `LICENSE`. The data is Arlington County's open data (and WMATA's and VDOT's for the context layers);
this license covers the code only. Third-party libraries keep their own licenses.

## Notes

- Public: the Worker answers only paths under `/arlington-parking` and `/rb-parking`. Every page view and data range request counts against the
  Workers Free daily request limit (100,000/day); a cold visit is a few dozen requests.
- `blocks_registry.csv` is created by the first backfill and committed by the workflows. Never renumber it.

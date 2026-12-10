# kgretail-parking: RB Corridor Parking Explorer

Public app at **kgretail.com/rb-parking/**. Its own Worker (`kgretail-parking`) on the route `kgretail.com/rb-parking*`.
A Worker route takes precedence over a Custom Domain on the same hostname, so the `kgretail-landing` Worker that serves
kgretail.com is not changed. Data lives in R2 bucket `kgretail-parking` (prefix `serve/`) and is served by this Worker at
`/rb-parking/data/*`, same origin, so no CORS policy is needed.

## Layout

| Path | What |
|---|---|
| `wrangler.jsonc` | Worker name, route, static assets, R2 binding |
| `src/worker.js` | routes `/rb-parking/data/*` to R2, everything else under `/rb-parking/` to static assets |
| `src/parking_data.js` | HEAD + HTTP Range GET from R2 (DuckDB-Wasm reads Parquet with range requests) |
| `public/rb-parking/` | the app: index.html + app.js (MapLibre 4.7.1, DuckDB-Wasm 1.32.0 from jsdelivr, uPlot) |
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
8. Open kgretail.com/rb-parking/.

## Local test

```
cd pipelines/parking && pip install -r requirements.txt
python pull.py 2026-08-17 2026-12-06 && python pull.py 2025-08-18 2025-12-07
python aggregate.py && MAX_LAG_DAYS=30 python run.py local --no-r2
# load work/out into a local R2 and run the Worker:
cd ../.. && npm install
cd pipelines/parking/work/out && for f in $(find . -type f | sed 's|^\./||'); do (cd ../../../.. && npx wrangler r2 object put "kgretail-parking/serve/$f" --file "pipelines/parking/work/out/$f" --local); done
cd ../../../.. && npx wrangler dev     # open http://localhost:8787/rb-parking/
```

## Notes

- Public: the Worker answers only paths under `/rb-parking`. Every page view and data range request counts against the
  Workers Free daily request limit (100,000/day); a cold visit is a few dozen requests.
- `blocks_registry.csv` is created by the first backfill and committed by the workflows. Never renumber it.

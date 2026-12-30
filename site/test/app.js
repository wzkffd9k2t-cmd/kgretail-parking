/* RB Corridor Parking Explorer, Phase 1.
 * Data: /rb-parking/data/manifest.json + hashed Parquet files (R2 via the kgretail-parking Worker, same origin, public).
 * Engine: DuckDB-Wasm in a Web Worker. Small tables load at startup; hourly year files and the monthly cube load on
 * first use into in-memory tables, so every later filter change is a local query.
 *
 * Normalization: every number is PER CLEAN DAY. A clean day is one the pipeline did not flag (ParkMobile feed gap,
 * holiday or other isolated dip). Windows of different length or with dropped days compare fairly.
 */
const DUCK_VER = '1.32.0';
const LOCAL = new URLSearchParams(location.search).has('local');   // test harness: libraries served from /vendor/
const DATA = location.origin + '/rb-parking/data/';            // live and test pages share one data folder
const $ = s => document.querySelector(s);
const $$ = s => [...document.querySelectorAll(s)];
// one build serves both pages: the TEST tag and title suffix show only under /rb-parking/test/
if (location.pathname.includes('/rb-parking/test')) document.title += ' (test)'; else document.querySelector('.testtag')?.remove();
const METRIC_NAME = { s: 'sessions per clean day', o: 'paid occupancy', r: 'revenue per clean day', p: 'effective price paid ($/hr)',
  t: 'turnover: paid parkers per space per day', d: 'average paid stay (minutes)',
  n: 'sensor occupancy (county in-ground sensors)', c: 'paid share of occupied time (paid minutes / sensor-occupied minutes)' };
const DOWN = ['', 'Mon', 'Tue', 'Wed', 'Thu', 'Fri', 'Sat', 'Sun'];
const HOURLY_MAX_DAYS = 400;            // longer windows use the monthly cube (ranges snap to whole months)
const MIN_SESS = 20;
const MIN_BASE = 10;                    // ... and >= 10 sessions in the comparison window itself                    // a block needs >= 20 sessions across A+B before it gets a % change

let db, conn, M, BLOCKS = {}, GEO, map, popup;
let AREAS = null, COUNTY = null, LINES = new Map();
let METRO_PTS = null, TRAFFIC = null, MET = null;     // WMATA stations + daily entries/exits; VDOT counts on metered streets
const STATION_OF = { Rosslyn: 'Rosslyn', Courthouse: 'Court House', Clarendon: 'Clarendon', 'Virginia Square': 'Virginia Sq-GMU', Ballston: 'Ballston-MU' };   // map geometry from Arlington GIS (station areas, county, block segments)
const AREA_COLORS = { Rosslyn: '#7CB7FF', Courthouse: '#B58CFF', Clarendon: '#F7931A', 'Virginia Square': '#3DDC97', Ballston: '#F0616D' };
const loaded = new Set();
const S = {
  a: null, b: null, cmp: 'ly', dows: new Set([1, 2, 3, 4, 5, 6]), h: [0, 24], metric: 's', mode: 'net', scope: 'rb',
  inc: false, sel: null, view: 'blocks', area: null, rank: 't', metro: true, traffic: false
};
let LAST = null;                         // last query result for the map + panels

// ---------------------------------------------------------------- utils
const fmt = (v, d = 0) => v == null || !isFinite(v) ? '-' : v.toLocaleString('en-US', { minimumFractionDigits: d, maximumFractionDigits: d });
const pct = v => v == null || !isFinite(v) ? '-' : (v > 0 ? '+' : '') + (v * 100).toFixed(1) + '%';
const cls = v => v == null || !isFinite(v) ? '' : v > 0.005 ? 'up' : v < -0.005 ? 'down' : '';
const iso = d => d.toISOString().slice(0, 10);
const D = s => new Date(s + 'T00:00:00Z');
const addDays = (s, n) => iso(new Date(D(s).getTime() + n * 864e5));
const days = (a, b) => Math.round((D(b) - D(a)) / 864e5) + 1;
const monthStart = s => s.slice(0, 8) + '01';
const esc = s => String(s ?? '').replace(/[&<>"']/g, c => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]));
function busy(t) { for (const id of ['#busy', '#fbusy', '#hbusy']) $(id).textContent = t; }
// phones (portrait <= 768px, or a landscape phone): filters in a sheet, time sliders + legend below the map
const PHONE = matchMedia('(max-width:768px), (max-height:500px) and (max-width:1000px)');

async function q(sql) {
  const r = await conn.query(sql);
  return r.toArray().map(x => x.toJSON());
}

// ---------------------------------------------------------------- DuckDB
async function initDuck() {
  let duckdb, bundle;
  if (LOCAL) {
    duckdb = await import('/vendor/duckdb.mjs');
    bundle = await duckdb.selectBundle({
      mvp: { mainModule: '/vendor/duckdb-mvp.wasm', mainWorker: '/vendor/duckdb-browser-mvp.worker.js' },
      eh: { mainModule: '/vendor/duckdb-eh.wasm', mainWorker: '/vendor/duckdb-browser-eh.worker.js' }
    });
  } else {
    duckdb = await import(`https://cdn.jsdelivr.net/npm/@duckdb/duckdb-wasm@${DUCK_VER}/+esm`);
    bundle = await duckdb.selectBundle(duckdb.getJsDelivrBundles());
  }
  // cross-origin worker scripts cannot be started directly: wrap in a same-origin blob
  const wurl = URL.createObjectURL(new Blob([`importScripts("${new URL(bundle.mainWorker, location.href).href}");`], { type: 'text/javascript' }));
  db = new duckdb.AsyncDuckDB(new duckdb.ConsoleLogger(duckdb.LogLevel.WARNING), new Worker(wurl));
  await db.instantiate(new URL(bundle.mainModule, location.href).href, bundle.pthreadWorker);
  URL.revokeObjectURL(wurl);
  conn = await db.connect();
  db._kgProto = duckdb.DuckDBDataProtocol.HTTP;
}

async function reg(name) {                      // register one manifest file under its logical name
  if (loaded.has('f:' + name)) return;
  await db.registerFileURL(name, DATA + M.files[name], db._kgProto, false);
  loaded.add('f:' + name);
}
async function table(tbl, name) {               // materialize a Parquet file into an in-memory table once
  if (loaded.has('t:' + tbl)) return;
  await reg(name);
  await conn.query(`create table ${tbl} as select * from read_parquet('${name}')`);
  loaded.add('t:' + tbl);
}

// ---------------------------------------------------------------- query
function engineFor(...rs) {
  return rs.filter(Boolean).some(r => days(r[0], r[1]) > HOURLY_MAX_DAYS) ? 'monthly' : 'hourly';
}
// A query never reads the live filter state mid-flight: every run takes a snapshot (F) and every result is
// tagged with a version; a newer run makes older results stale and they are thrown away (no mixed-filter comparisons).
const snap = () => ({ dows: new Set(S.dows), h: [...S.h], inc: S.inc, a: S.a && [...S.a], b: S.b && [...S.b] });
let RUNV = 0, DRAWV = 0;
function hourCond(col, h = S.h) {
  const [h0, h1] = h;
  if (h0 === 0 && h1 === 24) return 'true';
  return h0 < h1 ? `${col} >= ${h0} and ${col} < ${h1}` : `(${col} >= ${h0} or ${col} < ${h1})`;
}
const hoursIn = (h = S.h) => h[0] < h[1] ? h[1] - h[0] : 24 - h[0] + h[1];
const dowList = (d = S.dows) => [...d].join(',') || '0';

async function ensureHourly(r) {                    // load the monthly hourly files a window touches
  const ms = []; let y = +r[0].slice(0, 4), m = +r[0].slice(5, 7);
  const y1 = +r[1].slice(0, 4), m1 = +r[1].slice(5, 7);
  while (y < y1 || (y === y1 && m <= m1)) {
    const k = `${y}-${String(m).padStart(2, '0')}`;
    if (M.hourly_months.includes(k)) { await table('h' + k.replace('-', '_'), `hourly/${k}.parquet`); ms.push(k); }
    m++; if (m > 12) { m = 1; y++; }
  }
  return ms.length ? '(' + ms.map(k => `select * from h${k.replace('-', '_')}`).join(' union all ') + ')' : null;
}

// One window -> per-block sums and the number of clean days in it
async function windowAgg(r, eng, extraGroup = '', F = snap()) {
  const dl = dowList(F.dows), g = extraGroup ? `, ${extraGroup}` : '';
  if (eng === 'hourly') {
    const src = await ensureHourly(r);
    const dayCond = `q.d between date '${r[0]}' and date '${r[1]}' and q.dow in (${dl})` + (F.inc ? '' : ' and q.ok');
    const nd = (await q(`select count(*)::int n from dq q where ${dayCond}`))[0].n;
    if (!src) return { rows: [], nd, nByDow: {} };
    const rows = await q(`select h.block_id${g}, sum(h.sessions)::double s, sum(h.occ_min)::double o, sum(h.rev_c)::double r
      from ${src} h join dq q on q.d = h.d where ${dayCond} and ${hourCond('h.hr', F.h)} group by all`);
    const nByDow = Object.fromEntries((await q(`select q.dow, count(*)::int n from dq q where ${dayCond} group by 1`)).map(x => [x.dow, x.n]));
    if (!extraGroup) await addSensors(rows, r, eng, F);
    return { rows, nd, nByDow };
  }
  await table('cube', 'cube.parquet');
  const m0 = monthStart(r[0]), m1 = monthStart(r[1]);
  const nd = (await q(`select coalesce(sum(ok_days),0)::int n from md where ym between date '${m0}' and date '${m1}' and dow in (${dl})`))[0].n;
  const rows = await q(`select block_id${g.replace('h.', '')}, sum(sessions)::double s, sum(occ_min)::double o, sum(rev_c)::double r
    from cube where ym between date '${m0}' and date '${m1}' and dow in (${dl}) and ${hourCond('hr', F.h)} group by all`);
  const nByDow = Object.fromEntries((await q(`select dow, sum(ok_days)::int n from md where ym between date '${m0}' and date '${m1}' and dow in (${dl}) group by 1`)).map(x => [x.dow, x.n]));
  if (!extraGroup) await addSensors(rows, r, eng, F);
  return { rows, nd, nByDow };
}

// County sensor sums for the same window, only when a sensor metric is selected (test data carries them from Dec 31 2023):
// sc = space-minutes the sensors covered, sm = space-minutes occupied, sp = paid minutes in the same zones and hours.
const sensorMetric = () => (S.metric === 'n' || S.metric === 'c') && !!M.sensor;
// Gap note while the county's public sensor file trails the parking data by more than 3 weeks. Clears itself once the county backfills.
const sensorGap = () => M.sensor && addDays(M.sensor.through, 21) < M.data_through
  ? `The county's public sensor file stops at ${M.sensor.through}. The county says the sensors still work and it is fixing the feed. Missing days are missing data, not empty spaces.` : '';
async function addSensors(rows, r, eng, F) {
  if (!sensorMetric()) return;
  const dl = dowList(F.dows); let sql;
  if (eng === 'hourly') {
    const ms = []; let y = +r[0].slice(0, 4), m = +r[0].slice(5, 7);
    const y1 = +r[1].slice(0, 4), m1 = +r[1].slice(5, 7);
    while (y < y1 || (y === y1 && m <= m1)) {
      const k = `${y}-${String(m).padStart(2, '0')}`;
      if (M.sensor.months.includes(k)) { await table('n' + k.replace('-', '_'), `sensor/${k}.parquet`); ms.push(k); }
      m++; if (m > 12) { m = 1; y++; }
    }
    if (!ms.length) return;
    sql = `select h.block_id, sum(h.sen_cap)::double sc, sum(h.sen_min)::double sm, sum(h.paid_min)::double sp
      from (${ms.map(k => `select * from n${k.replace('-', '_')}`).join(' union all ')}) h join dq q on q.d = h.d
      where q.d between date '${r[0]}' and date '${r[1]}' and q.dow in (${dl})${F.inc ? '' : ' and q.ok'} and ${hourCond('h.hr', F.h)} group by all`;
  } else {
    await table('scube', 'sensor_cube.parquet');
    sql = `select block_id, sum(sen_cap)::double sc, sum(sen_min)::double sm, sum(paid_min)::double sp from scube
      where ym between date '${monthStart(r[0])}' and date '${monthStart(r[1])}' and dow in (${dl}) and ${hourCond('hr', F.h)} group by all`;
  }
  const by = new Map(rows.map(x => [x.block_id, x]));
  for (const x of await q(sql)) { const o = by.get(x.block_id); if (o) Object.assign(o, x); else rows.push({ s: 0, o: 0, r: 0, ...x }); }
}

function metricVal(sum, nd, blk) {
  if (!nd) return null;
  if (S.metric === 's') return sum.s / nd;
  if (S.metric === 'r') return sum.r / 100 / nd;
  if (S.metric === 'p') return sum.o >= 600 ? (sum.r / 100) / (sum.o / 60) : null;   // effective $/hr paid (needs 10+ paid hours)
  if (S.metric === 'd') return sum.s >= 20 ? sum.o / sum.s : null;                      // average paid stay, minutes
  if (S.metric === 't') return blk?.spaces ? sum.s / (blk.spaces * nd) : null;          // turnover: paid sessions per space per day
  if (S.metric === 'n') return sum.sc >= 3600 ? sum.sm / sum.sc : null;                 // sensor occupancy (needs 60+ sensor space-hours)
  if (S.metric === 'c') return sum.sm >= 3600 ? sum.sp / sum.sm : null;                 // paid minutes / occupied minutes, same zones and hours
  const sp = blk?.spaces;                                  // paid occupancy: paid minutes / (spaces x minutes in window)
  return sp ? sum.o / (sp * 60 * hoursIn() * nd) : null;
}

async function run() {
  if (!S.a) return;
  const ver = ++RUNV, F = snap(), t0 = performance.now();
  busy('updating'); document.body.classList.add('pending');
  const eng = engineFor(F.a, F.b);
  const A = await windowAgg(F.a, eng, '', F); if (ver !== RUNV) return;
  const B = F.b ? await windowAgg(F.b, eng, '', F) : null; if (ver !== RUNV) return;
  const res = new Map();
  for (const x of A.rows) res.set(x.block_id, { a: x, b: null });
  if (B) for (const x of B.rows) { const o = res.get(x.block_id) || { a: null, b: null }; o.b = x; res.set(x.block_id, o); }
  const zero = { s: 0, o: 0, r: 0 };
  const out = [];
  for (const [id, o] of res) {
    const blk = BLOCKS[id]; if (!blk || blk.lat == null) continue;
    if (S.scope === 'rb' && !blk.rb) continue;
    const va = metricVal(o.a || zero, A.nd, blk), vb = B ? metricVal(o.b || zero, B.nd, blk) : null;
    // % change only on a defensible base: 20+ sessions across both windows AND 10+ in the comparison window.
    // A block with almost nothing before is "new activity", not +115,000%.
    const sa = o.a || zero, sb = o.b || zero;
    const st = !B ? null : sa.s + sb.s < MIN_SESS ? 'low' : sb.s < MIN_BASE ? 'new' : 'ok';
    const chg = st === 'ok' && vb > 0 ? va / vb - 1 : null;
    out.push({ id, blk, va, vb, chg, st, sa, sb });
  }
  const met = await metroWin(F); if (ver !== RUNV) return;
  MET = met;
  LAST = { eng, A, B, out, F, ms: performance.now() - t0 };
  paintMap(); paintSummary(); paintNotes(); paintCoverage(F);
  if (S.sel != null) openDrawer(S.sel, false);
  document.body.classList.remove('pending');
  busy(''); $('#hbusy').title = `${eng === 'hourly' ? 'exact days' : 'monthly cube'} · ${Math.round(LAST.ms)} ms`;
  writeHash();
}

// ---------------------------------------------------------------- map
const RAMP = ['#303E66', '#48597C', '#69738A', '#908A87', '#BD9F6B', '#E9B64F', '#FFE78B'];   // same 7 classes as the hex grid
function rampColor(t) { const i = Math.min(RAMP.length - 1, Math.max(0, Math.floor(t * RAMP.length))); return RAMP[i]; }
function divColor(c) {
  if (c == null) return '#555a63';
  const t = Math.max(-1, Math.min(1, c / 0.25));
  if (t >= 0) return t > 0.6 ? '#3DDC97' : t > 0.25 ? '#2aa876' : '#2d6b55';
  return t < -0.6 ? '#F0616D' : t < -0.25 ? '#b8495a' : '#7a3a45';
}

function initMap() {
  map = new maplibregl.Map({
    container: 'map', attributionControl: { compact: true }, maxZoom: 19,
    style: {
      version: 8,
      glyphs: 'https://tiles.openfreemap.org/fonts/{fontstack}/{range}.pbf',
      sources: { ofm: { type: 'vector', url: 'https://tiles.openfreemap.org/planet' } },
      layers: [
        { id: 'bg', type: 'background', paint: { 'background-color': '#0E0F11' } },
        { id: 'roads', type: 'line', source: 'ofm', 'source-layer': 'transportation',
          filter: ['match', ['get', 'class'], ['motorway', 'trunk', 'primary', 'secondary', 'tertiary', 'minor', 'service'], true, false],
          paint: { 'line-color': ['match', ['get', 'class'], ['motorway', 'trunk', 'primary'], '#3a3e46', '#26292f'],
                   'line-width': ['interpolate', ['linear'], ['zoom'], 12, 0.6, 16, ['match', ['get', 'class'], ['motorway', 'trunk', 'primary', 'secondary'], 6, 3]] } }
      ]
    },
    center: [-77.09, 38.889], zoom: 14
  });
  map.addControl(new maplibregl.NavigationControl({ showCompass: false }), 'top-right');
  new ResizeObserver(() => map.resize()).observe($('#map'));
  if (LOCAL || new URLSearchParams(location.search).has('debug')) window.__map = map;   // test harness only
  placeOverlays(); PHONE.addEventListener('change', placeOverlays);
  map.on('error', e => { if (!/openfreemap/.test(e?.error?.message || '')) console.warn(e?.error || e); });
  return new Promise(res => map.on('load', () => {
    const empty = { type: 'FeatureCollection', features: [] };
    map.addSource('county', { type: 'geojson', data: COUNTY || empty });
    map.addSource('areas', { type: 'geojson', data: AREAS || empty });
    map.addSource('blines', { type: 'geojson', data: empty });
    map.addLayer({ id: 'area-fill', type: 'fill', source: 'areas', paint: { 'fill-color': '#F7931A', 'fill-opacity': 0 } });
    map.addLayer({ id: 'area-line', type: 'line', source: 'areas',
      paint: { 'line-color': '#8B8F97', 'line-width': 1.2, 'line-dasharray': [3, 2], 'line-opacity': 0.8 } });
    map.addLayer({ id: 'area-hi', type: 'line', source: 'areas', filter: ['==', ['get', 'name'], ''],
      paint: { 'line-color': '#F7931A', 'line-width': 2.5 } });
    map.addLayer({ id: 'county-line', type: 'line', source: 'county',
      paint: { 'line-color': '#F7931A', 'line-width': ['interpolate', ['linear'], ['zoom'], 10, 1.5, 15, 3], 'line-opacity': 0.75 } });
    map.addLayer({ id: 'area-label', type: 'symbol', source: 'areas', minzoom: 12.5,
      layout: { 'text-field': ['upcase', ['get', 'name']], 'text-font': ['Noto Sans Regular'], 'text-size': 11, 'text-letter-spacing': 0.1 },
      paint: { 'text-color': '#8B8F97', 'text-halo-color': '#0E0F11', 'text-halo-width': 1.5 } });
    // VDOT average daily traffic on metered streets (optional view, off by default), drawn under the blocks
    map.addSource('traffic', { type: 'geojson', data: TRAFFIC || empty });
    map.addLayer({ id: 'traffic-line', type: 'line', source: 'traffic', layout: { visibility: 'none', 'line-cap': 'round' },
      paint: { 'line-color': '#7CB7FF', 'line-opacity': 0.45,
               'line-width': ['interpolate', ['linear'], ['zoom'],
                 12, ['interpolate', ['linear'], ['get', 'adt'], 1000, 1, 10000, 2.5, 30000, 5],
                 16, ['interpolate', ['linear'], ['get', 'adt'], 1000, 3, 10000, 8, 30000, 16]] } });
    map.addLayer({ id: 'traffic-lbl', type: 'symbol', source: 'traffic', minzoom: 14, layout: { visibility: 'none',
        'symbol-placement': 'line', 'text-field': ['concat', ['to-string', ['/', ['round', ['/', ['get', 'adt'], 100]], 10]], 'k cars/day'],
        'text-font': ['Noto Sans Bold'], 'text-size': 11, 'symbol-spacing': 320 },
      paint: { 'text-color': '#A9CFFF', 'text-halo-color': '#0E0F11', 'text-halo-width': 2 } });
    map.addLayer({ id: 'blines-sel', type: 'line', source: 'blines', filter: ['==', ['get', 'sel'], true],
      layout: { 'line-cap': 'round' }, paint: { 'line-color': '#F7931A', 'line-width': ['interpolate', ['linear'], ['zoom'], 13, 7, 18, 22], 'line-blur': 1 } });
    map.addLayer({ id: 'blines', type: 'line', source: 'blines', layout: { 'line-cap': 'round', 'line-join': 'round' },
      paint: { 'line-color': ['get', 'c'], 'line-opacity': ['get', 'op'],
               'line-width': ['interpolate', ['linear'], ['zoom'], 13, ['*', ['get', 'lw'], 0.5], 16, ['get', 'lw'], 18, ['*', ['get', 'lw'], 1.8]] } });
    map.addSource('blocks', { type: 'geojson', data: empty });
    map.addLayer({ id: 'heat', type: 'heatmap', source: 'blocks', layout: { visibility: 'none' },
      paint: { 'heatmap-weight': ['get', 'w'], 'heatmap-radius': ['interpolate', ['linear'], ['zoom'], 12, 18, 16, 50],
               'heatmap-intensity': 1.1, 'heatmap-opacity': 0.85,
               'heatmap-color': ['interpolate', ['linear'], ['heatmap-density'], 0, 'rgba(0,0,0,0)', 0.2, '#3a2a14', 0.45, '#c26f0c', 0.7, '#F7931A', 1, '#fff1d6'] } });
    // Heat = fixed hex grid (same cells at every zoom and period), colored in 7 classes low to high
    map.addSource('hex', { type: 'geojson', data: empty });
    map.addLayer({ id: 'hex-fill', type: 'fill', source: 'hex', layout: { visibility: 'none' },
      paint: { 'fill-color': ['get', 'c'], 'fill-opacity': 0.78 } });
    map.addLayer({ id: 'hex-line', type: 'line', source: 'hex', layout: { visibility: 'none' },
      paint: { 'line-color': '#0E0F11', 'line-width': 0.8, 'line-opacity': 0.9 } });
    map.on('mousemove', 'hex-fill', e => {
      const p = e.features[0].properties; map.getCanvas().style.cursor = 'pointer';
      popup.setLngLat(e.lngLat).setHTML(`<b>${esc(p.vt)}</b><br><span style="color:#8B8F97">${esc(p.how)} · ${p.n} block${p.n === 1 ? '' : 's'}</span>`).addTo(map);
    });
    map.on('mouseleave', 'hex-fill', () => { map.getCanvas().style.cursor = ''; popup.remove(); });
    map.addLayer({ id: 'dots', type: 'circle', source: 'blocks',
      paint: { 'circle-radius': ['interpolate', ['linear'], ['zoom'], 12, ['*', ['get', 'r'], 0.55], 15, ['get', 'r'], 18, ['*', ['get', 'r'], 1.8]],
               'circle-color': ['get', 'c'], 'circle-opacity': ['get', 'op'],
               'circle-stroke-color': ['case', ['boolean', ['get', 'sel'], false], '#ffffff', '#0E0F11'],
               'circle-stroke-width': ['case', ['boolean', ['get', 'sel'], false], 2.5, 0.8] } });
    map.addSource('rank', { type: 'geojson', data: empty });
    map.addLayer({ id: 'rank-dot', type: 'circle', source: 'rank',
      paint: { 'circle-radius': ['interpolate', ['linear'], ['zoom'], 12, 6, 16, 11], 'circle-color': '#F7931A', 'circle-stroke-color': '#0E0F11', 'circle-stroke-width': 1.5 } });
    map.addLayer({ id: 'rank-n', type: 'symbol', source: 'rank',
      layout: { 'text-field': ['get', 'n'], 'text-font': ['Noto Sans Bold'], 'text-size': ['interpolate', ['linear'], ['zoom'], 12, 8, 16, 12],
                'text-allow-overlap': true, 'text-ignore-placement': true }, paint: { 'text-color': '#0E0F11' } });
    map.on('click', 'rank-dot', e => openDrawer(+e.features[0].properties.id, true));
    // WMATA stations: circle area = Metro exits per day in the period, ring color = change vs comparison
    map.addSource('metro', { type: 'geojson', data: empty });
    map.addLayer({ id: 'metro-circ', type: 'circle', source: 'metro',
      paint: { 'circle-radius': ['interpolate', ['linear'], ['zoom'], 12, ['*', ['get', 'r'], 0.45], 14, ['get', 'r'], 16, ['*', ['get', 'r'], 1.6], 18, ['*', ['get', 'r'], 2.2]],
               'circle-color': '#0E0F11', 'circle-opacity': 0.35, 'circle-stroke-color': '#7CB7FF', 'circle-stroke-width': 2 } });
    // station name + exits inside the ring (the ring is centered on the station)
    map.addLayer({ id: 'metro-val', type: 'symbol', source: 'metro', minzoom: 12,
      layout: { 'text-field': ['format', ['get', 'short'], { 'text-color': '#F2F2F0' }, '\n', {},
                  ['get', 'label'], { 'font-scale': 0.9, 'text-color': '#A9CFFF' }, ['get', 'chgl'], { 'font-scale': 0.9, 'text-color': ['get', 'tc'] }],
                'text-font': ['Noto Sans Bold'], 'text-size': ['interpolate', ['linear'], ['zoom'], 12, 8, 14, 10, 16, 12, 18, 14],
                'text-anchor': 'center', 'text-max-width': 12, 'text-allow-overlap': true, 'text-ignore-placement': true },
      paint: { 'text-halo-color': '#0E0F11', 'text-halo-width': 1.5 } });
    popup = new maplibregl.Popup({ closeButton: false, closeOnClick: false, offset: 10 });
    const metroHtml = p => `<b>${esc(p.name)} Metro</b><br>${esc(p.detail)}<br><span style="color:#8B8F97">WMATA faregate counts, all day, ${esc(p.span)}</span>`;
    const trafficHtml = p => `<b>${esc(p.street)}</b><br><span style="color:#8B8F97">${esc(p.from)} to ${esc(p.to)}</span><br>
      ${fmt(p.adt)} cars/day average${p.aawdt ? ` · ${fmt(p.aawdt)} weekday` : ''}<br><span style="color:#8B8F97">VDOT ${esc(p.year)} traffic volume, both directions</span>`;
    for (const [lyr, html] of [['metro-circ', metroHtml], ['traffic-line', trafficHtml]]) {
      map.on('mousemove', lyr, e => { map.getCanvas().style.cursor = 'pointer'; popup.setLngLat(e.lngLat).setHTML(html(e.features[0].properties)).addTo(map); });
      map.on('mouseleave', lyr, () => { map.getCanvas().style.cursor = ''; popup.remove(); });
      map.on('click', lyr, e => {                       // phones: tap shows the same card; a tap on a block opens the block instead
        if (map.queryRenderedFeatures(e.point, { layers: ['blines', 'dots'] }).length) return;
        popup.setLngLat(e.lngLat).setHTML(html(e.features[0].properties)).addTo(map);
      });
    }
    map.on('mousemove', 'blines', e => {
      map.getCanvas().style.cursor = 'pointer';
      const p = e.features[0].properties;
      popup.setLngLat(e.lngLat).setHTML(`<b>${esc(p.name)}</b><br><span style="color:#8B8F97">${esc(p.area)}</span><br>
        Period <span style="font-family:var(--mono)">${esc(p.va)}</span>${p.vb !== '' ? ` · Compare <span style="font-family:var(--mono)">${esc(p.vb)}</span> · <span class="${p.cc}">${esc(p.chgt)}</span>` : ''}`).addTo(map);
    });
    map.on('mouseleave', 'blines', () => { map.getCanvas().style.cursor = ''; popup.remove(); });
    map.on('click', 'blines', e => openDrawer(e.features[0].properties.id, true));
    map.on('mousemove', 'dots', e => {
      map.getCanvas().style.cursor = 'pointer';
      const p = e.features[0].properties;
      popup.setLngLat(e.lngLat).setHTML(`<b>${esc(p.name)}</b><br><span style="color:#8B8F97">${esc(p.area)}</span><br>
        Period <span style="font-family:var(--mono)">${esc(p.va)}</span>${p.vb !== '' ? ` · Compare <span style="font-family:var(--mono)">${esc(p.vb)}</span> · <span class="${p.cc}">${esc(p.chgt)}</span>` : ''}`).addTo(map);
    });
    map.on('mouseleave', 'dots', () => { map.getCanvas().style.cursor = ''; popup.remove(); });
    map.on('click', 'dots', e => openDrawer(e.features[0].properties.id, true));
    // street names (zoom 15+) and Metro stations (zoom 12+) from the OpenFreeMap tiles (OpenStreetMap data)
    map.addLayer({ id: 'street-names', type: 'symbol', source: 'ofm', 'source-layer': 'transportation_name', minzoom: 15,
      filter: ['match', ['get', 'class'], ['motorway', 'trunk', 'primary', 'secondary', 'tertiary', 'minor'], true, false],
      layout: { 'symbol-placement': 'line', 'text-field': ['get', 'name'], 'text-font': ['Noto Sans Regular'], 'text-size': ['interpolate', ['linear'], ['zoom'], 15, 10, 18, 13],
                'text-max-angle': 30, 'symbol-spacing': 280 },
      paint: { 'text-color': '#C9CCD2', 'text-halo-color': '#0E0F11', 'text-halo-width': 1.6 } });
    // Metro stops inside Arlington only; the five RB stations are drawn by our own ring layer instead
    const RB_ST = ['Rosslyn', 'Court House', 'Clarendon', 'Virginia Square\u2013GMU', 'Ballston\u2013MU',
      ...(METRO_PTS?.features || []).map(f => f.properties.name)];   // stations we draw ourselves
    const cg = COUNTY?.features?.[0]?.geometry;
    const METRO = ['all', ['==', ['get', 'class'], 'railway'], ['==', ['get', 'subclass'], 'subway'],
      ['has', 'name'], ['!', ['in', ['get', 'name'], ['literal', RB_ST]]], ...(cg ? [['within', cg]] : [])];
    map.addLayer({ id: 'metro-dot', type: 'circle', source: 'ofm', 'source-layer': 'poi', minzoom: 12, filter: METRO,
      paint: { 'circle-radius': ['interpolate', ['linear'], ['zoom'], 12, 4, 16, 7], 'circle-color': '#0E0F11', 'circle-stroke-color': '#F2F2F0', 'circle-stroke-width': 2 } });
    map.addLayer({ id: 'metro-name', type: 'symbol', source: 'ofm', 'source-layer': 'poi', minzoom: 13, filter: METRO,
      layout: { 'text-field': ['concat', 'Ⓜ ', ['get', 'name']], 'text-font': ['Noto Sans Bold'], 'text-size': ['interpolate', ['linear'], ['zoom'], 13, 11, 17, 14],
                'text-offset': [0, 1.1], 'text-anchor': 'top', 'text-allow-overlap': false },
      paint: { 'text-color': '#F2F2F0', 'text-halo-color': '#0E0F11', 'text-halo-width': 2 } });
    res();
  }));
}

// change text: % on a defensible base, otherwise say why there is none
function chgText(o) {
  if (!o || o.st == null) return '-';
  if (o.st === 'new') return 'New activity';
  if (o.st === 'low') return 'Low data';
  return pct(o.chg);
}
function deltaText(o) {
  if (!o || o.va == null || o.vb == null) return '';
  const d = o.va - o.vb;
  return (d > 0 ? '+' : d < 0 ? '-' : '') + valText(Math.abs(d)).replace('/day', '').replace(' per space', '') + (S.metric === 's' || S.metric === 'r' ? '/day' : '');
}
function valText(v) {
  if (v == null) return '-';
  if (S.metric === 'p') return '$' + v.toFixed(2) + '/hr';
  if (S.metric === 't') return v.toFixed(2) + ' per space';
  if (S.metric === 'd') return Math.round(v) + ' min';
  return S.metric === 's' ? fmt(v, v >= 100 ? 0 : 1) + '/day' : S.metric === 'r' ? '$' + fmt(v, 0) + '/day' : (v * 100).toFixed(0) + '%';
}

// Metro exits/entries per day for the period and the comparison, same days of week (WMATA counts are all day: no hour filter)
async function metroWin(F = snap()) {
  if (!loaded.has('t:metro')) return null;
  const w = r => r ? `d between '${r[0]}' and '${r[1]}'` : 'false';
  const rows = await q(`select station, avg(exits) filter (where ${w(F.a)}) as xa, avg(entries) filter (where ${w(F.a)}) as ea,
      count(*) filter (where ${w(F.a)})::integer as na, avg(exits) filter (where ${w(F.b)}) as xb, count(*) filter (where ${w(F.b)})::integer as nb,
      strftime(min(d), '%b %Y') as d0 from metro where isodow(d) in (${dowList(F.dows)}) group by 1`);
  const o = {};
  for (const r of rows) o[r.station] = { ...r, chg: r.na && r.nb && r.xb > 0 ? r.xa / r.xb - 1 : null };
  return o;
}
function paintMetro() {
  const feats = [];
  for (const f of METRO_PTS?.features || []) {
    const st = f.properties.station, m = MET?.[st];
    const xa = m?.na ? m.xa : null;
    const c = '#7CB7FF';
    feats.push({ type: 'Feature', geometry: f.geometry, properties: { ...f.properties, r: xa ? 22 + Math.sqrt(xa) / 7 : 22, c,
      short: f.properties.short || f.properties.name.replace(/[\u2013-](GMU|MU)$/, ''),
      label: xa ? `${(xa / 1000).toFixed(1)}k/day` : 'no data',
      chgl: xa && m.chg != null ? '\n' + pct(m.chg) : '', tc: m?.chg == null ? '#A9CFFF' : m.chg >= 0 ? '#3DDC97' : '#F0616D',
      detail: xa ? `${fmt(xa)} exits and ${fmt(m.ea)} entries per day (${m.na} days)${m.chg != null ? `, exits ${pct(m.chg)} vs ${fmt(m.xb)}` : ''}` : 'No WMATA data for this period (station counts start Jan 2023)',
      span: m?.d0 ? `from ${m.d0}` : 'from Jan 2023' } });
  }
  map.getSource('metro').setData({ type: 'FeatureCollection', features: feats });
  // the Metro toggle hides every Metro mark: our station rings + names and the basemap's other Arlington stops
  for (const l of ['metro-circ', 'metro-val', 'metro-dot', 'metro-name']) if (map.getLayer(l)) map.setLayoutProperty(l, 'visibility', S.metro ? 'visible' : 'none');
  for (const l of ['traffic-line', 'traffic-lbl']) map.setLayoutProperty(l, 'visibility', S.traffic ? 'visible' : 'none');
}

// Turnover map mode: paid cars per estimated paid space per day (selected days and hours), blocks with 3+ spaces.
// 1 = one car all day; a space that turns every hour scores ~6-8. Top 15 get numbered badges.
const TURN_MAX = 7;
function turnOf(o) {
  const sp = o.blk.spaces || 0;
  return sp >= 3 && o.sa.s >= MIN_SESS && LAST?.A?.nd ? o.sa.s / LAST.A.nd / sp : null;
}
// fixed hex grid: pointy-top hexes, HEX_R meters center to corner, anchored at a fixed origin so cells never move
const HEX_R = 130, HEX_LAT0 = 38.88, HEX_PAL = ['#303E66', '#48597C', '#69738A', '#908A87', '#BD9F6B', '#E9B64F', '#FFE78B'];
const HEX_MX = 111320 * Math.cos(HEX_LAT0 * Math.PI / 180), HEX_MY = 110574;
function hexOf(lon, lat) {
  const x = (lon + 77.1) * HEX_MX, y = (lat - HEX_LAT0) * HEX_MY;
  let q = (Math.sqrt(3) / 3 * x - y / 3) / HEX_R, r = (2 / 3 * y) / HEX_R, cz = -q - r;
  let rq = Math.round(q), rr = Math.round(r), rz = Math.round(cz);
  const dq = Math.abs(rq - q), dr = Math.abs(rr - r), dz = Math.abs(rz - cz);
  if (dq > dr && dq > dz) rq = -rr - rz; else if (dr > dz) rr = -rq - rz;
  return [rq, rr];
}
function hexPoly(q, r) {
  const cx = HEX_R * Math.sqrt(3) * (q + r / 2), cy = HEX_R * 1.5 * r, ring = [];
  for (let i = 0; i <= 6; i++) {
    const a = Math.PI / 180 * (60 * (i % 6) - 30);
    ring.push([(cx + HEX_R * Math.cos(a)) / HEX_MX - 77.1, (cy + HEX_R * Math.sin(a)) / HEX_MY + HEX_LAT0]);
  }
  return { type: 'Polygon', coordinates: [ring] };
}
// sessions and revenue add up across blocks in a cell; rates (occupancy, price, turnover, stay, sensors) are a plain average of its blocks
const hexAdds = () => S.metric === 's' || S.metric === 'r';
function hexCells(out) {
  const cells = new Map();
  for (const o of out) {
    if (o.va == null || !o.blk || o.blk.lon == null) continue;
    if (S.area && o.blk.area !== S.area) continue;
    const [q, r] = hexOf(o.blk.lon, o.blk.lat), k = q + ',' + r;
    const c = cells.get(k) || { q, r, sum: 0, n: 0 }; c.sum += o.va; c.n++; cells.set(k, c);
  }
  const list = [...cells.values()].map(c => ({ ...c, v: hexAdds() ? c.sum : c.sum / c.n }));
  const vmax = Math.max(1e-9, ...list.map(c => c.v));
  return { vmax, feats: list.map(c => {
    const t = Math.sqrt(Math.max(0, c.v) / vmax), cls = Math.min(6, Math.floor(t * 7));
    return { type: 'Feature', geometry: hexPoly(c.q, c.r), properties: { c: HEX_PAL[cls], n: c.n, vt: valText(c.v), how: hexAdds() ? 'total of blocks' : 'average of blocks' } };
  }) };
}
function paintMap() {
  paintMetro();
  const out = LAST.out, vmax = Math.max(1e-9, ...out.map(o => o.va || 0));
  // while playing, the color scale only grows (max of the frames so far) so a frame's colors compare to the last one
  if (playing) playing.vmax = Math.max(playing.vmax || 0, vmax);
  const vmaxP = playing ? playing.vmax : vmax;
  const dots = [], lines = [], heat = [], turn = S.mode === 'turn';
  const ranked = turn ? out.filter(o => turnOf(o) != null && (!S.area || o.blk.area === S.area)).sort((x, y) => turnOf(y) - turnOf(x)).slice(0, 15) : [];
  const rankOf = new Map(ranked.map((o, i) => [o.id, i + 1]));
  for (const o of out) {
    const tv = turn ? turnOf(o) : null;
    const t = turn ? Math.min(1, (tv || 0) / TURN_MAX) : Math.sqrt((o.va || 0) / vmaxP);
    let c = rampColor(t), op = 0.9;
    if (turn) {
      op = tv == null ? 0.12 : 0.95;
    } else if (S.mode === 'net') {                                   // net: gains and losses together, no fading
      c = divColor(o.chg);
      op = o.chg == null ? 0.35 : 0.95;
    } else if (S.mode === 'gain' || S.mode === 'loss') {
      c = divColor(o.chg);
      const hit = o.chg != null && (S.mode === 'gain' ? o.chg > 0 : o.chg < 0);
      op = hit ? 0.95 : 0.12;
    }
    if (S.area && o.blk.area !== S.area) op *= 0.15;          // a sub-area is selected: fade everything else
    const props = { id: o.id, name: o.blk.name, area: o.blk.area, r: 3 + 17 * t, lw: 2 + 7 * t, c, op, w: t, sel: o.id === S.sel,
      va: turn ? (tv == null ? 'under 3 paid spaces' : tv.toFixed(2) + ' cars per space per day' + (rankOf.has(o.id) ? ` (#${rankOf.get(o.id)})` : '')) : valText(o.va),
      vb: turn ? '' : S.b ? valText(o.vb) : '', chgt: chgText(o) + (o.chg != null && deltaText(o) ? ` (${deltaText(o)})` : ''), cc: cls(o.chg) };
    const pt = { type: 'Point', coordinates: [o.blk.lon, o.blk.lat] };
    heat.push({ type: 'Feature', geometry: pt, properties: props });
    const g = LINES.get(o.id);
    if (S.view === 'blocks' && g) lines.push({ type: 'Feature', geometry: g, properties: props });
    else dots.push({ type: 'Feature', geometry: pt, properties: props });
  }
  map.getSource('rank').setData({ type: 'FeatureCollection', features: ranked.map((o, i) => ({ type: 'Feature',
    geometry: { type: 'Point', coordinates: [o.blk.lon, o.blk.lat] }, properties: { n: String(i + 1), id: o.id } })) });
  map.getSource('blines').setData({ type: 'FeatureCollection', features: S.mode === 'heat' ? [] : lines });
  map.getSource('blocks').setData({ type: 'FeatureCollection', features: S.mode === 'heat' ? heat : dots });
  map.setFilter('area-hi', ['==', ['get', 'name'], S.area || '']);
  map.setPaintProperty('area-fill', 'fill-opacity', ['case', ['==', ['get', 'name'], S.area || ''], 0.07, 0]);
  map.setLayoutProperty('heat', 'visibility', 'none');
  const HX = S.mode === 'heat' ? hexCells(out) : { feats: [], vmax: 0 };
  map.getSource('hex').setData({ type: 'FeatureCollection', features: HX.feats });
  for (const l of ['hex-fill', 'hex-line']) map.setLayoutProperty(l, 'visibility', S.mode === 'heat' ? 'visible' : 'none');
  map.setLayoutProperty('dots', 'visibility', S.mode === 'heat' ? 'none' : 'visible');
  const lg = $('#legend');
  if (turn) {
    lg.innerHTML = `<div>Turnover: paid cars per space per day${S.h[0] === 0 && S.h[1] === 24 ? '' : ', ' + $('#hval').textContent}</div>
      <div class="bar" style="background:linear-gradient(90deg,${RAMP.join(',')})"></div>
      <div class="ends"><span>0</span><span>1 = all-day parker</span><span>${TURN_MAX}+</span></div>
      <div class="note"><span style="color:#F7931A">●</span> 1-15 = highest turnover (blocks with 3+ paid spaces). Faded = under 3 spaces.</div>`;
  } else if (S.mode === 'gain' || S.mode === 'loss' || S.mode === 'net') {
    const up = LAST.out.filter(o => o.chg > 0).length, dn = LAST.out.filter(o => o.chg < 0).length;
    lg.innerHTML = `<div>Change vs comparison, ${METRIC_NAME[S.metric]}</div>
      <div class="bar" style="background:linear-gradient(90deg,#F0616D,#7a3a45,#555a63,#2d6b55,#3DDC97)"></div>
      <div class="ends"><span>-25%</span><span>0</span><span>+25%</span></div><div class="note">${S.view === 'blocks' ? 'Line width' : 'Circle size'} = period value.</div>
      <div class="note"><span class="up">${up} gaining</span> · <span class="down">${dn} losing</span>${S.b ? '' : ' · pick a Compare to'}</div>`;
  } else if (S.mode === 'heat') {
    lg.innerHTML = `<div>Hex grid (${Math.round(HEX_R * Math.sqrt(3))} m across): ${METRIC_NAME[S.metric]}, ${hexAdds() ? 'total' : 'average'} of blocks in each cell</div>
      <div class="bar" style="background:linear-gradient(90deg,${HEX_PAL.join(',')})"></div>
      <div class="ends"><span>low</span><span>${valText(HX.vmax)}</span></div>`;
  } else {
    lg.innerHTML = `<div>${S.mode === 'heat' ? 'Heat' : S.view === 'blocks' ? 'Block color and width' : 'Circle size and color'}: ${METRIC_NAME[S.metric]}</div>
      <div class="bar" style="background:linear-gradient(90deg,${RAMP.join(',')})"></div>
      <div class="ends"><span>0</span><span>${valText(vmaxP)}${playing ? ' (held while playing)' : ''}</span></div>`;
  }
  lg.insertAdjacentHTML('beforeend', `<div class="note" style="margin-top:6px"><span style="color:#F7931A">━</span> Arlington County line &nbsp;<span style="color:#8B8F97">┅</span> RB station areas</div>`
    + (S.metro ? `<div class="note"><span style="color:#7CB7FF">◯</span> Metro exits per day (WMATA, all day), change vs comparison</div>` : '')
    + (S.traffic ? `<div class="note"><span style="color:#7CB7FF">━</span> Cars per day on metered streets (VDOT ${TRAFFIC?.features?.[0]?.properties?.year || ''}, width = volume)</div>` : ''));
}

// ---------------------------------------------------------------- right panel
let charts = {};
function chart(el, opts, data) {
  if (charts[el]) charts[el].destroy();
  const box = $(el); box.innerHTML = '';
  const w = box.clientWidth - 8;
  charts[el] = new uPlot({ width: w, height: 150, ...opts,
    axes: (opts.axes || [{}, {}]).map((a, i) => ({ stroke: '#8B8F97', grid: { stroke: '#2C2F35', width: 1 }, ticks: { stroke: '#2C2F35' }, font: '11px Inter',
      space: i === 0 ? (PHONE.matches ? 72 : 50) : 30, ...a })) }, data, box);
  watchChart(el);
}

// keep each chart the width of its box (rotation, layout switch, window resize)
const chartRO = new ResizeObserver(es => { for (const e of es) {
  const u = charts['#' + e.target.id]; const w = Math.floor(e.target.clientWidth - 8);
  if (u && w > 0 && Math.abs(u.width - w) > 1) u.setSize({ width: w, height: u.height });
} });
const watched = new Set();
function watchChart(el) { if (!watched.has(el)) { watched.add(el); chartRO.observe($(el)); } }

function totals(win, filter) {
  let s = 0, o = 0, r = 0, sc = 0, sm = 0, sp = 0;
  for (const x of win.rows) { const b = BLOCKS[x.block_id]; if (!b || !filter(b)) continue; s += x.s; o += x.o; r += x.r; sc += x.sc || 0; sm += x.sm || 0; sp += x.sp || 0; }
  return { s, o, r, sc, sm, sp };
}
function scopeFilter() { return b => (S.scope === 'rb' ? b.rb : true) && (!S.area || b.area === S.area); }
const scopeName = () => S.area || (S.scope === 'rb' ? 'RB corridor' : 'Arlington County');
function sumVal(t, nd, spaces) {
  if (!nd) return null;
  if (S.metric === 's') return t.s / nd;
  if (S.metric === 'r') return t.r / 100 / nd;
  if (S.metric === 'p') return t.o >= 600 ? (t.r / 100) / (t.o / 60) : null;
  if (S.metric === 'd') return t.s >= 20 ? t.o / t.s : null;
  if (S.metric === 't') return spaces ? t.s / (spaces * nd) : null;
  if (S.metric === 'n') return t.sc >= 3600 ? t.sm / t.sc : null;
  if (S.metric === 'c') return t.sm >= 3600 ? t.sp / t.sm : null;
  return spaces ? t.o / (spaces * 60 * hoursIn() * nd) : null;
}
function spacesOf(filter, r) {   // paid spaces on blocks that were metering during window r (first/last seen in the feed)
  return Object.values(BLOCKS).filter(b => filter(b) && b.spaces && (!r || (b.first_d <= r[1] && b.last_d >= r[0]))).reduce((a, b) => a + b.spaces, 0);
}

function paintSummary() {
  const { A, B, F } = LAST, f = scopeFilter();
  const ta = totals(A, f), tb = B ? totals(B, f) : null;
  const va = sumVal(ta, A.nd, spacesOf(f, F.a)), vb = B ? sumVal(tb, B.nd, spacesOf(f, F.b)) : null, ch = B && vb ? va / vb - 1 : null;
  const label = { s: 'Sessions / day', r: 'Revenue / day', o: 'Paid occupancy', p: 'Effective $/hr paid', t: 'Turnover / space / day', d: 'Avg paid stay', n: 'Sensor occupancy', c: 'Paid share of occupied time' }[S.metric];
  $('#kpis').innerHTML = `
    <div class="kpi"><div class="l">${label} · ${esc(scopeName())}</div><div class="v">${valText(va).replace('/day', '').replace(' per space', '')}</div><div class="s">${A.nd} clean days</div></div>
    <div class="kpi"><div class="l">${B ? (S.cmp === 'ly' ? 'YoY change' : 'Change vs comparison') : 'No comparison'}</div><div class="v ${cls(ch)}">${pct(ch)}</div><div class="s">${B ? 'was ' + valText(vb).replace('/day', '').replace(' per space', '') + (va != null && vb != null ? ' · ' + deltaText({ va, vb }) : '') : ''}</div></div>`
    + enforcementNote(f);
  // sub-areas
  const areas = {};
  for (const o of LAST.out) { const a = o.blk.area || 'Unknown'; (areas[a] ||= { sa: { s: 0, o: 0, r: 0 }, sb: { s: 0, o: 0, r: 0 }, sp: 0 });
    for (const k of ['s', 'o', 'r']) { areas[a].sa[k] += o.sa[k]; areas[a].sb[k] += o.sb[k]; } areas[a].sp += o.blk.spaces || 0; }
  const rows = Object.entries(areas).map(([a, x]) => { const va = sumVal(x.sa, A.nd, x.sp), vb = B ? sumVal(x.sb, B.nd, x.sp) : null;
    return { a, va, vb, ch: B && vb ? va / vb - 1 : null }; }).sort((x, y) => (y.va || 0) - (x.va || 0));
  $('#areas').innerHTML = `<tr><th>Area <span style="font-weight:400">(click to show on map)</span></th><th>Period</th>${B ? '<th>Compare</th><th>Chg</th>' : ''}${MET ? '<th>Metro exits/day</th>' : ''}</tr>` + rows.map(r =>
    `<tr class="clk${r.a === S.area ? ' on' : ''}" data-a="${esc(r.a)}"><td><span class="sw" style="background:${AREA_COLORS[r.a] || '#555a63'}"></span>${esc(r.a)}</td><td class="n">${valText(r.va).replace('/day', '').replace(' per space', '')}</td>${B ? `<td class="n">${valText(r.vb).replace('/day', '').replace(' per space', '')}</td><td class="n ${cls(r.ch)}">${pct(r.ch)}</td>` : ''}${MET ? metroCell(r.a) : ''}</tr>`).join('');
  paintTop();
  // movers: biggest absolute change in per-day value
  const mv = LAST.out.filter(o => o.st === 'ok' && o.chg != null && (!S.area || o.blk.area === S.area)).map(o => ({ ...o, d: o.va - o.vb })).sort((x, y) => Math.abs(y.d) - Math.abs(x.d)).slice(0, 12);
  $('#movhd').style.display = $('#movers').style.display = B ? '' : 'none';
  $('#movers').innerHTML = `<tr><th>Block</th><th>Period</th><th>Compare</th><th>Chg</th></tr>` + mv.map(o =>
    `<tr class="clk" data-id="${o.id}"><td>${esc(o.blk.name)}</td><td class="n">${valText(o.va).replace('/day', '').replace(' per space', '')}</td><td class="n">${valText(o.vb).replace('/day', '').replace(' per space', '')}</td><td class="n ${cls(o.chg)}">${pct(o.chg)}<br><span style="color:var(--mut)">${deltaText(o)}</span></td></tr>`).join('');
  $$('#movers tr.clk').forEach(tr => tr.onclick = () => openDrawer(+tr.dataset.id, true));
  $$('#areas tr.clk').forEach(tr => tr.onclick = () => selectArea(tr.dataset.a));
  $('#areachip').innerHTML = S.area ? `Showing <b>${esc(S.area)}</b> <button id="areaclear">Show all</button>` : '';
  if (S.area) $('#areaclear').onclick = () => selectArea(S.area);
  paintTrend();
  paintPrices(); paintMetroTrend();
}

// click a sub-area row: zoom to its station area (or its blocks) and fade the rest; click again to clear
function selectArea(a) {
  S.area = S.area === a ? null : a;
  if (S.area) {
    const poly = AREAS?.features.find(f => f.properties.name === S.area);
    const pts = poly ? poly.geometry.coordinates.flat(poly.geometry.type === 'MultiPolygon' ? 2 : 1)
      : Object.values(BLOCKS).filter(b => b.area === S.area && b.lat != null).map(b => [b.lon, b.lat]);
    if (pts.length) {
      const xs = pts.map(p => p[0]), ys = pts.map(p => p[1]);
      map.fitBounds([[Math.min(...xs), Math.min(...ys)], [Math.max(...xs), Math.max(...ys)]], { padding: 50, duration: 700 });
    }
  }
  paintMap(); paintSummary(); writeHash();
}

// effective price paid per hour by sub-area, monthly: dollars paid / paid hours
// (the feed's posted-rate field stays at the base rate, so it cannot show demand pricing)
async function paintPrices() {
  if (paintPrices.done) return;
  const rows = await q(`select b.area, strftime(m.ym, '%Y-%m-%d') ym, sum(m.rev_c) / 100.0 / (sum(m.occ_min) / 60.0) v
    from bm m join blocks b using (block_id) where b.rb group by all having sum(m.occ_min) > 6000 order by ym`);
  const months = [...new Set(rows.map(r => r.ym))].sort();
  const names = Object.keys(AREA_COLORS);
  const data = [months.map(m => D(m).getTime() / 1000),
    ...names.map(a => { const mp = new Map(rows.filter(r => r.area === a).map(r => [r.ym, r.v])); return months.map(m => mp.get(m) ?? null); })];
  chart('#prices', { series: [{}, ...names.map(a => ({ label: a, stroke: AREA_COLORS[a], width: 1.5 }))],
    axes: [{}, { size: 48, values: (u, v) => v.map(n => '$' + n.toFixed(2)) }], legend: { show: false } }, data);
  $('#prices').insertAdjacentHTML('beforeend', '<div class="note" style="padding:0 6px 6px">' +
    names.map(a => `<span style="color:${AREA_COLORS[a]}">━</span> ${a}`).join(' &nbsp;') +
    '<br>Dollars paid ÷ hours paid.</div>');
  paintPrices.done = true;
}

async function paintTrend() {
  const ids = Object.values(BLOCKS).filter(scopeFilter()).map(b => b.block_id).join(',') || '0';
  const rows = await q(`with t as (select ym, sum(sessions)::double s from bm where block_id in (${ids}) group by 1),
     n as (select ym, sum(ok_days)::double n from md group by 1)
     select strftime(ym, '%Y-%m-%d') ym, s / nullif(n, 0) v from t join n using (ym) order by ym`);
  const x = rows.map(r => D(r.ym).getTime() / 1000), y = rows.map(r => r.v);
  chart('#trend', { series: [{}, { label: 'Sessions / clean day', stroke: '#F7931A', width: 1.5, points: { show: rows.length < 40 } }],
    axes: [{}, { size: 56, values: (u, v) => v.map(n => fmt(n)) }], legend: { show: false } }, [x, y]);
}

function paintNotes() {}

// Retail use presets: days + hours + metric. Hours end at 8 PM where meters stop (most RB blocks are MON-SAT 8 AM-8 PM).
const USES = {
  coffee:   { label: 'Coffee: Mon-Fri 8-10 AM, turnover', d: [1, 2, 3, 4, 5], h: [8, 10], m: 't' },
  breakfast:{ label: 'Breakfast / brunch: Mon-Sat 8 AM-2 PM, sessions', d: [1, 2, 3, 4, 5, 6], h: [8, 14], m: 's' },
  fastcas:  { label: 'Fast casual: Mon-Fri 11 AM-2 PM, turnover', d: [1, 2, 3, 4, 5], h: [11, 14], m: 't' },
  fullsvc:  { label: 'Full-service restaurant: Thu-Sat 5-8 PM, sessions', d: [4, 5, 6], h: [17, 20], m: 's' },
  fitness:  { label: 'Fitness: Mon-Fri 4-8 PM, paid occupancy', d: [1, 2, 3, 4, 5], h: [16, 20], m: 'o' },
  services: { label: 'Personal services: Mon-Sat 10 AM-6 PM, turnover', d: [1, 2, 3, 4, 5, 6], h: [10, 18], m: 't' },
  shopping: { label: 'Shopping / specialty: Fri-Sat 11 AM-6 PM, sessions', d: [5, 6], h: [11, 18], m: 's' },
};
function toast(t) { const el = $('#toast'); el.textContent = t; el.classList.add('on'); clearTimeout(el._t); el._t = setTimeout(() => el.classList.remove('on'), 2200); }
// CSV of every block in the current view: same numbers as the map, per clean day
function exportCsv() {
  if (!LAST) return;
  const { A, B, F } = LAST, cols = ['block_id', 'block', 'sub_area', 'est_paid_spaces', 'meter_hours', 'sessions_per_day', 'paid_min_per_day', 'revenue_per_day',
    'turnover_per_space', 'avg_stay_min', 'effective_rate_hr', 'cmp_sessions_per_day', 'change_pct_' + S.metric, 'change_status'];
  const rows = LAST.out.filter(o => !S.area || o.blk.area === S.area).map(o => {
    const sp = o.blk.spaces, s = o.sa.s / A.nd;
    return [o.id, o.blk.name, o.blk.area, sp ?? '', o.blk.restriction || '', s.toFixed(2), (o.sa.o / A.nd).toFixed(1), (o.sa.r / 100 / A.nd).toFixed(2),
      sp ? (s / sp).toFixed(3) : '', o.sa.s ? (o.sa.o / o.sa.s).toFixed(1) : '', o.sa.o >= 600 ? ((o.sa.r / 100) / (o.sa.o / 60)).toFixed(2) : '',
      B ? (o.sb.s / B.nd).toFixed(2) : '', o.chg != null ? (o.chg * 100).toFixed(1) : '', o.st || ''];
  });
  const head = [`# RB Corridor Parking Explorer export, ${location.href}`,
    `# period ${F.a.join(' to ')} (${A.nd} clean days)${B ? `, comparison ${F.b.join(' to ')} (${B.nd} clean days)` : ''}; days ${[...F.dows].sort().map(d => DOWN[d]).join(' ')}; hours ${F.h.join('-')}; scope ${scopeName()}`,
    '# per clean day; source Arlington County ParkingMeter/ParkingTransactions (paid sessions, not unique vehicles or visitors)'];
  if (sensorMetric()) head.push(`# sensor data ${M.sensor.first} to ${M.sensor.through}. ${sensorGap()}`);
  const esc2 = v => /[",\n]/.test(String(v)) ? `"${String(v).replace(/"/g, '""')}"` : v;
  const csv = head.join('\n') + '\n' + [cols, ...rows].map(r => r.map(esc2).join(',')).join('\n');
  const a = document.createElement('a'); a.href = URL.createObjectURL(new Blob([csv], { type: 'text/csv' }));
  a.download = `rb-parking_${F.a[0]}_${F.a[1]}.csv`; a.click(); setTimeout(() => URL.revokeObjectURL(a.href), 2000);
}

// ---------- meter enforcement hours (from each block's posted restriction text, e.g. "MON - SAT 8AM - 8PM")
function enforcement(txt) {
  const m = /(MON|TUE|WED|THU|FRI|SAT|SUN)\s*-\s*(MON|TUE|WED|THU|FRI|SAT|SUN).*?(\d{1,2})\s*(AM|PM)\s*-\s*(\d{1,2})\s*(AM|PM)/i.exec(txt || '');
  if (!m) return null;
  const D7 = ['MON', 'TUE', 'WED', 'THU', 'FRI', 'SAT', 'SUN'], d0 = D7.indexOf(m[1].toUpperCase()) + 1, d1 = D7.indexOf(m[2].toUpperCase()) + 1;
  const h = (n, ap) => (+n % 12) + (ap.toUpperCase() === 'PM' ? 12 : 0);
  return { d0, d1, h0: h(m[3], m[4]), h1: h(m[5], m[6]) };
}
function enforcementNote(f) {
  const F = LAST.F, blocks = Object.values(BLOCKS).filter(f);
  let outH = 0, outD = 0, known = 0; const offDays = {};
  for (const b of blocks) {
    const e = enforcement(b.restriction); if (!e) continue; known++;
    const allDay = F.h[0] === 0 && F.h[1] === 24;          // all day is the default view: no warning there
    if (!allDay && (F.h[0] < e.h0 || F.h[1] > e.h1)) outH++;
    const off = [...F.dows].filter(d => d < e.d0 || d > e.d1);
    if (off.length) { outD++; for (const d of off) offDays[d] = (offDays[d] || 0) + 1; }
  }
  const bits = [];
  if (outH) bits.push(`${outH} of ${known} blocks are not metered for part of the selected hours (most meter 8 AM to 8 PM), so paid activity in those hours is zero by rule, not by demand`);
  if (outD) bits.push(`${outD} of ${known} blocks are not metered on ${Object.keys(offDays).sort().map(d => DOWN[d]).join(' / ')} (free parking there, not zero demand)`);
  return bits.length ? `<div class="note warn" style="grid-column:1/-1">Enforcement: ${bits.join('; ')}. Paid occupancy counts all selected hours.</div>` : '';
}

// ---------- data coverage: which calendar days count and why the others do not
async function paintCoverage(F) {
  const one = async r => {
    if (!r) return null;
    const x = (await q(`select count(*)::int n_cal_loaded,
        count(*) filter (where dow in (${dowList(F.dows)}))::int n_sel,
        count(*) filter (where dow in (${dowList(F.dows)}) and ok)::int n_ok,
        count(*) filter (where dow in (${dowList(F.dows)}) and flag = 'feed_gap')::int n_gap,
        count(*) filter (where dow in (${dowList(F.dows)}) and flag = 'low' and holiday is not null)::int n_hol,
        count(*) filter (where dow in (${dowList(F.dows)}) and flag = 'low' and holiday is null)::int n_low
      from dq where d between date '${r[0]}' and date '${r[1]}'`))[0];
    return { ...x, n_cal: days(r[0], r[1]) };
  };
  const a = await one(F.a), b = await one(F.b);
  const row = (k, lab) => `<tr><td>${lab}</td><td class="n">${a[k]}</td>${b ? `<td class="n">${b[k]}</td>` : ''}</tr>`;
  const cov = x => x.n_sel ? (100 * x.n_ok / x.n_sel).toFixed(1) + '%' : '-';
  $('#coverage').innerHTML = `<table><tr><th></th><th>Period</th>${b ? '<th>Compare</th>' : ''}</tr>
    ${row('n_cal', 'Calendar days')}${row('n_cal_loaded', 'Days with data loaded')}${row('n_sel', 'Selected weekdays')}
    ${row('n_gap', 'Excluded: ParkMobile feed gap')}${row('n_hol', 'Excluded: holiday (low volume)')}${row('n_low', 'Excluded: other isolated low day')}
    ${row('n_ok', 'Clean days used')}<tr><td>Coverage of selected weekdays</td><td class="n">${cov(a)}</td>${b ? `<td class="n">${cov(b)}</td>` : ''}</tr></table>
    <div class="note">Every number is per clean day. A day is dropped when ParkMobile rows fall under 40% of the same weekday's median while meters look normal (a county feed gap, not demand), or when the whole day is under 40% of the same weekday in the 4 weeks before and after (holidays, storms). Data through ${M.data_through}, built ${M.built.slice(0, 10)}.</div>`;
}
// top blocks for retail: most different cars per space per day (turnover), or most cars per day.
// Blocks under 3 est. paid spaces are left out: one busy space would top the list.
function metroCell(area) {
  const m = MET?.[STATION_OF[area]];
  if (!m?.na) return '<td class="n">-</td>';
  return `<td class="n">${fmt(m.xa)}${m.chg != null ? ` <span class="${cls(m.chg)}">${pct(m.chg)}</span>` : ''}</td>`;
}
// monthly Metro exits per day by station (selected days of week), next to the parking trend
async function paintMetroTrend() {
  if (!loaded.has('t:metro')) { $('#metrohd').hidden = $('#metrotrend').hidden = true; return; }
  const rows = await q(`select station, strftime(date_trunc('month', d), '%Y-%m-%d') as m, avg(exits) as x from metro
      where isodow(d) in (${dowList()}) group by all order by 2`);
  const ms = [...new Set(rows.map(r => r.m))], names = Object.keys(STATION_OF);
  const x = ms.map(m => D(m).getTime() / 1000);
  const data = [x, ...names.map(a => ms.map(m => rows.find(r => r.m === m && r.station === STATION_OF[a])?.x ?? null))];
  chart('#metrotrend', { series: [{}, ...names.map(a => ({ label: a, stroke: AREA_COLORS[a], width: 1.5 }))],
    axes: [{}, { size: 52, values: (u, v) => v.map(n => fmt(n)) }], legend: { show: false } }, data);
}
function paintTop() {
  const { A, B } = LAST, TOPN = 15;
  const rows = LAST.out.filter(o => (!S.area || o.blk.area === S.area) && (o.blk.spaces || 0) >= 3 && o.sa.s >= MIN_SESS).map(o => {
    const sp = o.blk.spaces, cars = o.sa.s / A.nd, turn = cars / sp, stay = o.sa.o / o.sa.s;
    const tb = B && o.st === 'ok' ? o.sb.s / B.nd / sp : null;
    return { o, cars, sp, turn, stay, ch: tb ? turn / tb - 1 : null };
  }).sort((x, y) => S.rank === 't' ? y.turn - x.turn : y.cars - x.cars).slice(0, TOPN);
  press('#rankby button', b => b.dataset.r === S.rank);
  $('#topnote').textContent = `${S.area || (S.scope === 'rb' ? 'RB corridor' : 'County')}, period selected, blocks with 3+ paid spaces. Turnover = paid cars per space per day: an all-day office parker is 1.`;
  $('#top').innerHTML = `<tr><th>#</th><th>Block</th><th>Turnover</th><th>Cars/day</th><th>Spaces</th><th>Avg stay</th>${B ? '<th>Turn. chg</th>' : ''}</tr>` + rows.map((r, i) =>
    `<tr class="clk" data-id="${r.o.id}"><td class="n">${i + 1}</td><td><span class="sw" style="background:${AREA_COLORS[r.o.blk.area] || '#555a63'}"></span>${esc(r.o.blk.name)}</td>
     <td class="n" style="color:var(--acc)">${r.turn.toFixed(2)}</td><td class="n">${fmt(r.cars, r.cars >= 100 ? 0 : 1)}</td><td class="n">${r.sp}</td><td class="n">${Math.round(r.stay)} min</td>${B ? `<td class="n ${cls(r.ch)}">${pct(r.ch)}</td>` : ''}</tr>`).join('');
  $$('#top tr.clk').forEach(tr => tr.onclick = () => openDrawer(+tr.dataset.id, true));
}
// ---------------------------------------------------------------- drawer
function nearestMetro(b) {
  let best = null;
  for (const f of METRO_PTS?.features || []) {
    const [x, y] = f.geometry.coordinates;
    const dm = Math.hypot((x - b.lon) * 111320 * Math.cos(b.lat * Math.PI / 180), (y - b.lat) * 110540);
    if (!best || dm < best.d) best = { d: dm, n: f.properties.short || f.properties.name };
  }
  return best ? `${best.n}, ${fmt(Math.round(best.d * 3.28084 / 50) * 50)} ft straight line` : '-';
}
async function openDrawer(id, fly) {
  S.sel = id; const b = BLOCKS[id]; if (!b) return;
  const dv = ++DRAWV, F = LAST?.F || snap(), live = () => dv === DRAWV && S.sel === id;
  $('#summary').style.display = 'none'; $('#drawer').classList.add('on');
  $('#dname').textContent = b.name;
  $('#dfacts').innerHTML = [['Area', b.area], ['Est. paid spaces', b.spaces ?? '-'], ['Rate', b.rate != null ? '$' + b.rate.toFixed(2) + '/hr' : '-'],
    ['Max stay', b.max_hours != null ? b.max_hours + ' hr' : '-'], ['Hours', b.restriction || '-'], ['Nearest Metro', nearestMetro(b)], ['Seen', `${b.first_d} to ${b.last_d}`]]
    .map(([k, v]) => `<span>${k}</span><span>${esc(v)}</span>`).join('');
  const o = LAST?.out.find(x => x.id === id);
  $('#dkpis').innerHTML = `<div class="kpi"><div class="l">Period</div><div class="v">${valText(o?.va)}</div></div>
    <div class="kpi"><div class="l">vs comparison</div><div class="v ${cls(o?.chg)}">${pct(o?.chg)}</div><div class="s">${S.b ? 'was ' + valText(o?.vb) : ''}</div></div>`;
  if (fly) map.easeTo({ center: [b.lon, b.lat], zoom: Math.max(map.getZoom(), 16) });
  if (fly && PHONE.matches) $('#right').scrollIntoView({ behavior: 'smooth' });   // phone: drawer sits below the map
  if (LAST) paintMap();
  writeHash();

  // trend + rate changes
  const tr = await q(`select strftime(m.ym, '%Y-%m-%d') ym, b.sessions / nullif(m.n, 0) v
     from (select ym, sum(ok_days)::double n from md group by 1) m left join bm b on b.ym = m.ym and b.block_id = ${id} order by m.ym`);
  if (!live()) return;
  chart('#dtrend', { series: [{}, { label: 'Sessions / clean day', stroke: '#F7931A', width: 1.5, spanGaps: false, points: { show: tr.length < 40 } }],
    axes: [{}, { size: 48, values: (u, v) => v.map(n => fmt(n)) }], legend: { show: false } },
    [tr.map(r => D(r.ym).getTime() / 1000), tr.map(r => r.v)]);
  const pr = await q(`select strftime(ym, '%Y-%m-%d') ym, case when occ_min > 600 then rev_c / 100.0 / (occ_min / 60.0) end v from bm where block_id = ${id} order by ym`);
  if (!live()) return;
  chart('#dprice', { series: [{}, { label: '$/hr paid', stroke: '#3DDC97', width: 1.5, spanGaps: false }],
    axes: [{}, { size: 48, values: (u, v) => v.map(n => '$' + n.toFixed(2)) }], legend: { show: false } },
    [pr.map(r => D(r.ym).getTime() / 1000), pr.map(r => r.v)]);
  const pv = pr.filter(r => r.v != null), first = pv.find(r => r.ym >= '2019-01-01'), last = pv[pv.length - 1];
  $('#dratenote').textContent = first && last ? `Effective price paid: $${first.v.toFixed(2)}/hr in ${first.ym.slice(0, 7)}, $${last.v.toFixed(2)}/hr in ${last.ym.slice(0, 7)}.` : '';

  // hourly profile and day-of-week, same engine and filters as the map (hours ignore the time filter here)
  const eng = LAST?.eng || engineFor(F.a, F.b);
  const prof = async r => {
    if (!r) return null;
    const w = await windowAgg(r, eng, 'hr', { ...F, h: [0, 24] });                       // hourly profile: all 24 hours
    const byH = new Array(24).fill(0); for (const x of w.rows) if (x.block_id === id) byH[x.hr] += x.s;
    const w2 = await windowAgg(r, eng, 'dow', { ...F, dows: new Set([1, 2, 3, 4, 5, 6, 7]) });   // day of week: all 7 days
    const byD = new Array(8).fill(0); for (const x of w2.rows) if (x.block_id === id) byD[x.dow] += x.s;
    return { h: byH.map(v => w.nd ? v / w.nd : null), d: byD.map((v, i) => w2.nByDow[i] ? v / w2.nByDow[i] : null) };
  };
  const pa = await prof(F.a), pb = await prof(F.b);
  if (!live()) return;
  const hx = [...Array(24).keys()];
  const ser = [{}, { label: 'A', stroke: '#F7931A', width: 2 }]; const dat = [hx, pa.h];
  if (pb) { ser.push({ label: 'B', stroke: '#7C8696', width: 1.5, dash: [4, 3] }); dat.push(pb.h); }
  chart('#dhour', { scales: { x: { time: false, range: [0, 23] } }, series: ser, legend: { show: false },
    axes: [{ splits: () => [0, 3, 6, 9, 12, 15, 18, 21], values: (u, v) => v.map(h => (h % 12 || 12) + (h < 12 ? 'a' : 'p')) },
           { size: 40, values: (u, v) => v.map(n => fmt(n, n < 10 ? 1 : 0)) }] }, dat);
  $('#dhour').insertAdjacentHTML('beforeend', `<div class="note" style="padding:0 6px 4px"><span style="color:#F7931A">━</span> period` + (pb ? ` · <span style="color:#7C8696">┅</span> comparison` : '') + '</div>');
  // day of week: plain HTML bars (A orange, B grey), per clean day of that weekday
  const mx = Math.max(1e-9, ...[1, 2, 3, 4, 5, 6, 7].flatMap(i => [pa.d[i] || 0, pb?.d[i] || 0]));
  $('#ddow').innerHTML = '<div style="display:grid;grid-template-columns:repeat(7,1fr);gap:6px;align-items:end;height:130px;padding:6px 6px 0">' +
    [1, 2, 3, 4, 5, 6, 7].map(i => `<div style="display:flex;gap:2px;align-items:end;justify-content:center;height:100%">
      <div title="A ${fmt(pa.d[i], 1)}" style="width:40%;background:#F7931A;border-radius:2px 2px 0 0;height:${100 * (pa.d[i] || 0) / mx}%"></div>
      ${pb ? `<div title="B ${fmt(pb.d[i], 1)}" style="width:40%;background:#7C8696;border-radius:2px 2px 0 0;height:${100 * (pb.d[i] || 0) / mx}%"></div>` : ''}</div>`).join('') +
    '</div><div style="display:grid;grid-template-columns:repeat(7,1fr);gap:6px;padding:4px 6px 6px;font:500 11px var(--mono);color:var(--mut);text-align:center">' +
    [1, 2, 3, 4, 5, 6, 7].map(i => `<div>${DOWN[i]}<br><span style="color:var(--ink)">${pa.d[i] == null ? '-' : fmt(pa.d[i], 0)}</span>${pb ? `<br>${pb.d[i] == null ? '-' : fmt(pb.d[i], 0)}` : ''}</div>`).join('') + '</div>';
}
function closeDrawer() { S.sel = null; $('#drawer').classList.remove('on'); $('#summary').style.display = ''; if (LAST) paintMap(); writeHash(); }

// ---------------------------------------------------------------- presets + controls
function compareRange(a) {
  if (!a || S.cmp === 'none') return null;
  if (S.cmp === 'ly') return [addDays(a[0], -364), addDays(a[1], -364)];          // same weekdays one year earlier
  if (S.cmp === '2019') {                                                          // same calendar dates in 2019
    const y = r => '2019' + (r.slice(4) === '-02-29' ? '-02-28' : r.slice(4));
    const span = +a[1].slice(0, 4) - +a[0].slice(0, 4);
    return [y(a[0]), (2019 + span) + a[1].slice(4)];
  }
  return S.b;                                                                      // custom: keep the typed dates
}
function preset(p) {
  const T = M.data_through, t = D(T);
  const lastSun = addDays(T, -((t.getUTCDay() + 7) % 7));                    // last Sunday on or before data_through
  const prevMonthEnd = iso(new Date(Date.UTC(t.getUTCFullYear(), t.getUTCMonth(), 0)));
  if (p === 'last13') S.a = [addDays(lastSun, -90), lastSun];
  if (p === 'ytd') S.a = [`${T.slice(0, 4)}-01-01`, T];
  if (p === 'last12') S.a = [addDays(prevMonthEnd, 1 - 365).slice(0, 8) + '01', prevMonthEnd];
  if (p === 'summer') { let y = +T.slice(0, 4); if (T < `${y}-08-31`) y -= 1; S.a = [`${y}-06-01`, `${y}-08-31`]; }
  if (p === 'full') { S.a = [M.first_day, T]; S.cmp = 'none'; }
  S.b = compareRange(S.a);
  clampRanges(); syncControls(); run();
}
function clampRanges() {
  const c = r => r && [r[0] < M.first_day ? M.first_day : r[0], r[1] > M.data_through ? M.data_through : r[1]];
  S.a = c(S.a); S.b = c(S.b);
}
function press(sel, test) { $$(sel).forEach(b => b.setAttribute('aria-pressed', String(test(b)))); }
function syncControls() {
  $('#a0').value = S.a[0]; $('#a1').value = S.a[1]; $('#b0').value = S.b?.[0] || ''; $('#b1').value = S.b?.[1] || '';
  $('#cmp').value = S.cmp; $('#bwrap').hidden = S.cmp !== 'custom';
  $('#cmpnote').textContent = S.b && S.cmp !== 'custom' ? `${S.b[0]} to ${S.b[1]}` : '';
  syncSliders();
  press('#dows button', b => S.dows.has(+b.dataset.d));
  press('#dowp button', b => [...b.dataset.d].map(Number).sort().join() === [...S.dows].sort().join());
  press('#hrp button', b => b.dataset.h === S.h.join(','));
  $('#h0').value = S.h[0]; $('#h1').value = S.h[1];
  press('#metric button', b => b.dataset.m === S.metric);
  if (M?.sensor) {                                       // say where sensor data stops, and flag a window outside it
    const out = S.a[0] > M.sensor.through || S.a[1] < M.sensor.first;
    $('#sennote').hidden = !sensorMetric();
    $('#sennote').innerHTML = `Sensor data: ${M.sensor.first} to ${M.sensor.through}.` + (out ? ' <span style="color:#F7931A">Your period is outside it, so the map is empty.</span>'
      : S.a[1] > M.sensor.through ? ` <span style="color:#F7931A">Your period runs past it: sensor figures use days through ${M.sensor.through} only.</span>` : '')
      + (sensorGap() ? ' ' + sensorGap() : '');
  }
  press('#scope button', b => b.dataset.s === S.scope);
  press('#modes button', b => b.dataset.v === S.mode);
  $('#modes button[data-v=net]').textContent = S.cmp === 'ly' ? 'YoY' : 'Change';
  press('#view button[data-w]', b => b.dataset.w === S.view);
  press('#layers button', b => !!S[b.dataset.l]);
  $('#incflag').checked = S.inc;
  filterSummary();
}
// one-line summary of the active filters for the phone filter bar
function filterSummary() {
  const on = sel => $$(sel).find(b => b.getAttribute('aria-pressed') === 'true')?.textContent;
  const per = on('#presets button') || (S.a ? `${S.a[0]} to ${S.a[1]}` : '');
  const cmp = S.cmp === 'none' || !S.b ? 'no comparison' : S.cmp === 'custom' ? `vs ${S.b[0]} to ${S.b[1]}` : 'vs ' + $('#cmp').selectedOptions[0].textContent.toLowerCase();
  const dw = on('#dowp button') || [...S.dows].sort().map(d => DOWN[d]).join(' ');
  const hr = S.h[0] === 0 && S.h[1] === 24 ? 'all day' : `${hl(S.h[0])} to ${hl(S.h[1] % 24)}`;
  $('#fsumt').textContent = `${per} · ${cmp} · ${dw} · ${hr} · ${$$('#metric button').find(b => b.dataset.m === S.metric)?.textContent || ''}`;
  $('#hsum').textContent = $('#fsumt').textContent + (S.area ? ` · ${S.area}` : '') + (S.sel != null && BLOCKS[S.sel] ? ` · ${BLOCKS[S.sel].name}` : '');
}
function setSheet(open) {
  document.body.classList.toggle('fopen', open); $('#fbtn').setAttribute('aria-expanded', String(open));
  if (open) $('#fclose').focus(); else { $('#fbtn').focus({ preventScroll: true }); map?.resize(); }
}
// default framing: the five RB station areas, with room for the buttons on top and the zoom control on the right
function homeView() {
  const pts = [];
  for (const f of AREAS?.features || []) (function walk(c) { typeof c[0] === 'number' ? pts.push(c) : c.forEach(walk); })(f.geometry.coordinates);
  if (!pts.length) for (const b of Object.values(BLOCKS)) if (b.rb && b.lat != null) pts.push([b.lon, b.lat]);
  if (!pts.length) return;
  const xs = pts.map(p => p[0]), ys = pts.map(p => p[1]);
  map.fitBounds([[Math.min(...xs), Math.min(...ys)], [Math.max(...xs), Math.max(...ys)]],
    { padding: PHONE.matches ? { top: 110, bottom: 10, left: 10, right: 50 } : { top: Math.round(0.17 * map.getContainer().clientHeight), bottom: 20, left: 30, right: 80 }, duration: 0 });
}
function placeOverlays() {                 // move the time sliders and legend under the map on phones, back onto it on desktop
  const phone = PHONE.matches, home = $('#mapfoot');        // under the map on every screen size
  for (const id of ['#timebar', '#legend']) if ($(id).parentElement !== home) home.appendChild($(id));
  if (!phone) setSheet(false);
  if (map) { phone ? map.cooperativeGestures.enable() : map.cooperativeGestures.disable(); map.resize(); }
  setTimeout(() => $('.maplibregl-ctrl-attrib')?.classList.remove('maplibregl-compact-show'), 0);   // attribution starts as the (i) button
}
function wire() {
  $('#dows').innerHTML = DOWN.slice(1).map((d, i) => `<button data-d="${i + 1}">${d}</button>`).join('');
  const hopt = (n, lab) => `<option value="${n}">${lab}</option>`;
  const hl = h => h === 0 || h === 24 ? '12 AM' : h === 12 ? '12 PM' : h < 12 ? h + ' AM' : (h - 12) + ' PM';
  $('#h0').innerHTML = [...Array(24).keys()].map(h => hopt(h, hl(h))).join('');
  $('#h1').innerHTML = [...Array(24).keys()].map(h => hopt(h + 1, hl(h + 1))).join('');
  $$('#presets button').forEach(b => b.onclick = () => { press('#presets button', x => x === b); preset(b.dataset.p); });
  $$('#dows button').forEach(b => b.onclick = () => { const d = +b.dataset.d; S.dows.has(d) ? S.dows.delete(d) : S.dows.add(d); if (!S.dows.size) S.dows.add(d); syncControls(); run(); });
  $$('#dowp button').forEach(b => b.onclick = () => { S.dows = new Set([...b.dataset.d].map(Number)); syncControls(); run(); });
  $$('#hrp button').forEach(b => b.onclick = () => { S.h = b.dataset.h.split(',').map(Number); syncControls(); run(); });
  $('#h0').onchange = $('#h1').onchange = () => { const h0 = +$('#h0').value, h1 = +$('#h1').value; S.h = [h0, h1 === h0 ? h0 + 1 : h1 % 24 === h0 ? 24 : h1]; syncControls(); run(); };
  $$('#metric button').forEach(b => b.onclick = () => {
    S.metric = b.dataset.m;
    // sensor metrics: if the period starts after the county sensor feed ends, jump to the last 13 weeks it covers
    if (sensorMetric() && S.a[0] > M.sensor.through) {
      S.a = [addDays(M.sensor.through, -90), M.sensor.through]; S.b = compareRange(S.a);
      press('#presets button', () => false); clampRanges();
    }
    syncControls(); run();
  });
  $$('#scope button').forEach(b => b.onclick = () => { S.scope = b.dataset.s; syncControls(); run(); });
  $$('#modes button').forEach(b => b.onclick = () => { S.mode = b.dataset.v; syncControls(); paintMap(); writeHash(); });
  $$('#view button[data-w]').forEach(b => b.onclick = () => { S.view = b.dataset.w; syncControls(); paintMap(); writeHash(); });
  $$('#layers button').forEach(b => b.onclick = () => { S[b.dataset.l] = !S[b.dataset.l]; syncControls(); paintMap(); writeHash(); });
  for (const id of ['a0', 'a1']) $('#' + id).onchange = () => {
    S.a = [$('#a0').value, $('#a1').value]; if (S.a[0] > S.a[1]) S.a.reverse();
    S.b = compareRange(S.a); press('#presets button', () => false); clampRanges(); syncControls(); run();
  };
  for (const id of ['b0', 'b1']) $('#' + id).onchange = () => {
    if ($('#b0').value && $('#b1').value) { S.b = [$('#b0').value, $('#b1').value]; if (S.b[0] > S.b[1]) S.b.reverse(); clampRanges(); run(); }
  };
  $('#cmp').onchange = () => {
    S.cmp = $('#cmp').value;
    if (S.cmp === 'custom') S.b = S.b || compareRange.call(null, S.a) || [addDays(S.a[0], -364), addDays(S.a[1], -364)];
    else S.b = compareRange(S.a);
    clampRanges(); syncControls(); run();
  };
  wireSliders();
  $('#dclose').onclick = closeDrawer;
  $('#usep').onchange = e => { const u = USES[e.target.value]; if (!u) return;
    S.dows = new Set(u.d); S.h = u.h; S.metric = u.m; press('#hrp button', b => b.dataset.h === S.h.join(',')); syncControls(); run(); };
  $('#copylink').onclick = async () => {
    try { await navigator.clipboard.writeText(location.href); toast('Link copied: opens this exact view'); }
    catch { prompt('Copy this link', location.href); }
  };
  $('#csv').onclick = exportCsv;
  $('#methbtn').onclick = () => $('#meth').showModal();
  $('#methclose').onclick = () => $('#meth').close();
  $$('#rankby button').forEach(b => b.onclick = () => { S.rank = b.dataset.r; if (LAST) paintTop(); writeHash(); });
  $('#fbtn').onclick = () => setSheet(!document.body.classList.contains('fopen'));
  $('#fclose').onclick = () => setSheet(false);
  document.addEventListener('keydown', e => { if (e.key === 'Escape' && document.body.classList.contains('fopen')) setSheet(false); });
}

// ---------------------------------------------------------------- time sliders on the map
let MONTHS = [];
function monthEnd(m) { const d = D(m + '-01'); return iso(new Date(Date.UTC(d.getUTCFullYear(), d.getUTCMonth() + 1, 0))); }
function hl(h) { return h === 0 || h === 24 ? '12 AM' : h === 12 ? '12 PM' : h < 12 ? h + ' AM' : (h - 12) + ' PM'; }
function syncSliders() {
  if (!MONTHS.length) return;
  const one = S.a && S.a[0].slice(0, 7) === S.a[1].slice(0, 7) && S.a[0].endsWith('-01');
  const i = MONTHS.indexOf(S.a[0].slice(0, 7));
  $('#mslider').value = one && i >= 0 ? i : MONTHS.length - 1;
  $('#mval').textContent = one ? D(S.a[0]).toLocaleDateString('en-US', { month: 'short', year: 'numeric', timeZone: 'UTC' }) : 'Pick a month';
  const single = S.h[1] - S.h[0] === 1;
  $('#hslider').value = single ? S.h[0] : -1;
  $('#hval').textContent = S.h[0] === 0 && S.h[1] === 24 ? 'All day' : `${hl(S.h[0])} to ${hl(S.h[1] % 24)}`;
}
// run() calls from sliders and play buttons are coalesced: at most one query in flight, the latest request wins
let running = false, pending = false;
async function runLatest() {
  if (running) { pending = true; return; }
  running = true;
  try { await run(); } finally { running = false; }
  if (pending) { pending = false; runLatest(); }
}
function setMonth(i) {
  const m = MONTHS[i]; if (!m) return;
  S.a = [m + '-01', monthEnd(m)]; S.b = compareRange(S.a);
  press('#presets button', () => false); clampRanges(); syncControls(); runLatest();
}
function setHour(h) {
  S.h = h < 0 ? [0, 24] : [h, h + 1];
  press('#hrp button', b => b.dataset.h === S.h.join(',')); syncControls(); runLatest();
}
let playing = null;
let SPEED = 1;
function stopPlay() { clearInterval(playing?.t); playing = null; $('#mplay').textContent = '▶'; $('#hplay').textContent = '▶'; $('#playbadge').hidden = true; if (LAST) paintMap(); }
function play(kind) {
  if (playing?.kind === kind) return stopPlay();
  stopPlay();
  const btn = kind === 'm' ? '#mplay' : '#hplay';
  $(btn).textContent = '❚❚';
  playing = { kind, vmax: 0, t: setInterval(() => {
    if (running) return;                                     // wait for the map to catch up before the next frame
    if (kind === 'm') { let i = +$('#mslider').value + 1; if (i >= MONTHS.length) i = 0; setMonth(i); }
    else { let h = +$('#hslider').value + 1; if (h > 23) h = 0; setHour(h); }
    $('#playbadge').hidden = false; $('#playbadge').textContent = kind === 'm' ? $('#mval').textContent : $('#hval').textContent;
  }, (kind === 'm' ? 1200 : 900) / SPEED) };
}
function wireSliders() {
  const last = M.data_through.slice(0, 7);
  for (let d = D(M.first_day); iso(d).slice(0, 7) <= last; d = new Date(Date.UTC(d.getUTCFullYear(), d.getUTCMonth() + 1, 1))) MONTHS.push(iso(d).slice(0, 7));
  $('#mslider').max = MONTHS.length - 1;
  $('#mslider').oninput = e => { stopPlay(); setMonth(+e.target.value); };
  $('#hslider').oninput = e => { stopPlay(); setHour(+e.target.value); };
  $('#tbtog').onclick = () => {                       // time playback starts collapsed; open on demand
    const open = $('#tbrows').hidden; $('#tbrows').hidden = !open; $('#timebar').classList.toggle('min', !open);
    $('#tbtog').setAttribute('aria-expanded', String(open)); if (!open) stopPlay();
  };
  if (!PHONE.matches) $('#tbtog').click();          // desktop keeps the sliders open, as before
  $$('#speed button').forEach(b => b.onclick = () => { SPEED = +b.dataset.s; press('#speed button', x => x === b);
    if (playing) { const k = playing.kind; stopPlay(); play(k); } });
  press('#speed button', b => b.dataset.s === '1');
  $('#mplay').onclick = () => play('m');
  $('#hplay').onclick = () => play('h');
  $('#mlabels').innerHTML = MONTHS.filter(m => m.endsWith('-01')).map((m, i) => `<span class="${i % 2 ? 'odd' : ''}">${m.slice(0, 4)}</span>`).join('');
}

// shareable state in the URL hash: #a=..,..&b=..,..&d=12345&h=17,21&m=s&v=gain&s=rb&sel=123
function writeHash() {
  const p = new URLSearchParams({ a: S.a.join(','), d: [...S.dows].sort().join(''), h: S.h.join(','), m: S.metric, v: S.mode, s: S.scope });
  if (S.b) p.set('b', S.b.join(',')); if (S.inc) p.set('inc', '1'); if (S.sel != null) p.set('sel', S.sel);
  p.set('w', S.view); p.set('r', S.rank); p.set('mt', S.metro ? 1 : 0); p.set('tr', S.traffic ? 1 : 0); if (S.area) p.set('area', S.area); p.set('c', S.cmp);
  history.replaceState(null, '', location.pathname + location.search + '#' + p);
}
function readHash() {
  const p = new URLSearchParams(location.hash.slice(1)); if (!p.get('a')) return false;
  S.a = p.get('a').split(','); S.b = p.get('b') ? p.get('b').split(',') : null;
  if (p.get('d')) S.dows = new Set([...p.get('d')].map(Number));
  if (p.get('h')) S.h = p.get('h').split(',').map(Number);
  S.rank = p.get('r') === 's' ? 's' : 't';
  if (p.has('mt')) S.metro = p.get('mt') === '1';
  if (p.has('tr')) S.traffic = p.get('tr') === '1';
  S.metric = p.get('m') || S.metric; S.scope = p.get('s') || S.scope; S.inc = p.get('inc') === '1';
  if (p.get('sel')) S.sel = +p.get('sel');
  if (p.get('w')) S.view = p.get('w');
  if (p.get('c')) S.cmp = p.get('c');
  if (p.get('area')) S.area = p.get('area');
  return true;
}

// ---------------------------------------------------------------- boot
(async function boot() {
  try {
    busy('loading manifest');
    // test page reads the full-history build (2014-06-23 on); live reads the 2017+ build. Falls back to the live one.
    let mr = location.pathname.includes('/rb-parking/test') ? await fetch(DATA + 'manifest-test.json', { cache: 'no-cache' }) : null;
    if (!mr || !mr.ok) mr = await fetch(DATA + 'manifest.json', { cache: 'no-cache' });
    if (!mr.ok) throw new Error(mr.status === 404 ? 'No data published yet. The first build is still running; check back after it finishes.' : `Data manifest failed (HTTP ${mr.status}).`);
    M = await mr.json();
    if (!M.sensor) { $$('#metric button').filter(b => b.dataset.m === 'n' || b.dataset.m === 'c').forEach(b => b.remove()); if (S.metric === 'n' || S.metric === 'c') S.metric = 's'; }
    const fx = (id, on, txt) => { const e = $(id); if (!e) return; if (!on) e.remove(); else if (txt) e.querySelector('.dyn').textContent = txt; };
    fx('#methsen', M.sensor, M.sensor ? ` Sensor data on this site: ${M.sensor.first} to ${M.sensor.through}, ${M.sensor.blocks} blocks. ${sensorGap()}` : '');
    const J = M.adjusted;
    fx('#methadj', J, J ? ` Totals for ${J.from} to ${J.to}: ${J.a_rows_changed.toLocaleString()} of ${J.a_rows.toLocaleString()} app sessions re-timed, taking paid app time from ${Math.round(J.a_min_before / 60).toLocaleString()} to ${Math.round(J.a_min_after / 60).toLocaleString()} hours; ${(J.a_rows - J.a_rows_priced).toLocaleString()} sessions sit where the app price was not clear and stay as recorded; ${J.b_free_dropped.toLocaleString()} fee-only sessions dropped and $${Math.round(J.b_fee_cents / 100).toLocaleString()} of app fees removed.` : '');
    $$('.y0').forEach(e => e.textContent = M.first_day.slice(0, 4));
    $('#meta').textContent = `data through ${M.data_through} · ${M.counts.blocks} blocks · built ${M.built.slice(0, 10)}`;
    const gj = async k => M.files[k] ? (await fetch(DATA + M.files[k])).json() : null;
    [AREAS, COUNTY, METRO_PTS, TRAFFIC] = await Promise.all([gj('areas.geo.json'), gj('county.geo.json'), gj('metro_stations.geo.json'), gj('traffic.geo.json')]);
    const bl = await gj('blocks_lines.geo.json');
    if (bl) for (const f of bl.features) LINES.set(f.id ?? f.properties.id, f.geometry);
    const mapReady = initMap();
    busy('starting DuckDB');
    await initDuck();
    busy('loading tables');
    await Promise.all([table('blocks', 'blocks.parquet'), table('dq', 'day_quality.parquet'), table('md', 'month_days.parquet'),
      table('bm', 'block_month.parquet'), table('rh', 'rate_hist.parquet'), M.files['metro.parquet'] ? table('metro', 'metro.parquet') : null]);
    for (const b of await q(`select block_id, block_nbr, street, side, area, rb, lat, lon, spaces, rate, max_hours, restriction,
        strftime(first_d, '%Y-%m-%d') first_d, strftime(last_d, '%Y-%m-%d') last_d from blocks`)) {
      const t = s => (s || '').toLowerCase().replace(/\b\w/g, c => c.toUpperCase());
      b.name = `${b.block_nbr} ${t(b.street)}` + (b.side ? ` (${t(b.side)} side)` : '');
      BLOCKS[b.block_id] = b;
    }
    await mapReady;
    wire();
    const fromHash = readHash();
    if (fromHash) { clampRanges(); syncControls(); await run(); if (S.sel != null) openDrawer(S.sel, true); }
    else { press('#presets button', b => b.dataset.p === 'last13'); preset('last13'); }
    if (S.sel == null && !S.area) homeView();             // open on the RB corridor unless the link points at a block or sub-area
  } catch (e) {
    console.error(e);
    busy('error');
    $('#left').insertAdjacentHTML('afterbegin', `<div class="err">${esc(e.message || e)}</div>`);
  }
})();

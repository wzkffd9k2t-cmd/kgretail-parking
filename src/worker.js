/**
 * kgretail-parking: public RB Corridor Parking Explorer.
 * Route kgretail.com/rb-parking* (a route beats the kgretail-landing Custom Domain on the same hostname).
 *
 *   /rb-parking/data/*   R2 serve/      Parquet + JSON data (HEAD + Range for DuckDB-Wasm)
 *   /rb-parking/test/*   R2 app-test/   test site, published by .github/workflows/site-test.yml on every push to site/test/
 *   /rb-parking/*        R2 app/        live site, copied from app-test/ by .github/workflows/site-promote.yml;
 *                                       falls back to ./public (the bundled copy) until the first promote
 * So after this Worker is deployed once, site changes ship from GitHub without another wrangler deploy.
 */
import { parkingData } from './parking_data.js';

const BASE = '/rb-parking/';
const SEC = {
  'X-Content-Type-Options': 'nosniff',
  'Referrer-Policy': 'strict-origin-when-cross-origin',
  'X-Frame-Options': 'SAMEORIGIN'
};
const TYPES = { html: 'text/html; charset=utf-8', js: 'text/javascript; charset=utf-8', css: 'text/css; charset=utf-8',
  json: 'application/json', svg: 'image/svg+xml', png: 'image/png', ico: 'image/x-icon', txt: 'text/plain; charset=utf-8' };

export default {
  async fetch(req, env) {
    const url = new URL(req.url);
    const p = url.pathname;
    if (!p.startsWith('/rb-parking')) return new Response('not found', { status: 404 });
    if (p.startsWith(BASE + 'data/')) return parkingData(req, env, url, BASE + 'data/');
    if (p === '/rb-parking' || p === '/rb-parking/test') return Response.redirect(url.origin + p + '/' + url.search, 307);
    if (req.method !== 'GET' && req.method !== 'HEAD') return new Response('method', { status: 405 });

    const test = p.startsWith(BASE + 'test/');
    const rel = p.slice((test ? BASE + 'test/' : BASE).length) || 'index.html';
    const fromR2 = await site(env, (test ? 'app-test/' : 'app/') + (rel.endsWith('/') ? rel + 'index.html' : rel), req.method, test);
    if (fromR2) return fromR2;
    if (test) return new Response('Test site not published yet.', { status: 404, headers: SEC });

    const res = await env.ASSETS.fetch(req);            // bundled copy in ./public/rb-parking
    const out = new Response(res.body, res);
    for (const [k, v] of Object.entries(SEC)) out.headers.set(k, v);
    if ((out.headers.get('Content-Type') || '').includes('text/html')) out.headers.set('Cache-Control', 'no-cache');
    return out;
  }
};

async function site(env, key, method, test) {
  if (!env.PARKING || key.includes('..')) return null;
  const obj = method === 'HEAD' ? await env.PARKING.head(key) : await env.PARKING.get(key);
  if (!obj) return null;
  const ext = (key.split('.').pop() || '').toLowerCase();
  const h = { ...SEC, 'Content-Type': TYPES[ext] || 'application/octet-stream', 'Cache-Control': 'no-cache', ETag: obj.httpEtag };
  if (test) h['X-Robots-Tag'] = 'noindex, nofollow';
  return new Response(method === 'HEAD' ? null : obj.body, { status: 200, headers: h });
}

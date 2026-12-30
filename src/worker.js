/**
 * kgretail-parking: public Arlington Parking Meter Explorer.
 * Routes kgretail.com/arlington-parking* and kgretail.com/rb-parking* (a route beats the kgretail-landing Custom Domain
 * on the same hostname).
 *
 *   /arlington-parking/*       R2 app/        live site, copied from app-test/ by .github/workflows/site-promote.yml;
 *                                             falls back to ./public (the bundled copy) until the first promote
 *   /arlington-parking/data/*  R2 serve/      Parquet + JSON data (HEAD + Range for DuckDB-Wasm)
 *
 * The site was at /rb-parking/ until Dec 30 2026. That path still answers:
 *   /rb-parking/*              301 to the same page under /arlington-parking/ (browsers carry the #view over)
 *   /rb-parking/data/*         same data, not redirected: published builds of app.js read it from here
 *   /rb-parking/test/*         R2 app-test/   test site, published by .github/workflows/site-test.yml. It stays here
 *                                             because app.js recognizes the test page by this path.
 * So after this Worker is deployed once, site changes ship from GitHub without another wrangler deploy.
 */
import { parkingData } from './parking_data.js';

const BASE = '/arlington-parking/';
const OLD = '/rb-parking/';
const TEST = OLD + 'test/';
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
    const go = (path, status) => Response.redirect(url.origin + path + url.search, status);
    for (const b of [BASE, OLD]) if (p.startsWith(b + 'data/')) return parkingData(req, env, url, b + 'data/');
    if (p === BASE.slice(0, -1)) return go(BASE, 307);
    if (p === TEST.slice(0, -1)) return go(TEST, 307);
    if (p === BASE + 'test' || p.startsWith(BASE + 'test/')) return go(TEST + p.slice((BASE + 'test/').length), 307);
    const test = p.startsWith(TEST);
    if (p === OLD.slice(0, -1)) return go(BASE, 301);
    if (p.startsWith(OLD) && !test) return go(BASE + p.slice(OLD.length), 301);
    if (!test && !p.startsWith(BASE)) return new Response('not found', { status: 404 });
    if (req.method !== 'GET' && req.method !== 'HEAD') return new Response('method', { status: 405 });

    const rel = p.slice((test ? TEST : BASE).length) || 'index.html';
    const fromR2 = await site(env, (test ? 'app-test/' : 'app/') + (rel.endsWith('/') ? rel + 'index.html' : rel), req.method, test);
    if (fromR2) return fromR2;
    if (test) return new Response('Test site not published yet.', { status: 404, headers: SEC });

    const res = await env.ASSETS.fetch(req);            // bundled copy in ./public/arlington-parking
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

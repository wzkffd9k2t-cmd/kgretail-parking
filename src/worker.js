/**
 * kgretail-parking: public RB Corridor Parking Explorer at kgretail.com/rb-parking/.
 * Route kgretail.com/rb-parking* (a route beats the kgretail-landing Custom Domain on the same hostname,
 * so the landing page Worker is not touched). Static app in ./public/rb-parking, data from R2 bucket kgretail-parking.
 */
import { parkingData } from './parking_data.js';

const BASE = '/rb-parking/';
const SEC = {
  'X-Content-Type-Options': 'nosniff',
  'Referrer-Policy': 'strict-origin-when-cross-origin',
  'X-Frame-Options': 'SAMEORIGIN'
};

export default {
  async fetch(req, env) {
    const url = new URL(req.url);
    if (!url.pathname.startsWith('/rb-parking')) return new Response('not found', { status: 404 });
    if (url.pathname.startsWith(BASE + 'data/')) return parkingData(req, env, url, BASE + 'data/');
    const res = await env.ASSETS.fetch(req);          // /rb-parking -> 307 /rb-parking/ via auto-trailing-slash
    const out = new Response(res.body, res);
    for (const [k, v] of Object.entries(SEC)) out.headers.set(k, v);
    if ((out.headers.get('Content-Type') || '').includes('text/html')) out.headers.set('Cache-Control', 'public, max-age=300');
    return out;
  }
};

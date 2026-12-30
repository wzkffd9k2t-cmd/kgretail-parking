/**
 * /arlington-parking/data/* (and /rb-parking/data/*) -> R2 bucket (binding PARKING), key prefix serve/. Public, same origin as the app, so no CORS.
 *
 * DuckDB-Wasm reads Parquet with HTTP Range requests (footer first, then only the row groups/columns a query needs),
 * so this handler must answer HEAD with Content-Length + Accept-Ranges and GET Range with 206 + Content-Range.
 */
export async function parkingData(req, env, url, prefix) {
  if (!env.PARKING) return new Response('R2 binding PARKING missing', { status: 503 });
  const rel = decodeURIComponent(url.pathname.slice(prefix.length));
  if (!rel || rel.includes('..') || rel.startsWith('/')) return new Response('bad path', { status: 400 });
  const key = 'serve/' + rel;
  const isManifest = rel === 'manifest.json';
  const cache = isManifest ? 'public, max-age=300' : 'public, max-age=31536000, immutable';
  const base = {
    'Accept-Ranges': 'bytes',
    'Cache-Control': cache,
    'Content-Type': rel.endsWith('.json') ? 'application/json' : 'application/vnd.apache.parquet',
    'X-Content-Type-Options': 'nosniff'
  };

  if (req.method === 'HEAD') {
    const h = await env.PARKING.head(key);
    if (!h) return new Response(null, { status: 404 });
    return new Response(null, { status: 200, headers: { ...base, 'Content-Length': String(h.size), ETag: h.httpEtag } });
  }
  if (req.method !== 'GET') return new Response('method', { status: 405 });

  const rh = req.headers.get('Range');
  let range;
  if (rh) {
    const m = /^bytes=(\d*)-(\d*)$/.exec(rh.trim());
    if (!m || (m[1] === '' && m[2] === '')) return new Response('bad range', { status: 416 });
    if (m[1] === '') range = { suffix: Number(m[2]) };
    else if (m[2] === '') range = { offset: Number(m[1]) };
    else range = { offset: Number(m[1]), length: Number(m[2]) - Number(m[1]) + 1 };
  }
  let obj;
  try { obj = await env.PARKING.get(key, range ? { range } : {}); }
  catch (e) { return new Response('range not satisfiable', { status: 416 }); }
  if (!obj) return new Response('not found', { status: 404 });
  const h = { ...base, ETag: obj.httpEtag };
  if (!range) return new Response(obj.body, { status: 200, headers: { ...h, 'Content-Length': String(obj.size) } });
  const size = obj.size;
  const off = range.suffix != null ? Math.max(0, size - range.suffix) : range.offset;
  const end = range.length != null ? Math.min(size, off + range.length) : size;   // exclusive
  if (off >= size) return new Response(null, { status: 416, headers: { 'Content-Range': `bytes */${size}` } });
  return new Response(obj.body, {
    status: 206,
    headers: { ...h, 'Content-Length': String(end - off), 'Content-Range': `bytes ${off}-${end - 1}/${size}` }
  });
}

// Small HTTP helpers: JSON server with correlation ids, RED metrics, one error format, and a client.
const http = require('node:http');
const crypto = require('node:crypto');
const { redis } = require('./redis');
const log = require('./log');
class HttpError extends Error { constructor(status, code, message, extra) { super(message); this.status = status; this.code = code; this.extra = extra; } }
const minute = () => Math.floor(Date.now() / 60000);
const red = (service, route, status, ms) => {
  const k = `obs:red:${service}:${minute()}`;
  redis.multi().hincrby(k, `${route}|req`, 1).hincrby(k, `${route}|err`, status >= 500 ? 1 : 0).hincrby(k, `${route}|${status}`, 1)
    .hincrby(k, `${route}|ms_total`, Math.round(ms)).hincrby(k, `${route}|slow`, ms > 500 ? 1 : 0).expire(k, 86400).exec().catch(() => null);
};
const serve = (port, routes) => http.createServer(async (req, res) => {
  const started = performance.now();
  const cid = req.headers['x-correlation-id'] || crypto.randomUUID();
  const url = new URL(req.url, 'http://x');
  let raw = ''; for await (const chunk of req) { raw += chunk; if (raw.length > 100000) break; }
  let match = null;
  for (const [key, fn] of Object.entries(routes)) {
    const [method, pattern] = key.split(' ');
    if (method !== req.method) continue;
    const m = url.pathname.match(new RegExp(`^${pattern.replace(/:(\w+)/g, '(?<$1>[^/]+)')}$`));
    if (m) { match = { fn, params: m.groups || {}, pattern }; break; }
  }
  let status = 200; let body;
  try {
    if (!match) throw new HttpError(404, 'NOT_FOUND', 'No such route');
    let json = {}; if (raw) { try { json = JSON.parse(raw); } catch { throw new HttpError(400, 'BAD_JSON', 'Body is not JSON'); } }
    const out = await match.fn({ req, params: match.params, query: Object.fromEntries(url.searchParams), body: json, raw, cid, headers: req.headers });
    if (out && out.__raw) { res.writeHead(out.status || 200, { 'content-type': out.type }); res.end(out.__raw); red(process.env.SERVICE, match.pattern, out.status || 200, performance.now() - started); return; }
    status = out?.__status || 200; body = out?.__body ?? out;
  } catch (e) {
    if (e instanceof HttpError) { status = e.status; body = { error: { code: e.code, message: e.message, ...(e.extra || {}) } }; }
    else if (e?.name === 'ZodError') { status = 400; body = { error: { code: 'VALIDATION', message: 'Invalid input', details: e.issues.map((i) => `${i.path.join('.')}: ${i.message}`) } }; }
    else { status = 500; body = { error: { code: 'INTERNAL', message: 'Something went wrong' } }; log.error('unhandled', { err: e.message, correlation_id: cid }); }
  }
  res.writeHead(status, { 'content-type': 'application/json', 'x-correlation-id': cid, ...(body?.error?.retry_after ? { 'retry-after': String(body.error.retry_after) } : {}) });
  res.end(JSON.stringify(body ?? {}));
  const ms = performance.now() - started;
  red(process.env.SERVICE, match?.pattern || 'unmatched', status, ms);
  if (status >= 500 || ms > 1000) log.warn('request', { route: match?.pattern, status, ms: Math.round(ms), correlation_id: cid });
}).listen(port);
// Service-to-service call with a timeout, the caller's correlation id and the internal token.
const call = async (base, method, path, body, cid, timeoutMs = 3000) => {
  const r = await fetch(base + path, { method, headers: { 'content-type': 'application/json', 'x-correlation-id': cid || crypto.randomUUID(), 'x-internal-token': process.env.INTERNAL_TOKEN }, body: body ? JSON.stringify(body) : undefined, signal: AbortSignal.timeout(timeoutMs) });
  const json = await r.json().catch(() => ({}));
  return { status: r.status, body: json };
};
const internalOnly = (headers) => { if (headers['x-internal-token'] !== process.env.INTERNAL_TOKEN) throw new HttpError(401, 'INTERNAL_ONLY', 'Service-to-service only'); };
module.exports = { serve, call, HttpError, internalOnly };

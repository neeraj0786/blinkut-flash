// Mock payment provider: answers fast, then sends a signed webhook after 1 to 4 s. Some payments fail
// and some webhooks are delivered twice, like real providers. Retries on 5xx.
process.env.SERVICE = 'payments';
const crypto = require('node:crypto');
const { serve, internalOnly } = require('../lib/http');
const log = require('../lib/log');
const SECRET = process.env.PAYMENT_WEBHOOK_SECRET;
const FAIL = Number(process.env.PAYMENT_FAIL_RATE ?? 0.1);
const DUP = Number(process.env.PAYMENT_DUP_RATE ?? 0.05);
const HOOK = process.env.WEBHOOK_URL || 'http://localhost:8080/api/payments/webhook';
const sign = (raw) => { const t = Math.floor(Date.now() / 1000); return `t=${t},v1=${crypto.createHmac('sha256', SECRET).update(`${t}.${raw}`).digest('hex')}`; };
const deliver = async (raw, attempt = 1) => {
  try {
    const r = await fetch(HOOK, { method: 'POST', headers: { 'content-type': 'application/json', 'x-signature': sign(raw) }, body: raw, signal: AbortSignal.timeout(5000) });
    if (r.status >= 500 && attempt < 5) setTimeout(() => deliver(raw, attempt + 1), 1000 * 2 ** attempt);
  } catch (e) { if (attempt < 5) setTimeout(() => deliver(raw, attempt + 1), 1000 * 2 ** attempt); else log.error('webhook gave up', { err: e.message }); }
};
serve(Number(process.env.PORT || 4104), {
  'POST /internal/charge': ({ body, headers }) => {
    internalOnly(headers);
    const id = `pay_${crypto.randomBytes(8).toString('hex')}`;
    const failed = Math.random() < FAIL;
    const raw = JSON.stringify({ id: `evt_${crypto.randomBytes(8).toString('hex')}`, type: failed ? 'payment.failed' : 'payment.succeeded', data: { order_id: body.order_id, payment_id: id, amount: body.amount } });
    setTimeout(() => { deliver(raw); if (Math.random() < DUP) setTimeout(() => deliver(raw), 500); }, 1000 + Math.random() * 3000);
    return { __status: 201, __body: { payment_id: id, status: 'processing' } };
  },
  'GET /health': () => ({ ok: true }),
});
log.info('payments up');

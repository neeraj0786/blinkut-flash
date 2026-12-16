// Ops: RED metrics from Redis per service and minute, log search, and an AI copilot (Bedrock tool use)
// that answers questions like "why did checkout errors spike at 20:03?" from those two tools only.
const { BedrockRuntimeClient, ConverseCommand } = require('@aws-sdk/client-bedrock-runtime');
const { redis } = require('../lib/redis');
const SERVICES = ['gateway', 'inventory', 'catalog', 'checkout', 'payments'];
const client = new BedrockRuntimeClient({ region: process.env.AWS_REGION || 'ap-south-1' });
const MODEL = process.env.OPS_MODEL_ID || 'apac.amazon.nova-lite-v1:0';
const metrics = async (minutes = 30, service) => {
  const now = Math.floor(Date.now() / 60000); const out = [];
  for (const s of service ? [service] : SERVICES) for (let m = now - minutes + 1; m <= now; m++) {
    const h = await redis.hgetall(`obs:red:${s}:${m}`);
    const routes = {};
    for (const [k, v] of Object.entries(h)) { const [route, f] = k.split('|'); (routes[route] ??= {})[f] = Number(v); }
    for (const [route, r] of Object.entries(routes)) out.push({ service: s, minute: new Date(m * 60000).toISOString().slice(0, 16), route, requests: r.req || 0, errors_5xx: r.err || 0, avg_ms: r.req ? Math.round(r.ms_total / r.req) : 0, slow_over_500ms: r.slow || 0, status_409: r['409'] || 0, status_429: r['429'] || 0, status_503: r['503'] || 0 });
  }
  return { minutes, rows: out };
};
const searchLogs = async ({ level, service, contains, from, to, limit = 40 }) => {
  const start = from ? String(Date.parse(from)) : '-'; const end = to ? String(Date.parse(to)) : '+';
  const rows = await redis.xrevrange('obs:logs', end, start, 'COUNT', 3000);
  return rows.map(([, f]) => JSON.parse(f[1])).filter((l) => (!level || l.level === level) && (!service || l.service === service) && (!contains || JSON.stringify(l).includes(contains))).slice(0, limit);
};
const TOOLS = [
  { toolSpec: { name: 'query_metrics', description: 'RED metrics per service, route and minute (UTC): requests, 5xx errors, average latency, slow requests, 409/429/503 counts', inputSchema: { json: { type: 'object', properties: { minutes: { type: 'integer' }, service: { type: 'string', enum: SERVICES } } } } } },
  { toolSpec: { name: 'search_logs', description: 'Structured logs (newest first) with correlation ids; filter by level, service, text, time range (ISO, UTC)', inputSchema: { json: { type: 'object', properties: { level: { type: 'string', enum: ['info', 'warn', 'error'] }, service: { type: 'string' }, contains: { type: 'string' }, from: { type: 'string' }, to: { type: 'string' }, limit: { type: 'integer' } } } } } },
];
const ask = async (question) => {
  const system = [{ text: `You are the Blinkut ops copilot. Times are UTC unless the user says IST (UTC+5:30); now is ${new Date().toISOString()}. Use the tools, quote the numbers and correlation ids you saw, and name the likely cause and the next check. If the data does not show it, say so. Never invent numbers.` }];
  const messages = [{ role: 'user', content: [{ text: question.slice(0, 600) }] }];
  const used = [];
  for (let i = 0; i < 5; i++) {
    const out = await client.send(new ConverseCommand({ modelId: MODEL, system, messages, toolConfig: { tools: TOOLS }, inferenceConfig: { maxTokens: 600, temperature: 0 } }));
    const msg = out.output.message; messages.push(msg);
    const calls = msg.content.filter((b) => b.toolUse);
    if (!calls.length) return { answer: msg.content.map((b) => b.text || '').join('').replace(/<thinking>[\s\S]*?<\/thinking>/g, '').trim(), tools_used: used };
    const results = [];
    for (const { toolUse } of calls) {
      const data = toolUse.name === 'query_metrics' ? await metrics(Math.min(Number(toolUse.input.minutes || 30), 180), toolUse.input.service) : await searchLogs(toolUse.input || {});
      used.push(toolUse.name);
      results.push({ toolResult: { toolUseId: toolUse.toolUseId, content: [{ text: JSON.stringify(data).slice(0, 12000) }] } });
    }
    messages.push({ role: 'user', content: results });
  }
  return { answer: 'I could not finish the analysis; check /dashboard.', tools_used: used };
};
module.exports = { metrics, searchLogs, ask };

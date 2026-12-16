// Structured JSON logs with correlation ids, also kept in a capped Redis stream for the ops copilot.
const { redis } = require('./redis');
const SERVICE = process.env.SERVICE || 'unknown';
const write = (level, msg, fields = {}) => {
  const line = { ts: new Date().toISOString(), level, service: SERVICE, msg, ...fields };
  process.stdout.write(`${JSON.stringify(line)}\n`);
  redis.xadd('obs:logs', 'MAXLEN', '~', 100000, '*', 'j', JSON.stringify(line)).catch(() => null);
};
module.exports = { info: (m, f) => write('info', m, f), warn: (m, f) => write('warn', m, f), error: (m, f) => write('error', m, f) };

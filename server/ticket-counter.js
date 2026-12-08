'use strict';

// Redis executes this script atomically across all application instances.
const RESERVE_SCRIPT = `local current = tonumber(redis.call('GET', KEYS[1]) or '0')
local floor = tonumber(ARGV[1])
if current < floor then redis.call('SET', KEYS[1], floor) end
return redis.call('INCR', KEYS[1])`;

async function reserveTicket(floor, options = {}) {
  const url = options.url || process.env.KV_REST_API_URL;
  const token = options.token || process.env.KV_REST_API_TOKEN;
  const key = options.key || process.env.TICKET_COUNTER_KEY || 'mayaguez:photoapp:ticket-counter:v1';
  const request = options.fetch || globalThis.fetch;
  if (!url || !token || !Number.isSafeInteger(floor) || floor < 0) throw new Error('ticket_counter_unavailable');
  try {
    const response = await request(url, {
      method: 'POST',
      headers: { authorization: `Bearer ${token}`, 'content-type': 'application/json' },
      body: JSON.stringify(['EVAL', RESERVE_SCRIPT, '1', key, String(floor)]),
      signal: AbortSignal.timeout(5000),
    });
    if (!response.ok) throw new Error('counter request failed');
    const data = await response.json();
    const value = Number(data.result);
    if (data.error || !Number.isSafeInteger(value) || value <= floor) throw new Error('invalid counter response');
    return value;
  } catch (_) {
    throw new Error('ticket_counter_unavailable');
  }
}
module.exports = { reserveTicket };

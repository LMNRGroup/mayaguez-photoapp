'use strict';

const KEY = 'mayaguez:photoapp:gallery-devices:v1';
const SAVE_SCRIPT = `local expired = redis.call('ZRANGEBYSCORE', KEYS[2], '-inf', ARGV[4], 'LIMIT', 0, 100)
for _, id in ipairs(expired) do redis.call('HDEL', KEYS[1], id); redis.call('ZREM', KEYS[2], id) end
redis.call('HSET', KEYS[1], ARGV[1], ARGV[2]); redis.call('ZADD', KEYS[2], ARGV[3], ARGV[1])
redis.call('EXPIRE', KEYS[1], 172800); redis.call('EXPIRE', KEYS[2], 172800); return 1`;

function createLiveDeviceStore(options = {}) {
  const url = options.url || process.env.KV_REST_API_URL;
  const token = options.token || process.env.KV_REST_API_TOKEN;
  const request = options.fetch || globalThis.fetch;
  async function command(parts) {
    if (!url || !token) throw new Error('device_store_unavailable');
    const response = await request(url, {
      method: 'POST', headers: { authorization: `Bearer ${token}`, 'content-type': 'application/json' },
      body: JSON.stringify(parts), signal: AbortSignal.timeout(5000),
    });
    if (!response.ok) throw new Error('device_store_unavailable');
    const data = await response.json();
    if (data.error) throw new Error('device_store_unavailable');
    return data.result;
  }
  return {
    configured: Boolean(url && token),
    async save(device) {
      const now = Date.now();
      await command(['EVAL', SAVE_SCRIPT, '2', KEY, `${KEY}:seen`, device.deviceId, JSON.stringify(device), String(now), String(now - 86400000)]);
    },
    async list() {
      const data = await command(['HGETALL', KEY]);
      const values = Array.isArray(data) ? data.filter((_, index) => index % 2 === 1) : Object.values(data || {});
      return values.flatMap(value => { try { const device = typeof value === 'string' ? JSON.parse(value) : value; return device && typeof device === 'object' ? [device] : []; } catch { return []; } });
    },
  };
}
module.exports = { createLiveDeviceStore };

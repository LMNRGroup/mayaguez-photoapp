'use strict';
const test = require('node:test');
const assert = require('node:assert/strict');
const { createLiveDeviceStore } = require('./live-device-store');

test('devices written by one instance are visible to another', async () => {
  const shared = new Map();
  const fetch = async (_url, options) => {
    const args = JSON.parse(options.body);
    if (args[0] === 'EVAL') { shared.set(args[5], args[6]); return { ok: true, json: async () => ({ result: 1 }) }; }
    if (args[0] === 'HGETALL') return { ok: true, json: async () => ({ result: [...shared].flat() }) };
    throw new Error('unexpected command');
  };
  const first = createLiveDeviceStore({ url: 'https://staging.invalid', token: 'test', fetch });
  const second = createLiveDeviceStore({ url: 'https://staging.invalid', token: 'test', fetch });
  const device = { deviceId: 'test-screen', lastSeenAt: '2026-01-01T00:00:00.000Z', status: {} };
  await first.save(device);
  assert.deepEqual(await second.list(), [device]);
});

test('storage errors are surfaced instead of reporting zero devices', async () => {
  const store = createLiveDeviceStore({ url: 'https://staging.invalid', token: 'test', fetch: async () => ({ ok: false }) });
  await assert.rejects(store.list(), /device_store_unavailable/);
});

'use strict';
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const vm = require('node:vm');
const path = require('node:path');

const html = fs.readFileSync(path.join(__dirname, '..', 'gallery.html'), 'utf8');
const script = html.match(/<script>\s*\/\/ Presence is independent[\s\S]*?<\/script>/)?.[0].replace(/^<script>/, '').replace(/<\/script>$/, '');
function run(search) {
  const requests = [], intervals = [], storage = new Map();
  const context = { location: { search }, URLSearchParams, Date, Math, JSON,
    localStorage: { getItem: key => storage.get(key), setItem: (key, value) => storage.set(key, value) },
    navigator: { userAgent: 'test' }, screen: { width: 320, height: 568 },
    fetch: (url, options) => { requests.push({ url, options }); return Promise.resolve({ ok: true }); },
    setInterval: (fn, ms) => intervals.push({ fn, ms }),
  };
  vm.runInNewContext(script, context);
  return { requests, intervals };
}
test('gallery sends an independent low-frequency heartbeat', () => {
  const { requests, intervals } = run('');
  assert.equal(requests.length, 1);
  assert.match(requests[0].url, /\/api\/device-heartbeat$/);
  assert.equal(JSON.parse(requests[0].options.body).status.deviceName, 'Gallery screen');
  assert.equal(intervals[0].ms, 60000);
  intervals[0].fn();
  assert.equal(requests.length, 2);
});
test('admin gallery preview does not count as a device', () => {
  const { requests, intervals } = run('?preview=1');
  assert.equal(requests.length, 0);
  assert.equal(intervals.length, 0);
});

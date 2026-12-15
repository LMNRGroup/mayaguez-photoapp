'use strict';
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const vm = require('node:vm');
const path = require('node:path');

test('pending-photo response includes the existing Drive creation timestamp', async () => {
  const source = fs.readFileSync(path.join(__dirname, 'index.js'), 'utf8');
  const next = source.slice(source.indexOf('async function getNextPendingPhoto()'), source.indexOf('// NEW: count pending photos'));
  const route = source.slice(source.indexOf("app.get('/admin/next-photo'"), source.indexOf('// Serve the actual image bytes'));
  let handler, fields;
  const createdTime = '2026-01-01T12:00:00.000Z';
  const context = {
    drive: { files: { list: async input => { fields = input.fields; return { data: { files: [{ id: 'test', name: 'T001-test', createdTime }] } }; } } },
    PENDING_FOLDER_ID: 'isolated', countPendingPhotos: async () => 1, appEnabled: true,
    extractTicketNumber: () => 1, ensureAdminAuth: () => {}, app: { get: (_path, _auth, fn) => { handler = fn; } }, console,
  };
  vm.runInNewContext(next + '\n' + route, context);
  let result;
  await handler({}, { json: value => { result = value; } });
  assert.match(fields, /createdTime/);
  assert.equal(result.createdTime, createdTime);
  assert.equal(result.fileId, 'test');
});

test('the approval label updates for each timestamp and hides when unavailable', () => {
  const source = fs.readFileSync(path.join(__dirname, '..', 'admin.html'), 'utf8');
  const start = source.indexOf('    function renderPendingPhotoAge()');
  const end = source.indexOf('    setInterval(renderPendingPhotoAge', start);
  const label = { hidden: true, textContent: '' };
  const context = { pendingPhotoAge: label, currentFileId: 'first', pendingPhotoCreatedAt: new Date(Date.now() - 5 * 60000).toISOString(), Date, Number, Math };
  vm.runInNewContext(source.slice(start, end), context);
  context.renderPendingPhotoAge();
  assert.equal(label.textContent, 'Uploaded 5 minutes ago');
  context.pendingPhotoCreatedAt = new Date(Date.now() - 2 * 3600000).toISOString();
  context.renderPendingPhotoAge();
  assert.equal(label.textContent, 'Uploaded 2 hours ago');
  context.currentFileId = null;
  context.renderPendingPhotoAge();
  assert.equal(label.hidden, true);
});

test('approval age switches formats at the requested boundaries', () => {
  const source = fs.readFileSync(path.join(__dirname, '..', 'admin.html'), 'utf8');
  const start = source.indexOf('    function renderPendingPhotoAge()');
  const end = source.indexOf('    setInterval(renderPendingPhotoAge', start);
  const now = Date.parse('2026-01-04T12:00:00.000Z');
  class FixedDate extends Date { static now() { return now; } }
  const label = { hidden: true, textContent: '' };
  const context = { pendingPhotoAge: label, currentFileId: 'test', pendingPhotoCreatedAt: '', Date: FixedDate, Number, Math };
  vm.runInNewContext(source.slice(start, end), context);
  for (const [minutes, expected] of [[0, 'Just Now'], [1, '1 minute ago'], [59, '59 minutes ago'], [60, '1 hour and 0 minutes ago'], [61, '1 hour and 1 minute ago'], [119, '1 hour and 59 minutes ago'], [120, '2 hours ago'], [2879, '47 hours ago'], [2880, '2 days ago']]) {
    context.pendingPhotoCreatedAt = new Date(now - minutes * 60000).toISOString();
    context.renderPendingPhotoAge();
    assert.equal(label.textContent, `Uploaded ${expected}`);
  }
});

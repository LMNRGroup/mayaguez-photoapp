'use strict';
const test = require('node:test');
const assert = require('node:assert/strict');
const { reserveTicket } = require('./ticket-counter');

test('reserves above the existing Drive maximum using one Redis script', async () => {
  let command;
  const value = await reserveTicket(218, {url:'https://example.invalid',token:'test',key:'test:counter',fetch:async (_url, opts) => { command = JSON.parse(opts.body); return {ok:true,json:async()=>({result:219})}; }});
  assert.equal(value, 219);
  assert.equal(command[0], 'EVAL');
  assert.equal(command[3], 'test:counter');
  assert.equal(command[4], '218');
});

test('fails closed on counter errors or invalid responses', async () => {
  for (const response of [{ok:false}, {ok:true,json:async()=>({error:'unavailable'})}, {ok:true,json:async()=>({result:10})}]) {
    await assert.rejects(reserveTicket(10, {url:'https://example.invalid',token:'test',fetch:async()=>response}), /ticket_counter_unavailable/);
  }
  await assert.rejects(reserveTicket(-1, {url:'https://example.invalid',token:'test'}), /ticket_counter_unavailable/);
});

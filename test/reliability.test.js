import test from 'node:test';
import assert from 'node:assert/strict';
import { freshSnapshot, rotatingBatch, createSingleFlight, deliverOnce, fetchJson, mapLimit } from '../lib/reliability.js';

const now = Date.parse('2026-12-10T02:00:00Z');
test('quotes reject missing, stale, future, and previous-session timestamps', () => {
  for (const timestamp of [undefined, null, 0, (now - 181000) / 1000, (now + 31000) / 1000, (now - 86400000) / 1000]) {
    assert.equal(freshSnapshot({ timestamp }, now), false);
  }
  assert.equal(freshSnapshot({ timestamp: (now - 60000) / 1000 }, now), true);
  const midnight = Date.parse('2026-12-10T16:00:01Z');
  assert.equal(freshSnapshot({ timestamp: (midnight - 2000) / 1000 }, midnight), false);
});

test('rotating collection covers more than twenty stocks and wraps', () => {
  const stocks = Array.from({ length: 45 }, (_, i) => i);
  let cursor = 0;
  const seen = new Set();
  for (let i = 0; i < 3; i++) {
    const batch = rotatingBatch(stocks, cursor, 20);
    cursor = batch.next;
    batch.items.forEach(x => seen.add(x));
  }
  assert.equal(seen.size, 45);
  assert.deepEqual(rotatingBatch([], 10, 20), { items: [], next: 0 });
});

test('bounded collection preserves order and limits upstream concurrency', async () => {
  let active = 0, peak = 0;
  const values = await mapLimit([1, 2, 3, 4, 5], 2, async x => {
    peak = Math.max(peak, ++active);
    await new Promise(resolve => setTimeout(resolve, 2));
    active--;
    return x * 2;
  });
  assert.equal(peak, 2);
  assert.deepEqual(values, [2, 4, 6, 8, 10]);
});

test('concurrent history requests share a fetch, rejected fetches are retriable', async () => {
  const shared = createSingleFlight();
  let calls = 0;
  const load = async () => { calls++; return [1, 2]; };
  await Promise.all([shared('day', load), shared('day', load)]);
  assert.equal(calls, 1);
  await assert.rejects(shared('failure', () => { throw Error('upstream'); }));
  assert.equal(await shared('failure', () => 'recovered'), 'recovered');
});

function storeHarness() {
  const db = new Map();
  return { db, get: async k => db.get(k), set: async (k, v) => { db.set(k, v); return true; },
    setNx: async (k, v) => { if (db.has(k)) return false; db.set(k, v); return true; },
    release: async (k, v) => { if (db.get(k) === v) db.delete(k); } };
}

test('overlapping workers send once; completed deliveries never resend', async () => {
  const store = storeHarness();
  let sends = 0;
  const args = { ...store, key: 'alert', payload: { text: 'hit' }, now: () => now,
    send: async () => { sends++; await new Promise(r => setTimeout(r, 10)); } };
  const result = await Promise.all([deliverOnce(args), deliverOnce(args)]);
  assert.deepEqual(result.sort(), ['locked', 'sent']);
  assert.equal(await deliverOnce(args), 'sent');
  assert.equal(sends, 1);
});

test('ambiguous timeout reuses original payload and retry key', async () => {
  const store = storeHarness();
  const attempts = [];
  const args = { ...store, key: 'alert', payload: { price: 100 }, now: () => now,
    send: async (body, key) => { attempts.push({ body, key }); if (attempts.length === 1) throw Error('timeout'); } };
  await assert.rejects(deliverOnce(args));
  assert.equal(await deliverOnce({ ...args, payload: { price: 101 } }), 'sent');
  assert.deepEqual(attempts[0], attempts[1]);
});

test('Redis unavailable fails closed; expired uncertain delivery needs review', async () => {
  const store = storeHarness();
  let sends = 0;
  const args = { ...store, key: 'alert', payload: {}, now: () => now, send: async () => { sends++; } };
  assert.equal(await deliverOnce({ ...args, setNx: async () => null }), 'locked');
  store.db.set('alert', JSON.stringify({ status: 'pending', startedAt: now - 23 * 3600000, payload: {} }));
  assert.equal(await deliverOnce(args), 'needs-review');
  assert.equal(sends, 0);
});

test('failure to persist a pending request prevents sending', async () => {
  let sent = false;
  await assert.rejects(deliverOnce({ ...storeHarness(), key: 'alert', payload: {},
    set: async () => false, send: async () => { sent = true; } }));
  assert.equal(sent, false);
});

test('timeout covers response body consumption, not only headers', async () => {
  const original = globalThis.fetch;
  globalThis.fetch = async (_url, { signal }) => ({ ok: true,
    json: () => new Promise((_, reject) => signal.addEventListener('abort', () => reject(Error('aborted')))) });
  try { await assert.rejects(fetchJson('https://test.invalid', {}, 10), /aborted/); }
  finally { globalThis.fetch = original; }
});

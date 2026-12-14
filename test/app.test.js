import test from 'node:test';
import assert from 'node:assert/strict';

// Isolated test process: no production credentials or Redis connections.
process.env.OPENAI_API_KEY = 'test-only';
process.env.LINE_TOKEN = 'test-only';
process.env.LINE_SECRET = 'test-only';
process.env.REDIS_URL = '';
process.env.CRON_SECRET = 'test-cron-secret';
process.env.STOCK_CLOSED_DATES = '2026-12-11';
const { default: app, timestampFromTwseMis, isTaiwanTradingCollectionTime } = await import('../index.js');

test('MIS timestamp preserves seconds and never invents current time', () => {
  assert.equal(timestampFromTwseMis({}), null);
  assert.equal(timestampFromTwseMis({ d: '20261210', t: '10:00:45' }), Date.parse('2026-12-10T02:00:45Z') / 1000);
});
test('collection excludes configured closure days and weekends', () => {
  assert.equal(isTaiwanTradingCollectionTime(Date.parse('2026-12-10T02:00:00Z')), true);
  assert.equal(isTaiwanTradingCollectionTime(Date.parse('2026-12-11T02:00:00Z')), false);
  assert.equal(isTaiwanTradingCollectionTime(Date.parse('2026-12-12T02:00:00Z')), false);
});

function handler(path) {
  const layer = app._router.stack.find(x => x.route?.path === path);
  assert.ok(layer, `route exists: ${path}`);
  return layer.route.stack[0].handle;
}
function response() {
  return { statusCode: 200, status(code) { this.statusCode = code; return this; },
    json(body) { this.body = body; return this; } };
}

for (const path of ['/api/run-reminders', '/api/push-watchlist-news', '/api/update-stocks', '/api/debug/jobs']) {
  test(`${path} rejects unauthenticated access`, async () => {
    const res = response();
    await handler(path)({ headers: {}, query: {} }, res);
    assert.equal(res.statusCode, 401);
  });
}
test('scheduled work fails closed when Redis cannot provide a lock', async () => {
  const res = response();
  await handler('/api/run-reminders')({ headers: { authorization: 'Bearer test-cron-secret' }, query: {} }, res);
  assert.equal(res.statusCode, 503);
  assert.equal(res.body.error, 'redis-unavailable');
});
test('health inspection shows missing executions as unknown, not successful', async () => {
  const res = response();
  await handler('/api/debug/jobs')({ headers: { authorization: 'Bearer test-cron-secret' }, query: {} }, res);
  assert.equal(res.body.jobs['run-reminders'], null);
  assert.equal(res.body.jobs['push-watchlist-news'], null);
});

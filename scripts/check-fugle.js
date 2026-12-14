import { writeFileSync } from 'node:fs';
import { fugle } from '../lib/market.js';
import { freshSnapshot } from '../lib/reliability.js';

// A fixed probe at deployment avoids spending quote quota on public health requests.
if (process.env.VERCEL_ENV === 'production' && process.env.FUGLE_API_KEY) {
  const report = { checkedAt: new Date().toISOString() };
  try {
    // Accept today's closing trade for diagnostics only. Live alerts keep their own age limit.
    const trade = await fugle({code: '2330', market: 'TWSE'}, 86400);
    report.status = trade ? 'valid-trade' : 'no-valid-trade-today';
    report.withinThreeMinutes = freshSnapshot(trade);
  } catch (error) {
    report.status = /^HTTP \d{3}$/.test(error.message) ? error.message : 'request-failed';
  }
  writeFileSync('fugle-check.json', JSON.stringify(report));
}

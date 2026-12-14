import { fetchJson, freshSnapshot, createSingleFlight, taipeiDay } from './reliability.js';
const history = createSingleFlight(300000);
export async function fugle(stock, age) {
  const apiKey = process.env.FUGLE_API_KEY;
  if (!apiKey) return null;
  const q = await fetchJson('https://api.fugle.tw/marketdata/v1.0/stock/intraday/quote/' + encodeURIComponent(stock.code),
    { headers: { 'X-API-KEY': apiKey } }, 3000);
  const trade = q.lastTrade;
  if (q.symbol !== stock.code || q.isTrial || trade?.isTrial || !(trade?.price > 0) || !(q.previousClose > 0)) return null;
  const timestamp = Math.floor(trade.time / 1e6);
  if (!freshSnapshot({timestamp}, Date.now(), age)) return null;
  return { code: stock.code, name: stock.name, market: stock.market, timestamp,
    price: trade.price, close: trade.price, previousClose: q.previousClose,
    open: q.openPrice, high: q.highPrice, low: q.lowPrice,
    cumulativeVolume: q.total?.tradeVolume, tradeVolume: trade.size, source: 'fugle-realtime' };
}

export function dailyBars(rows, code) {
  const bars = new Map();
  for (const r of rows) {
    if (r.stock_id !== code || !/^\d{4}-\d\d-\d\d$/.test(r.date) ||
      ![r.open,r.max,r.min,r.close].every(n => Number.isFinite(n) && n > 0) ||
      r.max < Math.max(r.open,r.close) || r.min > Math.min(r.open,r.close)) continue;
    const timestamp = Date.parse(r.date + 'T13:30:00+08:00') / 1000;
    if (!Number.isFinite(timestamp) || timestamp > Date.now()/1000) continue;
    bars.set(timestamp,{timestamp,open:r.open,high:r.max,low:r.min,close:r.close,volume:r.Trading_Volume});
  }
  return [...bars.values()].sort((a,b) => a.timestamp-b.timestamp);
}

export async function finmind(code) {
  const token = process.env.FINMIND_TOKEN;
  if (process.env.FINMIND_ENABLED === 'false') return null;
  return history(code, async () => {
    const params = new URLSearchParams({dataset:'TaiwanStockPrice',data_id:code,
      start_date:taipeiDay(Date.now()-230*86400000),end_date:taipeiDay()});
    const json = await fetchJson('https://api.finmindtrade.com/api/v4/data?' + params,
      {headers:token ? {Authorization:'Bearer '+token} : {}}, 5000);
    if (json.status !== 200 || !Array.isArray(json.data)) throw Error('FinMind unavailable');
    const points = dailyBars(json.data,code);
    return points.length >= 60 && Date.now()-points.at(-1).timestamp*1000 < 14*86400000 ? points : null;
  });
}

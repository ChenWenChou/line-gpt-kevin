import { randomUUID } from 'node:crypto';

export function positiveNumber(value, fallback) {
  const n = Number(value);
  return Number.isFinite(n) && n > 0 ? n : fallback;
}

export function taipeiDay(ms = Date.now()) {
  return new Date(ms + 8 * 3600000).toISOString().slice(0, 10);
}

export function freshSnapshot(snapshot, now = Date.now(), maxAgeSeconds = 180) {
  const ms = Number(snapshot?.timestamp) * 1000;
  return Number.isFinite(ms) && ms > 0 && ms <= now + 30000 &&
    now - ms <= maxAgeSeconds * 1000 && taipeiDay(ms) === taipeiDay(now);
}

export function rotatingBatch(items, cursor, limit) {
  if (!items.length) return { items: [], next: 0 };
  const start = Math.max(0, Number(cursor) || 0) % items.length;
  const count = Math.min(items.length, Math.floor(positiveNumber(limit, 20)));
  return {
    items: Array.from({ length: count }, (_, i) => items[(start + i) % items.length]),
    next: (start + count) % items.length,
  };
}

export async function mapLimit(items, limit, callback) {
  let cursor = 0;
  const result = new Array(items.length);
  await Promise.all(Array.from({ length: Math.min(limit, items.length) }, async () => {
    while (cursor < items.length) {
      const index = cursor++;
      result[index] = await callback(items[index], index);
    }
  }));
  return result;
}

export async function fetchJson(url, options = {}, timeoutMs = 8000) {
  const controller = new AbortController();
  const timer = setTimeout(() => controller.abort(), timeoutMs);
  try {
    const response = await fetch(url, { ...options, signal: controller.signal });
    if (!response.ok) throw new Error(`HTTP ${response.status}`);
    return await response.json();
  } finally {
    clearTimeout(timer);
  }
}

// Only cache completed results briefly in memory; failed requests can be retried.
export function createSingleFlight(ttlMs = 15000) {
  const entries = new Map();
  return async (key, loader) => {
    const now = Date.now();
    for (const [k, entry] of entries) {
      if (entry.expires <= now) entries.delete(k);
    }
    if (entries.has(key)) return entries.get(key).promise;
    const entry = { expires: Infinity };
    entry.promise = Promise.resolve().then(loader);
    entries.set(key, entry);
    try {
      const result = await entry.promise;
      entry.expires = Date.now() + ttlMs;
      return result;
    } catch (error) {
      entries.delete(key);
      throw error;
    }
  };
}

export const RELEASE_LOCK_SCRIPT = `
if redis.call('GET', KEYS[1]) == ARGV[1] then
  return redis.call('DEL', KEYS[1])
end
return 0`;

// Persist the exact request before sending. Ambiguous failures retain the retry key.
// Never replay an uncertain request after LINE's 24-hour deduplication window.
export async function deliverOnce({ key, payload, get, setNx, set, release, send, now = Date.now }) {
  const token = randomUUID();
  if (await setNx(`${key}:lock`, token, 60) !== true) return 'locked';
  try {
    let state = JSON.parse(await get(key) || 'null');
    if (state?.status === 'sent') return 'sent';
    if (!state) {
      state = { status: 'pending', retryKey: randomUUID(), startedAt: now(), payload };
      if (!await set(key, JSON.stringify(state))) throw new Error('delivery state unavailable');
    }
    if (now() - state.startedAt >= 23 * 3600000) return 'needs-review';
    await send(state.payload, state.retryKey);
    if (!await set(key, JSON.stringify({ ...state, status: 'sent', sentAt: now() }))) {
      throw new Error('delivery acknowledgement unavailable');
    }
    return 'sent';
  } finally {
    await release(`${key}:lock`, token);
  }
}

import { randomInt } from 'node:crypto';

export function parseLucky(input) {
  const text = input.normalize('NFKC').replace(/\s/g, '');
  if (!/幸運(?:號碼|數字|號)|(?:抽|隨機|給我).{0,5}(?:五|5)個(?:號碼|數字)/.test(text) ||
      /為什麼|怎麼|重複率|提醒|解釋|意思|不要給/.test(text)) return null;
  const range = text.match(/(\d+)(?:到|至|~|～|-)(\d+)/);
  const rest = range ? text.replace(range[0], '') : text;
  const n = rest.match(/(\d+|[一二兩三四五六七八九十])(?:個|顆|碼|組)/)?.[1] || '5';
  const count = n === '兩' ? 2 : /^\d+$/.test(n) ? Number(n) : '〇一二三四五六七八九十'.indexOf(n);
  const min = Number(range?.[1] ?? 1), max = Number(range?.[2] ?? 49);
  if (count < 1 || count > 50 || max > 9999 || max - min + 1 < count)
    return { error: '請選 1～50 個號碼，範圍限 0～9999，且要有足夠的不同號碼。' };
  return { min, max, count };
}

export function draw({ min, max, count }, recent = []) {
  const pool = Array.from({ length: max - min + 1 }, (_, i) => min + i);
  for (let i = pool.length - 1; i > 0; i--) {
    const j = randomInt(i + 1);
    [pool[i], pool[j]] = [pool[j], pool[i]];
  }
  const ranks = new Map();
  recent.forEach((row, i) => row.forEach(n => ranks.set(n, i + 1)));
  return pool.sort((a,b) => (ranks.get(a)||0) - (ranks.get(b)||0)).slice(0,count);
}

const memory = new Map();
export async function luckyReply(input, id, redis) {
  const spec = parseLucky(input);
  if (!spec) return null;
  if (spec.error) return spec.error;
  const key = 'lucky:v1:' + id;
  const local = memory.get(key);
  let recent = local?.until > Date.now() ? local.rows : [];
  const script = "if (redis.call('GET',KEYS[1]) or '') ~= ARGV[1] then return 0 end redis.call('SET',KEYS[1],ARGV[2],'EX',86400) return 1";
  for (let attempt = 0; attempt < 6; attempt++) {
    try {
      const raw = redis && id ? await redis.get(key) : null;
      if (raw) recent = JSON.parse(raw);
      const numbers = draw(spec, recent);
      const rows = [...recent.slice(-2), numbers];
      if (redis && id && !await redis.eval(script, 1, key, raw || '', JSON.stringify(rows))) continue;
      if (memory.size >= 1000) memory.delete(memory.keys().next().value);
      memory.set(key, { rows, until: Date.now() + 86400000 });
      return '🍀 幸運號碼（' + spec.min + '～' + spec.max + '）\n' + numbers.join('、');
    } catch { redis = null; }
  }
  return '🍀 幸運號碼 ' + draw(spec, recent).join('、');
}

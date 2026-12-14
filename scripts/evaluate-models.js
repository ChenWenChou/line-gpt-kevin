// Explicit opt-in runner: no network calls unless --run is supplied.
import fs from 'node:fs/promises';
import OpenAI from 'openai';
import { completionParams, usageRecord } from '../lib/models.js';

const args = process.argv.slice(2);
const casesPath = args.find(x => x.endsWith('.jsonl')) || 'test/model-cases.jsonl';
const cases = (await fs.readFile(casesPath, 'utf8')).trim().split('\n').map(JSON.parse);
const models = (process.env.EVAL_MODELS || 'gpt-4o-mini,gpt-6-luna').split(',').map(x => x.trim());
if (!args.includes('--run')) {
  console.log(JSON.stringify({ dryRun: true, cases: cases.length, models, requests: cases.length * models.length,
    instruction: 'Set OPENAI_API_KEY and run npm run eval:models -- --run. This incurs API charges.' }, null, 2));
} else {
  if (!process.env.OPENAI_API_KEY) throw Error('OPENAI_API_KEY is required');
  const client = new OpenAI({ apiKey: process.env.OPENAI_API_KEY, timeout: 20000, maxRetries: 0 });
  const rates = JSON.parse(process.env.AI_TOKEN_RATES_JSON || '{}');
  for (const item of cases) {
    for (const model of models) {
      const startedAt = Date.now();
      let result, error;
      try {
        result = await client.chat.completions.create(completionParams({ model,
          messages: [{ role: 'system', content: item.system || '使用繁體中文，簡短回答。只根據提供的事實回答；缺資料就說明，不捏造數字。' },
            { role: 'user', content: item.prompt }], max_tokens: 600 }));
      } catch (err) { error = err; }
      const text = result?.choices?.[0]?.message?.content || '';
      console.log(JSON.stringify({ id: item.id, model, text, rubric: item.rubric,
        requiredTextPass: error ? false : (item.mustInclude || []).every(x => text.includes(x)),
        ...usageRecord({ provider: 'openai', model, task: 'evaluation', startedAt, usage: result?.usage, error, rates }) }));
    }
  }
}

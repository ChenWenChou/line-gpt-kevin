import test from 'node:test';
import assert from 'node:assert/strict';
import { modelConfig, completionParams, usageRecord } from '../lib/models.js';

test('central settings separate chat from fallback and allow per-task overrides', () => {
  assert.equal(modelConfig({}).simple, 'gpt-6-luna');
  const config = modelConfig({ AI_MODEL_SIMPLE: 'candidate', AI_MODEL_INTENT: 'intent' });
  assert.equal(config.content, 'gpt-4o-mini');
  assert.equal(config.intent, 'intent');
});
test('legacy and reasoning models receive compatible token limits', () => {
  assert.equal(completionParams({ model: 'gpt-4o-mini', max_tokens: 120 }).max_tokens, 120);
  const request = completionParams({ model: 'gpt-6-luna', max_tokens: 500 });
  assert.equal(request.max_completion_tokens, 500);
  assert.equal(request.max_tokens, undefined);
});
test('cost estimates require explicit provider rates and account for cached tokens', () => {
  const args = { provider: 'openai', model: 'test', task: 'chat', startedAt: Date.now(),
    usage: { prompt_tokens: 1000, completion_tokens: 200, prompt_tokens_details: { cached_tokens: 500 } } };
  assert.equal(usageRecord(args).estimatedUsd, null);
  assert.equal(usageRecord({ ...args, rates: { 'openai:test': { input: 1, output: 2, cachedInput: 0.1 } } }).estimatedUsd, 0.00095);
  assert.equal(usageRecord({ ...args, usage: undefined }).inputTokens, null);
});

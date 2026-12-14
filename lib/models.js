import { positiveNumber } from './reliability.js';

export function modelConfig(env = process.env) {
  const simple = env.AI_MODEL_SIMPLE || 'gpt-6-luna';
  return {
    simple,
    complex: env.AI_MODEL_COMPLEX || 'gpt-5-mini',
    content: env.AI_MODEL_CONTENT || 'gpt-4o-mini',
    intent: env.AI_MODEL_INTENT || simple,
    fallback: env.AI_MODEL_FALLBACK || 'gpt-4o-mini',
    maxOutput: positiveNumber(env.AI_MAX_OUTPUT_TOKENS, 600),
  };
}

export function completionParams(params, maxOutput = 600) {
  const { max_tokens, ...rest } = params;
  const cap = max_tokens || maxOutput;
  if (/^(gpt-[5-9]|o[1-9])/.test(params.model)) {
    return { ...rest, max_completion_tokens: cap,
      reasoning_effort: process.env.AI_REASONING_EFFORT || (/^gpt-5-mini/.test(params.model) ? 'low' : 'none') };
  }
  return { ...rest, max_tokens: cap };
}

export function usageRecord({ provider, model, task, startedAt, usage, error, rates = {} }) {
  const input = usage?.prompt_tokens ?? usage?.input_tokens ?? null;
  const output = usage?.completion_tokens ?? usage?.output_tokens ?? null;
  const cached = usage?.prompt_tokens_details?.cached_tokens ?? usage?.input_tokens_details?.cached_tokens ?? 0;
  const rate = rates?.[`${provider}:${model}`];
  const hasRates = rate && Number.isFinite(rate.input) && Number.isFinite(rate.output) &&
    (!cached || Number.isFinite(rate.cachedInput));
  return {
    provider, model, task, latencyMs: Date.now() - startedAt,
    ok: !error, errorType: error?.name || null,
    inputTokens: input, outputTokens: output, cachedInputTokens: cached,
    estimatedUsd: hasRates && input != null && output != null
      ? ((input - cached) * rate.input + cached * (rate.cachedInput || 0) + output * rate.output) / 1e6
      : null,
  };
}

import { test } from 'node:test';
import assert from 'node:assert/strict';
import { processEvents, handleStopReason, withRetry, runStream } from './handler.mjs';

const start = { type: 'message_start' };
const textBlock = (text) => [
  { type: 'content_block_start', index: 0, content_block: { type: 'text', text: '' } },
  { type: 'content_block_delta', index: 0, delta: { type: 'text_delta', text } },
  { type: 'content_block_stop', index: 0 },
];
const stop = (stop_reason, stop_sequence = null) => [
  { type: 'message_delta', delta: { stop_reason, stop_sequence } },
  { type: 'message_stop' },
];

test('end_turn completes with text', () => {
  const events = [start, ...textBlock('Hello'), ...stop('end_turn')];
  assert.deepEqual(handleStopReason(processEvents(events)), { status: 'complete', text: 'Hello' });
});

test('stop_sequence reports which sequence matched', () => {
  const events = [start, ...textBlock('Hi'), ...stop('stop_sequence', '\n\nHuman:')];
  assert.deepEqual(handleStopReason(processEvents(events)), {
    status: 'complete', text: 'Hi', stopSequence: '\n\nHuman:',
  });
});

test('max_tokens is marked truncated', () => {
  const events = [start, ...textBlock('Partial'), ...stop('max_tokens')];
  assert.equal(handleStopReason(processEvents(events)).status, 'truncated');
});

test('tool_use assembles tool input from partial JSON', () => {
  const events = [
    start,
    { type: 'content_block_start', index: 0, content_block: { type: 'tool_use', id: 't1', name: 'get_weather', input: {} } },
    { type: 'content_block_delta', index: 0, delta: { type: 'input_json_delta', partial_json: '{"city":' } },
    { type: 'content_block_delta', index: 0, delta: { type: 'input_json_delta', partial_json: '"Ahmedabad"}' } },
    { type: 'content_block_stop', index: 0 },
    ...stop('tool_use'),
  ];
  const out = handleStopReason(processEvents(events));
  assert.equal(out.status, 'needs_tool');
  assert.deepEqual(out.toolUses[0].input, { city: 'Ahmedabad' });
});

test('unknown stop_reason throws', () => {
  const events = [start, ...textBlock('x'), ...stop('something_new')];
  assert.throws(() => handleStopReason(processEvents(events)), /unhandled stop_reason/);
});

test('stream without stop_reason throws', () => {
  assert.throws(() => processEvents([start, ...textBlock('x')]), /without a stop_reason/);
});

test('withRetry backs off exponentially on 429 then succeeds', async () => {
  const delays = [];
  const calls = [];
  const result = await withRetry(async (attempt) => {
    calls.push(attempt);
    if (attempt < 2) throw Object.assign(new Error('rate limited'), { status: 429 });
    return 'ok';
  }, { baseDelayMs: 100, sleep: async (ms) => delays.push(ms) });

  assert.equal(result, 'ok');
  assert.deepEqual(calls, [0, 1, 2]);
  assert.deepEqual(delays, [100, 200]);
});

test('withRetry does not retry non-retryable errors', async () => {
  let calls = 0;
  await assert.rejects(withRetry(async () => {
    calls++;
    throw Object.assign(new Error('bad request'), { status: 400 });
  }, { sleep: async () => {} }));
  assert.equal(calls, 1);
});

test('withRetry gives up after the retry limit', async () => {
  let calls = 0;
  await assert.rejects(withRetry(async () => {
    calls++;
    throw Object.assign(new Error('overloaded'), { status: 529 });
  }, { retries: 2, sleep: async () => {} }));
  assert.equal(calls, 3);
});

test('runStream retries a mocked client and then handles the stream', async () => {
  let attempts = 0;
  const client = {
    async stream() {
      attempts++;
      if (attempts === 1) throw Object.assign(new Error('503'), { status: 503 });
      return [start, ...textBlock('Done'), ...stop('end_turn')];
    },
  };
  const out = await runStream(client, {}, { baseDelayMs: 1, sleep: async () => {} });
  assert.equal(attempts, 2);
  assert.deepEqual(out, { status: 'complete', text: 'Done' });
});
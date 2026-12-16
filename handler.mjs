// Handles a recorded Messages API event stream and retries failed calls with exponential backoff.

const RETRYABLE_STATUS = new Set([408, 409, 429, 500, 502, 503, 504, 529]);

export function isRetryable(err) {
  return err?.retryable === true || RETRYABLE_STATUS.has(err?.status);
}

// Retries fn with exponential backoff: baseDelayMs, 2x, 4x, ...
export async function withRetry(fn, {
  retries = 3,
  baseDelayMs = 500,
  sleep = (ms) => new Promise((r) => setTimeout(r, ms)),
} = {}) {
  for (let attempt = 0; ; attempt++) {
    try {
      return await fn(attempt);
    } catch (err) {
      if (attempt >= retries || !isRetryable(err)) throw err;
      await sleep(baseDelayMs * 2 ** attempt);
    }
  }
}

// Reassembles content blocks from a list of stream events.
export function processEvents(events) {
  const blocks = [];
  let stopReason = null;
  let stopSequence = null;

  for (const ev of events) {
    switch (ev.type) {
      case 'message_start':
      case 'message_stop':
        break;
      case 'content_block_start':
        blocks[ev.index] = { ...ev.content_block, text: '', partialJson: '' };
        break;
      case 'content_block_delta': {
        const b = blocks[ev.index];
        if (!b) throw new Error(`delta for unknown block ${ev.index}`);
        if (ev.delta.type === 'text_delta') b.text += ev.delta.text;
        else if (ev.delta.type === 'input_json_delta') b.partialJson += ev.delta.partial_json;
        break;
      }
      case 'content_block_stop': {
        const b = blocks[ev.index];
        if (b?.type === 'tool_use') b.input = b.partialJson ? JSON.parse(b.partialJson) : {};
        break;
      }
      case 'message_delta':
        stopReason = ev.delta.stop_reason;
        stopSequence = ev.delta.stop_sequence ?? null;
        break;
      case 'error':
        throw Object.assign(new Error(ev.error?.message ?? 'stream error'), { retryable: ev.error?.type === 'overloaded_error' });
      default:
        break;
    }
  }

  if (stopReason === null) throw new Error('stream ended without a stop_reason');
  return { content: blocks.filter(Boolean), stopReason, stopSequence };
}

// Decides what to do next based on stop_reason.
export function handleStopReason(result) {
  const text = result.content.filter((b) => b.type === 'text').map((b) => b.text).join('');
  switch (result.stopReason) {
    case 'end_turn':
      return { status: 'complete', text };
    case 'stop_sequence':
      return { status: 'complete', text, stopSequence: result.stopSequence };
    case 'max_tokens':
      return { status: 'truncated', text };
    case 'tool_use':
      return { status: 'needs_tool', text, toolUses: result.content.filter((b) => b.type === 'tool_use') };
    default:
      throw new Error(`unhandled stop_reason: ${result.stopReason}`);
  }
}

// Calls client.stream(params) with retries, then processes and handles the events.
export async function runStream(client, params, options) {
  const events = await withRetry(() => client.stream(params), options);
  return handleStopReason(processEvents(events));
}
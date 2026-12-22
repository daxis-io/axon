import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { localDeltaErrorMessage } from './local-delta-error.ts';

const envelope = {
  code: 'execution_failed',
  message: 'malformed task response',
  target: 'browser_wasm',
};

describe('localDeltaErrorMessage', () => {
  beforeEach(() => {
    vi.spyOn(console, 'warn').mockImplementation(() => {});
  });

  afterEach(() => {
    vi.restoreAllMocks();
  });

  it('shows the message of a serialized Kernel error and logs the original', () => {
    const error = JSON.stringify(envelope);
    expect(localDeltaErrorMessage(error)).toBe('malformed task response');
    expect(console.warn).toHaveBeenCalledExactlyOnceWith(expect.any(String), error);
  });

  it.each([
    ['plain text', 'invalid manifest'],
    ['truncated JSON', '{"code":"execution_failed"'],
    ['a JSON null', 'null'],
    ['no code', JSON.stringify({ ...envelope, code: undefined })],
    ['a non-text message', JSON.stringify({ ...envelope, message: 7 })],
    ['an empty message', JSON.stringify({ ...envelope, message: '' })],
    ['another target', JSON.stringify({ ...envelope, target: 'native' })],
  ])('shows a string with %s unchanged', (_case, error) => {
    expect(localDeltaErrorMessage(error)).toBe(error);
    expect(console.warn).not.toHaveBeenCalled();
  });

  it('shows the message of an Error', () => {
    expect(localDeltaErrorMessage(new Error('No such folder.'))).toBe('No such folder.');
    expect(console.warn).not.toHaveBeenCalled();
  });
});

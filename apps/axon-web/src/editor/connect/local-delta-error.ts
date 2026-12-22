import type { QueryError } from '../../axon-browser-sdk.ts';

// Kernel failures reach the dialog as serialized QueryError JSON. Show the message, and log the
// original so its code and details stay available.
export function localDeltaErrorMessage(error: unknown): string {
  if (error instanceof Error) return error.message;
  const text = String(error);
  const message = kernelErrorMessage(text);
  if (message === undefined) return text;
  console.warn('Kernel could not open the local Delta folder:', text);
  return message;
}

function kernelErrorMessage(text: string): string | undefined {
  try {
    const error = JSON.parse(text) as Partial<QueryError> | null;
    return error?.target === 'browser_wasm' &&
      typeof error.code === 'string' &&
      typeof error.message === 'string' &&
      error.message !== ''
      ? error.message
      : undefined;
  } catch {
    return undefined;
  }
}

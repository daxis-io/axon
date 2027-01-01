import { createElement } from 'react';
import { renderToStaticMarkup } from 'react-dom/server';
import { describe, expect, it } from 'vitest';
import { CapabilityPopover } from '../editor/components/Capabilities.tsx';
import { defaultCapabilityMatrix, overlayCapabilityReport } from './capabilities.ts';

describe('browser external-memory capability reporting', () => {
  it('does not advertise external memory before a worker probe reports it', () => {
    const externalMemory = defaultCapabilityMatrix().find(
      (capability) => capability.key === 'browser_external_memory',
    );

    expect(externalMemory?.browser).toBe('unsupported');
  });

  it('allows a probe-derived query report to advertise support', () => {
    const externalMemory = overlayCapabilityReport(
      defaultCapabilityMatrix(),
      {
        browser_external_memory: 'supported',
      },
      'browser_wasm',
    ).find((capability) => capability.key === 'browser_external_memory');

    expect(externalMemory?.browser).toBe('supported');
  });
});

describe('Delta capabilities in the popover', () => {
  it('distinguishes unsupported column mapping from native-only Timestamp NTZ', () => {
    const browserStates = Object.fromEntries(
      defaultCapabilityMatrix().map((row) => [row.key, row.browser]),
    );

    expect(browserStates.column_mapping).toBe('unsupported');
    expect(browserStates.timestamp_ntz).toBe('native_only');
  });

  it('shows Timestamp NTZ as native only in the browser column', () => {
    const markup = renderToStaticMarkup(
      createElement(CapabilityPopover, {
        matrix: defaultCapabilityMatrix(),
        serverFallbackEnabled: false,
        onClose: () => {},
      }),
    );
    const row = markup.split('class="cap-row').find((chunk) => chunk.includes('>Timestamp NTZ<'));
    expect(row).toContain('<span class="state state-native_only">native only</span>');
  });

  it.each([
    ['browser_wasm', {}, 'unsupported', undefined],
    ['browser_wasm', undefined, 'unsupported', 'unsupported'],
    ['browser_wasm', { column_mapping: 'supported' }, 'supported', 'unsupported'],
    ['native', { column_mapping: 'supported' }, 'unsupported', 'supported'],
  ] as const)('shows column mapping for %s with report %j', (target, report, browser, native) => {
    const markup = renderToStaticMarkup(
      createElement(CapabilityPopover, {
        matrix: overlayCapabilityReport(defaultCapabilityMatrix(), report, target),
        serverFallbackEnabled: native !== undefined,
        onClose: () => {},
      }),
    );
    const row = markup.split('class="cap-row').find((chunk) => chunk.includes('>Column Mapping<'));
    const states = Array.from(
      row?.matchAll(/<span class="state [^"]+">([^<]+)<\/span>/g) ?? [],
      (match) => match[1],
    );
    expect(states).toEqual(native ? [browser, native] : [browser]);
    expect(row).toContain(
      'Status applies to standard engines. Some private-table connections can read mapped tables.',
    );
  });
});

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
    const externalMemory = overlayCapabilityReport(defaultCapabilityMatrix(), {
      browser_external_memory: 'supported',
    }).find((capability) => capability.key === 'browser_external_memory');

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

  it.each([undefined, 'native_only', 'supported'] as const)(
    'limits column mapping to distributed execution with report state %s',
    (state) => {
      const markup = renderToStaticMarkup(
        createElement(CapabilityPopover, {
          matrix: overlayCapabilityReport(
            defaultCapabilityMatrix(),
            state && { column_mapping: state },
          ),
          serverFallbackEnabled: true,
          onClose: () => {},
        }),
      );
      const row = markup
        .split('class="cap-row')
        .find((chunk) => chunk.includes('>Column Mapping<'));
      expect(row?.match(/<span class="state [^"]+">[^<]+<\/span>/g)).toEqual([
        '<span class="state state-unsupported">unsupported</span>',
        '<span class="state state-unsupported">unsupported</span>',
      ]);
      expect(row).toContain('Name and ID modes require distributed execution');
    },
  );
});

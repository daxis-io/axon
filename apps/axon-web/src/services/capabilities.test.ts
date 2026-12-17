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

describe('browser Delta reader capability parity', () => {
  // wasm-delta-snapshot reports column_mapping and timestamp_ntz as native_only, and the
  // browser gate refuses that state. The browser column must not claim support for either.
  it('marks column mapping and timestamp NTZ as native-only in the browser column', () => {
    const browserStates = Object.fromEntries(
      defaultCapabilityMatrix().map((row) => [row.key, row.browser]),
    );

    expect(browserStates.column_mapping).toBe('native_only');
    expect(browserStates.timestamp_ntz).toBe('native_only');
  });

  it('shows native only, not supported, for those rows in the capability popover', () => {
    const markup = renderToStaticMarkup(
      createElement(CapabilityPopover, {
        matrix: defaultCapabilityMatrix(),
        serverFallbackEnabled: false,
        onClose: () => {},
      }),
    );
    // The browser cell is the first state span in a row. With serverFallbackEnabled false it is
    // the only one, so the check reads that cell and not any other text in the row.
    const browserCellFor = (label: string) => {
      const row = markup.split('class="cap-row').find((chunk) => chunk.includes(`>${label}<`));
      const cell = row?.match(/<span class="state state-([a-z_]+)">([^<]*)<\/span>/);
      return cell ? { state: cell[1], text: cell[2] } : undefined;
    };

    expect(browserCellFor('Column Mapping')).toEqual({ state: 'native_only', text: 'native only' });
    expect(browserCellFor('Timestamp NTZ')).toEqual({ state: 'native_only', text: 'native only' });
  });
});

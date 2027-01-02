import { readFileSync } from 'node:fs';
import { runInNewContext } from 'node:vm';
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
  it('shows effective browser engine support', () => {
    const expected = [
      ['External Memory', 'unsupported'],
      ['HTTP Range Reads', 'supported'],
      ['Signed URL Access', 'supported'],
      ['Time Travel', 'supported'],
      ['Column Mapping', 'unsupported'],
      ['Timestamp NTZ', 'unsupported'],
      ['Multi-partition Scan', 'unsupported'],
      ['Change Data Feed', 'unsupported'],
      ['Deletion Vectors', 'unsupported'],
      ['Proxy Access', 'supported'],
      ['Unknown Protocol', 'unsupported'],
    ];
    const markup = renderToStaticMarkup(
      createElement(CapabilityPopover, {
        matrix: defaultCapabilityMatrix(),
        onClose: () => {},
      }),
    );
    const rows = markup
      .split('class="cap-row')
      .slice(1)
      .map((row) =>
        Array.from(row.matchAll(/class="(?:name|state [^"]+)">([^<]+)/g), (match) => match[1]),
      );
    expect(rows).toEqual(expected);
    expect(markup).toContain('Standard engines reject CDF-enabled tables.');
    expect(markup).toContain('Private Delta reads support snapshots only, without change rows.');
    expect(markup).toContain('The private Delta engine reads NTZ. Cast to text for preview.');
    expect(markup).toContain('updated by the last successful query for this source');
    expect(markup).toContain('Private Delta reads support Name and Id modes');
  });

  it('keeps the design matrix in sync', () => {
    const source = readFileSync(
      new URL('../../public/designs/sql-editor/data.js', import.meta.url),
      'utf8',
    );
    const { CAPABILITIES, CAPABILITY_ORDER } = runInNewContext(source, { window: {} });
    expect(CAPABILITY_ORDER.map((key: string) => CAPABILITIES[key])).toEqual(
      defaultCapabilityMatrix().map(({ browser, label, desc }) => ({
        browser,
        native: expect.any(String),
        label,
        desc,
      })),
    );
  });

  it('leaves browser access intact after a native query', () => {
    const matrix = overlayCapabilityReport(
      defaultCapabilityMatrix(),
      {
        proxy_access: 'unsupported',
        signed_url_access: 'unsupported',
        range_reads: 'experimental',
      },
      'native',
    );
    expect(matrix.find((row) => row.key === 'proxy_access')?.browser).toBe('supported');
    expect(matrix.find((row) => row.key === 'signed_url_access')?.browser).toBe('supported');
    expect(matrix.find((row) => row.key === 'range_reads')).toMatchObject({
      browser: 'supported',
    });
  });

  it.each([
    ['browser_wasm', {}, 'unsupported'],
    ['browser_wasm', undefined, 'unsupported'],
    ['browser_wasm', { column_mapping: 'supported' }, 'supported'],
    ['native', { column_mapping: 'supported' }, 'unsupported'],
  ] as const)('shows column mapping for %s with report %j', (target, report, browser) => {
    const markup = renderToStaticMarkup(
      createElement(CapabilityPopover, {
        matrix: overlayCapabilityReport(defaultCapabilityMatrix(), report, target),
        onClose: () => {},
      }),
    );
    const row = markup.split('class="cap-row').find((chunk) => chunk.includes('>Column Mapping<'));
    const states = Array.from(
      row?.matchAll(/<span class="state [^"]+">([^<]+)<\/span>/g) ?? [],
      (match) => match[1],
    );
    expect(states).toEqual([browser]);
  });
});

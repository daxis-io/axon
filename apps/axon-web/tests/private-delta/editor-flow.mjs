import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { expect } from '@playwright/test';

export async function exerciseEditor({
  page,
  base,
  fullName,
  fixtureOracle,
  workerPath,
  oracleEnv,
  observations = {},
  phases,
  setPhase,
  retainIpc,
  afterConnect,
  source = 'unity_catalog',
}) {
  // The source is the visible Connect card: the UC flow or the opt-in first-party Daxis flow.
  const sourceName = source === 'daxis' ? 'Daxis first-party' : 'Unity Catalog';
  const sourceKind = source === 'daxis' ? 'daxis' : 'unity_catalog';
  const [, schema, table] = fullName.split('.');
  const scaleCases = fixtureOracle.queries;
  const errors = [];
  page.on('pageerror', (e) => errors.push(e.name));
  const oracle = (version) =>
    fixtureOracle.cases.find((c) => c.selection === 'Version' && c.version === version);
  async function connect(version, previousRowCount) {
    if (version === 7) {
      await page.goto(base + '/connect');
      await page.getByRole('button', { name: sourceName, exact: true }).click();
    } else {
      // Reconnect inside the same mounted editor with the v7 result still visible.
      await expect.poll(() => page.locator('table.grid tbody tr').count()).toBe(previousRowCount);
      await page.locator('.conn-pill').click({ position: { x: 12, y: 12 } });
      await page.getByRole('button', { name: 'Connect new source' }).click();
      await page.getByRole('radio', { name: new RegExp(sourceName) }).click();
      await page.getByRole('button', { name: 'Continue' }).click();
    }
    await page.getByLabel('Table name', { exact: true }).fill(fullName);
    await page.getByLabel('Snapshot version', { exact: true }).fill(String(version));
    await page.getByRole('button', { name: 'Test connection' }).click();
    await expect(page.getByRole('dialog')).toContainText('source check passed', {
      timeout: 30000,
    });
    await page.getByRole('button', { name: /Discover tables/ }).click();
    await page.getByRole('button', { name: /Connect catalog/ }).click();
    await expect(page.getByRole('dialog')).toHaveCount(0);
    const catalog = await page.evaluate(
      (kind) =>
        JSON.parse(localStorage.getItem('axon.connect.catalogs.v1')).find((c) => c.kind === kind),
      sourceKind,
    );
    const metadata = catalog.schemas[0].tables[0].catalogMetadataJson;
    assert.deepEqual(
      metadata.columns.map((c) => [c.name, c.type, c.nullable]),
      oracle(version).logical_schema.map(([name, type]) => [name, type, true]),
    );
    assert.equal(Number(metadata.latestSnapshotVersion), version);
    assert(!JSON.stringify(catalog).includes('grantId'));
    if (version === 6) {
      await expect(page.locator('.snap-pill')).toHaveText('pinned v6');
      await expect.poll(() => page.locator('table.grid tbody tr').count()).toBe(0);
      return metadata;
    }
    await page.getByRole('button', { name: 'Back to workspace', exact: true }).last().click();
    await page.locator('.conn-pill').click({ position: { x: 12, y: 12 } });
    const panel = page.getByRole('dialog', { name: 'Connected catalogs' });
    const expand = panel.getByRole('button', { name: 'Expand workspace', exact: true });
    if (await expand.count()) await expand.click();
    await panel
      .getByRole('button', { name: `Activate workspace ${schema} ${table}`, exact: true })
      .click();
    await expect(page.locator('.queryref-bar .qref')).toContainText(table);
    await expect(page.locator('.snap-pill')).toHaveText('pinned v' + version);
    return metadata;
  }
  const connectStarted = performance.now();
  const metadata = await connect(7);
  if (scaleCases) observations.connect = { readyMs: performance.now() - connectStarted };
  if (afterConnect) await afterConnect();
  const query = `SELECT id, value FROM ${table} WHERE id >= 4 ORDER BY id`;
  const rows = page.locator('table.grid tbody tr');
  const tabs = (text) => page.locator('.res-tab', { hasText: text });
  for (const phase of phases) {
    const version = phase === 'before' ? 6 : 7;
    if (phase === 'before') {
      await setPhase('before-connect');
      const reconnectStarted = performance.now();
      const stale = await page.evaluateHandle(() => {
        let staleRows = 0;
        const observer = new MutationObserver(() => {
          if (document.querySelector('.snap-pill')?.textContent?.trim() === 'pinned v6')
            staleRows += document.querySelectorAll('table.grid tbody tr').length;
        });
        observer.observe(document.body, { subtree: true, childList: true, characterData: true });
        return () => {
          observer.disconnect();
          return staleRows;
        };
      });
      await connect(
        version,
        observations.recovery?.gridRowsMatched ?? observations.v7.gridRowsMatched,
      );
      observations.reconnect = { staleRows: await stale.evaluate((finish) => finish()) };
      assert.equal(observations.reconnect.staleRows, 0);
      if (scaleCases)
        observations['before-connect'] = { readyMs: performance.now() - reconnectStarted };
      await stale.dispose();
    }
    await setPhase(phase);
    const scaleCase = scaleCases?.[phase];
    const sql =
      scaleCase?.sql ?? (phase === 'recovery' ? `SELECT value FROM ${table} WHERE id = 5` : query);
    const expectedRows =
      scaleCase?.rows ??
      oracle(version)
        .expected_rows.filter(([id]) => Number(id) >= 4)
        .filter(([id]) => phase !== 'recovery' || Number(id) === 5)
        .map((row) => (phase === 'recovery' ? [row[1]] : row));
    await page.locator('.code-input').fill(sql);
    if (phase === 'denied')
      await page.evaluate(() => {
        window.publishedRows = 0;
        window.publicationObserver = new MutationObserver((changes) => {
          for (const change of changes)
            for (const node of change.addedNodes)
              if (node instanceof Element)
                window.publishedRows +=
                  Number(node.matches('table.grid tbody tr')) +
                  node.querySelectorAll('table.grid tbody tr').length;
        });
        window.publicationObserver.observe(document.body, { childList: true, subtree: true });
      });
    // One Playwright handle observes only the next private Run worker. No app hook,
    // extra query, or global containing the result bytes is needed.
    const capture = await page.evaluateHandle((path) => {
      const run = { messages: [] };
      const button = document.querySelector('.run-group .btn.primary');
      button.addEventListener(
        'click',
        (event) => {
          if (event.isTrusted) run.clickAt = performance.now();
        },
        { once: true, capture: true },
      );
      const NativeWorker = window.Worker;
      window.Worker = class extends NativeWorker {
        constructor(url, options) {
          super(url, options);
          if (new URL(url, location.href).href !== new URL(path, location.origin).href) return;
          window.Worker = NativeWorker;
          this.addEventListener('message', ({ data }) => {
            if (data.bytes instanceof Uint8Array) {
              run.ipcAt ??= performance.now();
              run.messages.push(data.bytes.length <= 65536 ? Array.from(data.bytes) : null);
              run.snapshot = data.version;
            }
          });
        }
      };
      return run;
    }, workerPath);
    await page.locator('.btn.primary', { hasText: 'Run' }).click();
    if (phase === 'denied') {
      await expect(page.locator('.res-meta')).toContainText('failed', { timeout: 30000 });
      await expect.poll(() => rows.count()).toBe(0);
      const published = await page.evaluate(() => {
        window.publicationObserver.disconnect();
        return window.publishedRows;
      });
      assert.equal(published, 0);
      const terminal = await capture.evaluate((run) => ({
        messages: run.messages.length,
        elapsed: performance.now() - run.clickAt,
      }));
      assert.equal(terminal.messages, 0);
      assert(terminal.elapsed >= 0);
      observations.denied = {
        publishedRows: published,
        ipcMessages: 0,
        ...(scaleCase && { timing: { failedUiObservedMs: terminal.elapsed } }),
      };
      await tabs('History').click();
      await expect(page.locator('.history-row.error')).toHaveCount(1);
      await tabs('Results').click();
    } else {
      await expect(page.locator('.res-meta')).toContainText(/failed|rejected|browser · wasm/i, {
        timeout: 30000,
      });
      if (!/browser · wasm/i.test(await page.locator('.res-meta').innerText()))
        throw new Error('Private Run did not complete in the browser');
      await expect.poll(() => rows.count()).toBe(expectedRows.length);
      const result = await capture.evaluate((run) => ({
        ...run,
        gridObservedMs: performance.now() - run.clickAt,
      }));
      const expectedColumns = scaleCase
        ? null
        : oracle(version).expected_columns.filter((_, i) => phase !== 'recovery' || i === 1);
      const gridHeaders = await page.locator('table.grid thead th').evaluateAll((cells) =>
        cells.slice(1).map((cell) => ({
          name: cell.firstChild.textContent,
          type: cell.querySelector('.type').textContent,
        })),
      );
      assert.deepEqual(
        gridHeaders,
        scaleCase?.headers ??
          expectedColumns.map((name) => {
            const [, logical] = oracle(version).logical_schema.find(([n]) => n === name);
            return { name, type: { long: 'integer', string: 'string' }[logical] };
          }),
      );
      const actualRows = await rows.evaluateAll((nodes) =>
        nodes.map((node) =>
          [...node.querySelectorAll('td')]
            .slice(1)
            .map((cell) =>
              cell.classList.contains('numeric')
                ? cell.textContent.replaceAll(',', '')
                : cell.textContent,
            ),
        ),
      );
      assert(
        JSON.stringify(actualRows) === JSON.stringify(expectedRows),
        'Grid differs from pinned oracle',
      );
      const captured = result.messages;
      assert.equal(result.snapshot, version);
      const workerResultMs = result.ipcAt - result.clickAt;
      assert(workerResultMs >= 0 && result.gridObservedMs >= workerResultMs);
      assert(
        captured.length === 1 && Array.isArray(captured[0]),
        'Expected one bounded Run IPC message',
      );
      const bytes = Buffer.from(captured[0]);
      const ipc = JSON.parse(
        execFileSync(
          'uv',
          scaleCase
            ? [
                'run',
                '--python',
                '3.11',
                '--with',
                'pyarrow==22.0.0',
                'python',
                '-B',
                'tests/private-delta/scale_fixture.py',
              ]
            : ['run', '--python', '3.11', 'tests/private-delta/check_ipc.py'],
          {
            input: JSON.stringify({
              version,
              phase,
              ipc: bytes.toString('base64'),
            }),
            env: oracleEnv,
            encoding: 'utf8',
            stdio: ['pipe', 'pipe', 'pipe'],
          },
        ),
      );
      if (scaleCase || phase === 'approved' || phase === 'before')
        retainIpc?.(version, bytes, ipc.sha256, phase);
      await tabs('Plan').click();
      await expect(page.locator('.plan-tree')).toHaveText(
        'deltalake_core::delta_datafusion::table_provider::next::DeltaScan · snapshot v' + version,
      );
      observations[phase] = {
        sql,
        ...(scaleCase && { timing: { workerResultMs, gridObservedMs: result.gridObservedMs } }),
        gridHeaders,
        ipc,
        gridRowsMatched: actualRows.length,
        plan: await page.locator('.plan-tree').innerText(),
      };
      await tabs('Results').click();
    }
    await capture.dispose();
  }
  assert.deepEqual(errors, []);
  return { metadata, observations };
}

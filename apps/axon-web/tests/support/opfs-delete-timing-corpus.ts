import type { Page, TestInfo } from '@playwright/test';
import { writeFile } from 'node:fs/promises';
import { setTimeout, clearTimeout } from 'node:timers';
import type { OpfsTimingSnapshot } from './opfs-delete-timing.ts';

const CHILD_ROUTE = '**/src/sandbox-query-child-worker.ts*';
const SNAPSHOT_TIMEOUT_MS = 1_000;
const WORKER_CAP = 2;

export async function observeCorpusOpfsTiming(page: Page, testInfo: TestInfo) {
  let childInterceptions = 0;
  await page.context().route(CHILD_ROUTE, async (route) => {
    const id = ++childInterceptions;
    const response = await route.fetch({ timeout: 10_000 });
    await route.fulfill({
      response,
      body:
        "import { installOpfsDeleteTiming } from '/tests/support/opfs-delete-timing.ts';\n" +
        `globalThis.__axonOpfsDeleteTiming = { id: ${id}, snapshot: installOpfsDeleteTiming() };\n` +
        (await response.text()),
    });
  });

  return async (failed: boolean) => {
    const active = page
      .workers()
      .filter((worker) => /\/sandbox-query-child-worker\.ts(?:\?|$)/.test(worker.url()));
    const snapshots = await Promise.all(
      active.slice(-WORKER_CAP).map(async (worker) => {
        let timer: number | NodeJS.Timeout | undefined;
        try {
          return await Promise.race([
            worker.evaluate(() => {
              const observer = (
                globalThis as typeof globalThis & {
                  __axonOpfsDeleteTiming?: { id: number; snapshot(): OpfsTimingSnapshot };
                }
              ).__axonOpfsDeleteTiming;
              return observer && { worker: observer.id, ...observer.snapshot() };
            }),
            new Promise<undefined>((resolve) => {
              timer = setTimeout(resolve, SNAPSHOT_TIMEOUT_MS);
            }),
          ]);
        } catch {
          return undefined;
        } finally {
          clearTimeout(timer);
        }
      }),
    );
    const workers = snapshots.filter((snapshot) => snapshot !== undefined);
    console.log(
      `OPFS delete timing sampled ${workers.length}/${childInterceptions} children, ` +
        `${workers.reduce((total, worker) => total + worker.events.length, 0)} events retained, ` +
        `${workers.reduce((total, worker) => total + worker.droppedEvents, 0)} events dropped`,
    );
    if (!failed) return;

    const path = testInfo.outputPath('opfs-delete-timing.json');
    await writeFile(
      path,
      JSON.stringify({
        childInterceptions,
        workersWithoutSnapshot: childInterceptions - workers.length,
        workers,
        limits: [
          'Sequence and performance.now() are local to each child worker.',
          'Issue marks the JS call and settlement marks its promise reaction. Browser backend execution and lock release are invisible.',
          'A timeout warning observes the application report. It carries no native request ID or timer firing timestamp.',
          'File IDs are local to a scope. File 0 on access or close is the lease. Writer-file events identify creation requests, independent of access-handle opens.',
          'The snapshot ends at collection. Missing settlement may be later, dropped, or in an unavailable worker.',
        ],
      }),
    );
    await testInfo.attach('opfs-delete-timing', { path, contentType: 'application/json' });
  };
}

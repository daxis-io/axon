import { expect, test } from '@playwright/test';
import { readFileSync, writeFileSync, existsSync } from 'node:fs';
import { join } from 'node:path';
import { installQueryCapture } from './browser-query-capture';
import { retainQualificationSession } from './qualification-retained-interval';
import { validateCalibrationDrainReceipt } from './calibration-drain-receipt';
import { calibrationObserverPayload } from './calibration-observer-payload';
import {
  calibrationQueryWorker,
  validateCalibrationLateCapture,
} from './calibration-query-capture';

test('runs one frozen matched-calibration observation', async ({ page, context }, info) => {
  const role = process.env.AXON_CALIBRATION_ARM!;
  const family = process.env.AXON_CALIBRATION_FAMILY!;
  const fixture = process.env.AXON_CALIBRATION_FIXTURE!;
  const oracle = JSON.parse(readFileSync(join(fixture, 'oracle.json'), 'utf8'));
  const markers = process.env.AXON_QUALIFICATION_MARKERS!;
  const acks = process.env.AXON_QUALIFICATION_ACKS!;
  const observerMode = process.env.AXON_CALIBRATION_OBSERVER_MODE!;
  const noEarlyResultEvidence = () => {
    for (const name of [
      'driver-result.json',
      'query-capture.json',
      'query-result.json',
      'observer.json',
      'fixture-http.json',
    ]) {
      if (existsSync(info.outputPath(name)))
        throw new Error('result evidence persisted before retained ACK');
    }
  };
  noEarlyResultEvidence();
  const errors: string[] = [];
  page.on('pageerror', (error) => errors.push(error.message));
  if (family === 'engine') {
    let native = JSON.parse(readFileSync(process.env.AXON_CALIBRATION_NATIVE_RESULT!, 'utf8'));
    await page.goto('/');
    expect(await page.evaluate(() => crossOriginIsolated)).toBe(true);
    let result = await page.evaluate(async () => {
      const module = await import(new URL('/pkg/datafusion_wasmtest.js', location.href).href);
      await module.default();
      const scope = window as unknown as Record<string, any>;
      scope.__driver = { module, generation: 1, activity: 1, complete: false };
      const result = JSON.parse(await module.qualify_delta_query());
      scope.__driver.activity++;
      scope.__driver.complete = true;
      return result;
    });
    expect(result).toEqual(native);
    for (const key of ['latest', 'version1']) {
      expect(result[key].rows).toEqual(oracle.rows);
      expect(result[key].schema).toEqual(oracle.schema);
    }
    const payload = calibrationObserverPayload(result, 0, observerMode);
    result = undefined;
    native = undefined;
    await retainQualificationSession(
      'driver_suite',
      (nonce) => {
        noEarlyResultEvidence();
        return page.evaluate((nonce) => {
          const state = (window as unknown as Record<string, any>).__driver;
          if (!state?.module || !state.complete) throw new Error('driver instance unavailable');
          return { nonce, drained: true, generation: state.generation, activity: state.activity };
        }, nonce);
      },
      { markers, acks, receipt: info.outputPath('retained-interval.json') },
    );
    if (observerMode === 'actual')
      writeFileSync(info.outputPath('driver-result.json'), payload.buffer);
    writeFileSync(info.outputPath('observer.json'), JSON.stringify(payload.receipt));
    await page.evaluate(() => {
      delete (window as unknown as Record<string, any>).__driver;
    });
  } else {
    await page.addInitScript(installQueryCapture, {
      captureIpc: true,
      maxBytes: 8 * 1024 * 1024,
      maxEvents: 10_000,
    });
    const objects = JSON.parse(
      readFileSync(join(fixture, 'fixture-manifest.json'), 'utf8'),
    ).objects;
    const requests: Record<
      string,
      { requests: number; heads: number; ranges: number; response_bytes: number }
    > = Object.fromEntries(
      ['fixture-manifest.json', ...objects.map((object: any) => object.relative_path)].map(
        (path) => [path, { requests: 0, heads: 0, ranges: 0, response_bytes: 0 }],
      ),
    );
    await context.route('https://calibration.invalid/table/**', async (route) => {
      const request = route.request();
      const path = decodeURIComponent(new URL(request.url()).pathname.slice('/table/'.length));
      const object = objects.find((value: any) => value.relative_path === path);
      const bytes =
        path === 'fixture-manifest.json'
          ? readFileSync(join(fixture, path))
          : object
            ? readFileSync(join(fixture, 'table', path))
            : undefined;
      const summary = requests[path];
      if (!summary || summary.requests >= 10_000)
        throw new Error('fixture request identity/budget exceeded');
      summary.requests++;
      if (request.method() === 'HEAD') summary.heads++;
      if (!bytes) {
        await route.fulfill({ status: 404 });
        return;
      }
      const raw = request.headers().range;
      const range = raw?.match(/^bytes=(\d+)-(\d*)$/);
      const start = range ? Number(range[1]) : 0;
      const end = range?.[2] ? Number(range[2]) : bytes.length - 1;
      if ((raw && !range) || start > end || end >= bytes.length) {
        await route.fulfill({ status: 416 });
        return;
      }
      if (range) summary.ranges++;
      if (request.method() !== 'HEAD') summary.response_bytes += end - start + 1;
      await route.fulfill({
        status: range ? 206 : 200,
        headers: {
          'access-control-allow-origin': '*',
          'cross-origin-resource-policy': 'cross-origin',
          'accept-ranges': 'bytes',
          'content-length': String(end - start + 1),
          'last-modified': 'Mon, 01 Jan 2024 00:00:00 GMT',
          ...(object ? { etag: `"${object.sha256}"` } : {}),
          ...(range ? { 'content-range': `bytes ${start}-${end}/${bytes.length}` } : {}),
        },
        body: request.method() === 'HEAD' ? undefined : bytes.subarray(start, end + 1),
      });
    });
    await page.goto('/calibration.html');
    expect(await page.evaluate(() => crossOriginIsolated)).toBe(true);
    const result = await page.evaluate(
      async ({ role, sql }) => {
        return (window as unknown as Record<string, any>).__axonCalibration.run(
          role,
          'https://calibration.invalid/table/',
          sql,
        );
      },
      { role, sql: oracle.product_sql },
    );
    expect(result.response.executed_on).toBe('browser_wasm');
    expect(result.response.fallback_reason).toBeUndefined();
    expect(result.preview.row_count).toBe(oracle.rows.length);
    expect(result.preview.truncated).toBe(false);
    expect(result.preview.columns).toEqual(oracle.schema.map((field: any) => field.name));
    expect(
      result.preview.rows.map((row: any[]) =>
        row.map((value) => (value === null ? null : String(value))),
      ),
    ).toEqual(
      oracle.rows.map((row: any[]) => row.map((value) => (value === null ? null : String(value)))),
    );
    const open = result.open_proof;
    if (role === 'product-candidate') {
      expect(open.selection).toBe('latest');
      expect(open.active_files_present).toBe(false);
    } else {
      expect(open.resolved_version).toBe(1);
      expect(open.active_files_present).toBe(true);
    }
    let capture = await page.evaluate(() => {
      const observer = (window as unknown as Record<string, any>).__axonQualificationCapture;
      const value = observer.take();
      if (observer.retainedBytes() !== 0) throw new Error('IPC capture was not released');
      return value;
    });
    const worker = calibrationQueryWorker(capture);
    const payload = calibrationObserverPayload(capture, capture.frames.length, observerMode);
    capture.frames.length = 0;
    capture = undefined;
    await retainQualificationSession(
      'calibration-query',
      (nonce) => {
        noEarlyResultEvidence();
        return page.evaluate(
          async ({ worker, nonce }) => {
            return (
              window as unknown as Record<string, any>
            ).__axonQualificationCapture.requestDrain(worker, nonce);
          },
          { worker, nonce },
        );
      },
      { markers, acks, receipt: info.outputPath('retained-interval.json') },
    );
    validateCalibrationDrainReceipt(
      JSON.parse(readFileSync(info.outputPath('retained-interval.json'), 'utf8')),
      'calibration-query',
    );
    if (observerMode === 'actual')
      writeFileSync(info.outputPath('query-capture.json'), payload.buffer);
    writeFileSync(
      info.outputPath('query-result.json'),
      JSON.stringify({ ...result, worker, request: 'calibration-query' }),
    );
    writeFileSync(info.outputPath('observer.json'), JSON.stringify(payload.receipt));
    const late = await page.evaluate(() =>
      (window as unknown as Record<string, any>).__axonQualificationCapture.take(),
    );
    validateCalibrationLateCapture(late);
    writeFileSync(info.outputPath('late-capture.json'), JSON.stringify(late));
    writeFileSync(info.outputPath('fixture-http.json'), JSON.stringify(requests));
    await page.evaluate(() => (window as unknown as Record<string, any>).__axonCalibration.close());
  }
  expect(errors).toEqual([]);
});

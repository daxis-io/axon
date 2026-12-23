import { readFileSync, writeFileSync } from 'node:fs';
import { createRequire } from 'node:module';
import { join } from 'node:path';

const require = createRequire(import.meta.url);
const { version } = require('playwright-core/package.json');
if (version !== '1.61.0') {
  throw new Error(`Review the WebKit folder upload backport for Playwright ${version}`);
}

const bundle = join(require.resolve('playwright-core'), '../lib/coreBundle.js');
const source = readFileSync(bundle, 'utf8');
const stock = `          const waitForInputEvent = localDirectory ? this.evaluate((node) => new Promise((fulfill) => {
            node.addEventListener("input", fulfill, { once: true });
          })).catch(() => {
          }) : Promise.resolve();`;

// Backport microsoft/playwright#43385 for the pinned WebKit 26.5 driver.
const backport = `          if (localDirectory && this._page.browserContext._browser.options.name === "webkit") {
            const removeListener = async (watch) => {
              try {
                await watch.evaluate((state) => state.cancel());
              } finally {
                watch.dispose();
              }
            };
            let watch;
            let failure;
            try {
              watch = await raceUncancellableOperationWithCleanup(progress2, () =>
                retargeted.evaluateHandle((node, root) => {
                  const listener = new AbortController();
                  let finish;
                  const result = new Promise((resolve) => { finish = resolve; });
                  const cancel = () => {
                    listener.abort();
                    finish("WebKit folder input listener was cancelled");
                  };
                  node.addEventListener("input", (event) => {
                    const files = Array.from(node.files ?? []);
                    finish(event.isTrusted && event.target === node && files.length &&
                      files.every((file) => file.webkitRelativePath.startsWith(root + "/"))
                      ? null : "Unexpected WebKit folder input event or selected directory: " + root);
                  }, { once: true, signal: listener.signal });
                  return { result, cancel };
                }, require("node:path").basename(localDirectory)), removeListener);
              await this._page.openScope.race(
                this._page.delegate.setInputFilePaths(progress2, retargeted, localPathsOrDirectory));
              progress2.log("waiting for the trusted WebKit folder input event");
              const error = await progress2.race(watch.evaluate((state) => state.result));
              if (error)
                throw new Error(error);
            } catch (error) {
              failure = error;
            } finally {
              try {
                if (watch)
                  await progress2.race(removeListener(watch));
              } catch (error) {
                failure = failure && error !== failure
                  ? new Error(failure.message + "; WebKit folder listener cleanup failed: " + error.message)
                  : error;
              } finally {
                retargeted.dispose();
              }
            }
            if (failure) {
              if (isAbortError(failure) || isSessionClosedError(failure))
                throw failure;
              throw new NonRecoverableDOMError("WebKit folder upload: " + failure.message);
            }
            return "done";
          }
${stock}`;

if (source.indexOf(stock) === -1 || source.indexOf(stock) !== source.lastIndexOf(stock)) {
  throw new Error('Cannot locate the pinned Playwright folder input implementation');
}
if (!source.includes(backport))
  writeFileSync(
    bundle,
    source.replace(stock, () => backport),
  );

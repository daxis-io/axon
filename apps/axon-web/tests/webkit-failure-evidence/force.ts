import type { BrowserContext } from '@playwright/test';

// Forces a loss through the handle the case already owns. Nothing here looks up or signals a process.
export async function closeOwnedBrowser(context: BrowserContext) {
  const browser = context.browser();
  if (!browser) throw new Error('cannot force a browser exit: no owned browser');
  await browser.close();
}

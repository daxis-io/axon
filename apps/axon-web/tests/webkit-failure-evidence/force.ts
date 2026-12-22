import type { BrowserContext, Page } from '@playwright/test';

// Forces a loss through handles the case already owns. Nothing here looks up or signals a process.

type WebKitPageInternals = {
  _connection?: {
    toImpl?: (page: Page) => {
      delegate?: { _session?: { send(method: 'Page.crash'): Promise<unknown> } };
    };
  };
};

export async function crashPage(page: Page, browserName: string) {
  if (browserName === 'chromium') {
    void page.goto('chrome://crash').catch(() => {});
    return;
  }
  // WebKit has no crash URL. Playwright's WebKit build has a protocol command for it, reachable only
  // through the client's in-process link to the server.
  const session = (page as unknown as WebKitPageInternals)._connection?.toImpl?.(page)?.delegate
    ?._session;
  if (!session) throw new Error('cannot force a page crash: no WebKit page session');
  void session.send('Page.crash').catch(() => {});
}

export async function closeOwnedBrowser(context: BrowserContext) {
  const browser = context.browser();
  if (!browser) throw new Error('cannot force a browser exit: no owned browser');
  await browser.close();
}

import type { BrowserContext, Request } from '@playwright/test';

const bypassHeader = 'x-vercel-protection-bypass';

export async function authorizeDeploymentRequests(
  context: BrowserContext,
  baseURL: string,
  bypass: string,
): Promise<() => void> {
  const origin = new URL(baseURL).origin;
  let blockedRedirect = false;
  let fetchFailed = false;
  await context.route(
    (url) => url.origin === origin,
    async (route) => {
      // Inject only into this fetch. Browser request events cannot observe its headers.
      const response = await route
        .fetch({
          headers: { ...route.request().headers(), [bypassHeader]: bypass },
          maxRedirects: 0,
        })
        .catch(() => null);
      if (!response) {
        fetchFailed = true;
        // Playwright's fetch error can include header values in its call log.
        await route.abort();
        return;
      }
      const location = response.headers().location;
      const status = response.status();
      const source = response.url();
      if (
        location !== undefined &&
        status >= 300 &&
        status < 400 &&
        (!URL.canParse(location, source) || new URL(location, source).origin !== origin)
      ) {
        blockedRedirect = true;
        await route.abort('blockedbyclient');
        return;
      }
      await route.fulfill({ response });
    },
  );
  return () => {
    if (blockedRedirect) throw new Error('blocked an off-origin or invalid deployment redirect');
    if (fetchFailed) throw new Error('an authorized deployment fetch failed');
  };
}

export function observeCrossOriginHeaders(context: BrowserContext, deploymentOrigin: string) {
  const pending = new Set<Request>();
  let checked = 0;
  let unavailable = 0;
  let withBypassHeader = 0;
  const isCrossOrigin = (request: Request) => {
    const url = new URL(request.url());
    return (
      (url.protocol === 'https:' || url.protocol === 'http:') && url.origin !== deploymentOrigin
    );
  };
  context.on('request', (request) => {
    if (isCrossOrigin(request)) pending.add(request);
  });
  const inspect = async (request: Request) => {
    if (!isCrossOrigin(request)) return;
    pending.add(request);
    try {
      if (Object.hasOwn(await request.allHeaders(), bypassHeader)) withBypassHeader += 1;
      // Chromium can return provisional headers for failed requests without a response.
      if (request.failure() && !(await request.response())) unavailable += 1;
      else checked += 1;
    } catch {
      unavailable += 1;
    } finally {
      pending.delete(request);
    }
  };
  context.on('requestfinished', inspect);
  context.on('requestfailed', inspect);
  return () => ({
    pending: pending.size,
    checked,
    unavailable,
    with_bypass_header: withBypassHeader,
  });
}

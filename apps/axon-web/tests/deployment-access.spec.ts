import { once } from 'node:events';
import { createServer, type Server } from 'node:http';
import { expect, test } from '@playwright/test';
import { authorizeDeploymentRequests, observeCrossOriginHeaders } from './deployment-access.ts';

function origin(server: Server): string {
  const address = server.address();
  if (!address || typeof address === 'string') throw new Error('expected a TCP server');
  return `http://127.0.0.1:${address.port}`;
}

test('authorizes only the deployment origin and blocks off-origin redirects', async ({
  page,
  context,
}) => {
  const sourceHeaders: Array<string | string[] | undefined> = [];
  const destinationRequests: Array<{ path: string; hasBypass: boolean }> = [];
  const destination = createServer((request, response) => {
    if (request.url !== '/favicon.ico') {
      destinationRequests.push({
        path: request.url!,
        hasBypass: 'x-vercel-protection-bypass' in request.headers,
      });
    }
    if (request.url === '/disconnect') {
      request.socket.destroy();
      return;
    }
    response.end('redirect destination');
  }).listen(0, '127.0.0.1');
  await once(destination, 'listening');
  const source = createServer((request, response) => {
    if (request.url === '/leave') {
      sourceHeaders.push(request.headers['x-vercel-protection-bypass']);
      response.writeHead(302, { location: `${origin(destination)}/redirect-target` });
    } else if (request.url === '/stay') {
      sourceHeaders.push(request.headers['x-vercel-protection-bypass']);
      response.writeHead(302, { location: '/same-origin-target' });
    }
    response.end();
  }).listen(0, '127.0.0.1');
  await once(source, 'listening');

  try {
    const observe = observeCrossOriginHeaders(context, origin(source));
    const assertAuthorizedRequests = await authorizeDeploymentRequests(
      context,
      origin(source),
      'test-deployment-bypass',
    );
    await page.goto(`${origin(source)}/stay`);
    expect(page.url()).toBe(`${origin(source)}/same-origin-target`);
    await page.goto(`${origin(destination)}/direct`);
    const blocked = await page.goto(`${origin(source)}/leave`).then(
      () => false,
      (error: unknown) => String(error).includes('ERR_BLOCKED_BY_CLIENT'),
    );
    expect(blocked, 'cross-origin redirect was blocked before navigation').toBe(true);
    expect(sourceHeaders).toEqual(['test-deployment-bypass', 'test-deployment-bypass']);
    expect(destinationRequests).toEqual([{ path: '/direct', hasBypass: false }]);
    expect(assertAuthorizedRequests).toThrow('blocked an off-origin');
    await expect.poll(observe).toMatchObject({ pending: 0, unavailable: 0, with_bypass_header: 0 });
    expect(observe().checked).toBeGreaterThan(0);

    await page.goto(`${origin(destination)}/disconnect`).catch(() => undefined);
    await expect.poll(() => observe().unavailable).toBeGreaterThan(0);
    expect(destinationRequests.every((request) => !request.hasBypass)).toBe(true);
  } finally {
    await page.close();
    await Promise.all(
      [source, destination].map(
        (server) =>
          new Promise<void>((resolve, reject) => {
            server.close((error) => (error ? reject(error) : resolve()));
            server.closeAllConnections();
          }),
      ),
    );
  }
});

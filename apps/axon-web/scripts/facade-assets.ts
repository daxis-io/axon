import { execFileSync } from 'node:child_process';
import { createHash } from 'node:crypto';
import { resolve } from 'node:path';
import { connectorFeaturesFromEnv } from '../src/services/connector-features.ts';
import type { Plugin } from 'vite';
import { FACADE_GLUE, FACADE_MODULE } from '../src/services/facade-assets.ts';

// Keep the reviewed bindgen pair byte-identical, including the on-wire Brotli body.
export function facadeAssets(): Plugin {
  let enabled = false;
  const entries = [
    [
      'pkg/proof.js',
      FACADE_GLUE,
      '5249bb0160596b07ac57103466f879167b3b96f62e0d3ef6befaf87ecf39a651',
    ],
    [
      'pkg/proof_bg.wasm.br',
      FACADE_MODULE,
      '28ace3d8e80daa22d52897d9c0c4a94606ac1005039eff704ab3e58c3f4c19a1',
    ],
  ] as const;
  function asset(member: string, digest: string) {
    const archive = resolve(
      import.meta.dirname,
      '../../../poc/roeap-browser/kernel-candidate/package.tar.gz',
    );
    const source = execFileSync('tar', ['-xOzf', archive, member], { maxBuffer: 7 * 1024 * 1024 });
    if (createHash('sha256').update(source).digest('hex') !== digest)
      throw new Error('Delta facade package digest mismatch');
    return source;
  }
  return {
    name: 'axon-release-delta-facade',
    configResolved(config) {
      enabled = connectorFeaturesFromEnv(config.env).bffAuthServiceConnectors;
    },
    configureServer(server) {
      if (!enabled) return;
      for (const [member, url, digest] of entries)
        server.middlewares.use(url, (_req, res) => {
          res.setHeader(
            'Content-Type',
            url === FACADE_MODULE ? 'application/wasm' : 'text/javascript',
          );
          if (url === FACADE_MODULE) res.setHeader('Content-Encoding', 'br');
          res.end(asset(member, digest));
        });
    },
    generateBundle() {
      if (enabled)
        for (const [member, url, digest] of entries) {
          this.emitFile({ type: 'asset', fileName: url.slice(1), source: asset(member, digest) });
        }
    },
  };
}

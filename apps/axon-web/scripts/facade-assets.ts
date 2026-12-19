import { execFileSync } from 'node:child_process';
import { createHash } from 'node:crypto';
import { resolve } from 'node:path';
import { brotliDecompressSync } from 'node:zlib';
import { connectorFeaturesFromEnv } from '../src/services/connector-features.ts';
import type { Plugin } from 'vite';
import { FACADE_GLUE, FACADE_MODULE, FACADE_MODULE_SHA256 } from '../src/services/facade-assets.ts';

export const FACADE_GLUE_SHA256 =
  '7e31a4608d7b8f934e39937a16c167c711986ea6c2eb099f1a09f20d2a74540f';
export const FACADE_WASM_BROTLI_SHA256 =
  '0b9fb0c127bb0e7cfa935c931d0e9de99c0c7e7993660112639ea78042ad997e';

// Keep the reviewed bindgen pair byte-identical, including the on-wire Brotli body.
export function facadeAssets(): Plugin {
  let enabled = false;
  const entries = [
    ['pkg/proof.js', FACADE_GLUE, FACADE_GLUE_SHA256],
    ['pkg/proof_bg.wasm.br', FACADE_MODULE, FACADE_WASM_BROTLI_SHA256],
  ] as const;
  function asset(member: string, digest: string) {
    const archive = resolve(
      import.meta.dirname,
      '../../../poc/roeap-browser/kernel-candidate/checksum-package.tar.gz',
    );
    const source = execFileSync('tar', ['-xOzf', archive, member], { maxBuffer: 7 * 1024 * 1024 });
    if (createHash('sha256').update(source).digest('hex') !== digest)
      throw new Error('Delta facade package digest mismatch');
    if (
      member === 'pkg/proof_bg.wasm.br' &&
      createHash('sha256').update(brotliDecompressSync(source)).digest('hex') !==
        FACADE_MODULE_SHA256
    )
      throw new Error('Decoded Delta facade digest mismatch');
    return source;
  }
  return {
    name: 'axon-release-delta-facade',
    configResolved(config) {
      const features = connectorFeaturesFromEnv(config.env);
      enabled = features.bffAuthServiceConnectors || features.turntablePreviewOrigin !== undefined;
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

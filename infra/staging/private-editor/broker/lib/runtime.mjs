// Wires the broker cores to AWS for a Vercel Node.js function. Credentials come only from the
// deployment's OIDC token (x-vercel-oidc-token) exchanged for the stack's broker role. Sessions are
// bound to this deployment's immutable ID; without that ID every request fails closed.
import { createHash } from 'node:crypto';
import config from './staging-config.mjs';
import { createAws, webIdentityCredentials } from './aws.mjs';
import { dynamoStore } from './ddb.mjs';
import { createState } from './state.mjs';
import { createBroker, json } from './broker-core.mjs';
import { createStaging } from './staging-core.mjs';
import { inventorySha256 } from './inventory.mjs';

const MAX_BODY = 16 * 1024;
const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));
const deploymentId = process.env.VERCEL_DEPLOYMENT_ID;
const identityReady = /^dpl_[A-Za-z0-9]+$/.test(deploymentId ?? '');
let oidcToken;
const aws = createAws({
  region: config.region,
  sleep,
  credentials: webIdentityCredentials({
    region: config.region,
    roleArn: config.roleArn,
    sessionName: 'axon-private-editor-staging',
    token: () => oidcToken,
  }),
});
const state = createState({
  store: dynamoStore({ call: aws.dynamodbCall, table: config.table }),
  config,
  deploymentId,
  sleep,
});
const s3 = aws.s3(config.bucket);
const configSha256 = createHash('sha256').update(JSON.stringify(config)).digest('hex');

export const broker = createBroker({ config, s3, state, sleep });
export const staging = createStaging({
  config,
  state,
  async health() {
    const trace = [];
    const head = await s3.head(trace, config.prefix + '_delta_log/00000000000000000006.json');
    // A consistent read of an absent key proves the role can reach the state table.
    await state.grant('00000000-0000-0000-0000-000000000000');
    return {
      ok: true,
      deploymentId,
      projectId: process.env.VERCEL_PROJECT_ID ?? null,
      vercelEnv: process.env.VERCEL_ENV ?? null,
      region: config.region,
      stack: config.stack,
      bucket: config.bucket,
      table: config.table,
      tableRoot: config.tableRoot,
      fullName: config.fullName,
      fixtureRevision: config.fixtureRevision,
      inventoryObjects: config.inventory.length,
      inventorySha256: inventorySha256(config.inventory),
      stagingCommit: config.stagingCommit,
      buildSourceCommit: config.buildSourceCommit,
      manifestSha256: config.manifestSha256,
      authority: config.authority,
      configSha256,
      s3HeadStatus: trace.at(-1)?.status,
      v6CommitBytes: head.sizeBytes,
    };
  },
});

export function vercelHandler(core) {
  return async function handler(req, res) {
    try {
      if (!identityReady) {
        const r = json(503, { code: 'deployment_identity_unavailable' });
        res.writeHead(r.status, r.headers).end(r.body);
        return;
      }
      oidcToken = req.headers['x-vercel-oidc-token'] ?? process.env.VERCEL_OIDC_TOKEN;
      const chunks = [];
      let size = 0;
      for await (const chunk of req) {
        size += chunk.length;
        if (size > MAX_BODY) {
          res.writeHead(413, { 'cache-control': 'no-store' }).end();
          return;
        }
        chunks.push(chunk);
      }
      const result = await core({
        method: req.method,
        url: new URL(req.url, 'https://staging.invalid'),
        headers: req.headers,
        body: Buffer.concat(chunks),
      });
      res.writeHead(result.status, result.headers);
      res.end(result.body);
    } catch (error) {
      // Never echo upstream error text; it can include request identifiers.
      console.error('broker_error', String(error?.message ?? 'unknown').slice(0, 64));
      if (!res.headersSent)
        res
          .writeHead(503, { 'content-type': 'application/json', 'cache-control': 'no-store' })
          .end(JSON.stringify({ code: 'broker_unavailable' }));
    }
  };
}

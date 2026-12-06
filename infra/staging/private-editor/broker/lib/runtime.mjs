// Wires the broker cores to AWS for a Vercel Node.js function. Credentials come only from the
// deployment's OIDC token (x-vercel-oidc-token) exchanged for the stack's broker role.
import config from './staging-config.mjs';
import { createAws, webIdentityCredentials } from './aws.mjs';
import { dynamoState } from './state.mjs';
import { createBroker } from './broker-core.mjs';
import { createStaging } from './staging-core.mjs';

const MAX_BODY = 16 * 1024;
let oidcToken;
const aws = createAws({
  region: config.region,
  credentials: webIdentityCredentials({
    region: config.region,
    roleArn: config.roleArn,
    sessionName: 'axon-private-editor-staging',
    token: () => oidcToken,
  }),
});
const state = dynamoState({ dynamodb: aws.dynamodb, table: config.table });
const s3 = aws.s3(config.bucket);
const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

export const broker = createBroker({ config, s3, state, sleep });
export const staging = createStaging({
  config,
  state,
  async health() {
    const trace = [];
    const head = await s3.head(trace, config.prefix + '_delta_log/00000000000000000006.json');
    // A consistent read of an absent key proves the role can reach the state table.
    await state.getGrant('00000000-0000-0000-0000-000000000000');
    return {
      ok: true,
      region: config.region,
      fullName: config.fullName,
      fixtureRevision: config.fixtureRevision,
      stagingCommit: config.stagingCommit,
      buildSourceCommit: config.buildSourceCommit,
      manifestSha256: config.manifestSha256,
      authority: config.authority,
      s3HeadStatus: trace[0]?.status,
      v6CommitBytes: head.sizeBytes,
    };
  },
});

export function vercelHandler(core) {
  return async function handler(req, res) {
    try {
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

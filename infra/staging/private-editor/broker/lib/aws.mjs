// Minimal AWS client for the staging broker: SigV4, STS web identity, S3 reads and DynamoDB.
// It has no dependencies so the deployed function contains only reviewed code.
import { createHash, createHmac } from 'node:crypto';

const sha256 = (data) => createHash('sha256').update(data).digest('hex');
const hmac = (key, data) => createHmac('sha256', key).update(data).digest();

export function encodeRfc3986(value) {
  return encodeURIComponent(value).replace(
    /[!'()*]/g,
    (c) => '%' + c.charCodeAt(0).toString(16).toUpperCase(),
  );
}

// S3 object paths are encoded once per segment. A literal `%` in a key is sent as `%25`.
export const encodeKeyPath = (key) => '/' + key.split('/').map(encodeRfc3986).join('/');

export function signRequest({
  method,
  host,
  path,
  query = {},
  headers = {},
  body = '',
  service,
  region,
  credentials,
  now = new Date(),
}) {
  const amzDate = now.toISOString().replace(/[:-]|\.\d{3}/g, '');
  const date = amzDate.slice(0, 8);
  const payloadHash = sha256(body);
  const all = { host, 'x-amz-date': amzDate };
  for (const [name, value] of Object.entries(headers)) all[name.toLowerCase()] = String(value);
  if (service === 's3') all['x-amz-content-sha256'] = payloadHash;
  if (credentials.sessionToken) all['x-amz-security-token'] = credentials.sessionToken;
  const names = Object.keys(all).sort();
  const canonicalHeaders = names
    .map((n) => n + ':' + all[n].trim().replace(/\s+/g, ' ') + '\n')
    .join('');
  const signedHeaders = names.join(';');
  const canonicalQuery = Object.entries(query)
    .map(([k, v]) => [encodeRfc3986(k), encodeRfc3986(String(v))])
    .sort(([a, x], [b, y]) => (a < b ? -1 : a > b ? 1 : x < y ? -1 : x > y ? 1 : 0))
    .map(([k, v]) => k + '=' + v)
    .join('&');
  const canonicalRequest = [
    method,
    path,
    canonicalQuery,
    canonicalHeaders,
    signedHeaders,
    payloadHash,
  ].join('\n');
  const scope = `${date}/${region}/${service}/aws4_request`;
  const stringToSign = ['AWS4-HMAC-SHA256', amzDate, scope, sha256(canonicalRequest)].join('\n');
  let key = hmac('AWS4' + credentials.secretAccessKey, date);
  for (const part of [region, service, 'aws4_request']) key = hmac(key, part);
  const signature = createHmac('sha256', key).update(stringToSign).digest('hex');
  all.authorization =
    `AWS4-HMAC-SHA256 Credential=${credentials.accessKeyId}/${scope}, ` +
    `SignedHeaders=${signedHeaders}, Signature=${signature}`;
  delete all.host;
  return {
    url: `https://${host}${path}${canonicalQuery ? '?' + canonicalQuery : ''}`,
    headers: all,
    signature,
  };
}

const xmlText = (s) =>
  s
    .replace(/&quot;/g, '"')
    .replace(/&apos;/g, "'")
    .replace(/&lt;/g, '<')
    .replace(/&gt;/g, '>')
    .replace(/&#(\d+);/g, (_, n) => String.fromCodePoint(Number(n)))
    .replace(/&#x([0-9a-f]+);/gi, (_, n) => String.fromCodePoint(parseInt(n, 16)))
    .replace(/&amp;/g, '&');
const xmlTag = (xml, tag) => {
  const m = new RegExp(`<${tag}>([\\s\\S]*?)</${tag}>`).exec(xml);
  return m ? xmlText(m[1]) : undefined;
};

// Exchanges a Vercel OIDC token for short-lived role credentials. The STS call itself is unsigned.
export async function assumeRoleWithWebIdentity({ region, roleArn, token, sessionName }) {
  const body = new URLSearchParams({
    Action: 'AssumeRoleWithWebIdentity',
    Version: '2011-06-15',
    RoleArn: roleArn,
    RoleSessionName: sessionName,
    WebIdentityToken: token,
    DurationSeconds: '900',
  });
  const response = await fetch(`https://sts.${region}.amazonaws.com/`, {
    method: 'POST',
    headers: { 'content-type': 'application/x-www-form-urlencoded' },
    body,
    signal: AbortSignal.timeout(10_000),
  });
  const xml = await response.text();
  if (!response.ok) throw new Error('sts_' + (xmlTag(xml, 'Code') ?? response.status));
  return {
    accessKeyId: xmlTag(xml, 'AccessKeyId'),
    secretAccessKey: xmlTag(xml, 'SecretAccessKey'),
    sessionToken: xmlTag(xml, 'SessionToken'),
    expiresAtEpochMs: Date.parse(xmlTag(xml, 'Expiration')),
  };
}

export function createAws({ region, credentials, fetchImpl = fetch }) {
  async function send({ service, host, method, path, query, headers, body = '' }) {
    const signed = signRequest({
      method,
      host,
      path,
      query,
      headers,
      body,
      service,
      region,
      credentials: await credentials(),
    });
    return fetchImpl(signed.url, {
      method,
      headers: signed.headers,
      body: body || undefined,
      signal: AbortSignal.timeout(20_000),
    });
  }

  function s3(bucket) {
    const host = `${bucket}.s3.${region}.amazonaws.com`;
    // Each upstream request is described for receipts: method, encoded path, status, body bytes.
    async function call(trace, method, path, { query, headers } = {}) {
      const response = await send({ service: 's3', host, method, path, query, headers });
      const bytes = method === 'HEAD' ? Buffer.alloc(0) : Buffer.from(await response.arrayBuffer());
      trace.push({ method, encodedPath: path, status: response.status, bodyBytes: bytes.length });
      return { response, bytes };
    }
    return {
      async list(trace, prefix, pageSize) {
        const objects = [];
        let token;
        do {
          const query = { 'list-type': '2', prefix, 'max-keys': String(pageSize) };
          if (token) query['continuation-token'] = token;
          const { response, bytes } = await call(trace, 'GET', '/', { query });
          if (response.status !== 200) throw new Error('s3_list_' + response.status);
          const xml = bytes.toString('utf8');
          for (const [, entry] of xml.matchAll(/<Contents>([\s\S]*?)<\/Contents>/g))
            objects.push({
              key: xmlTag(entry, 'Key'),
              sizeBytes: Number(xmlTag(entry, 'Size')),
              etag: xmlTag(entry, 'ETag'),
            });
          token = xmlTag(xml, 'IsTruncated') === 'true' ? xmlTag(xml, 'NextContinuationToken') : '';
        } while (token);
        return objects;
      },
      async head(trace, key) {
        const { response } = await call(trace, 'HEAD', encodeKeyPath(key));
        if (response.status !== 200) throw new Error('s3_head_' + response.status);
        return {
          sizeBytes: Number(response.headers.get('content-length')),
          etag: response.headers.get('etag'),
        };
      },
      async range(trace, key, start, end) {
        const { response, bytes } = await call(trace, 'GET', encodeKeyPath(key), {
          headers: { range: `bytes=${start}-${end - 1}` },
        });
        return {
          status: response.status,
          bytes,
          contentRange: response.headers.get('content-range'),
          etag: response.headers.get('etag'),
        };
      },
    };
  }

  async function dynamodb(operation, payload) {
    const response = await send({
      service: 'dynamodb',
      host: `dynamodb.${region}.amazonaws.com`,
      method: 'POST',
      path: '/',
      headers: {
        'content-type': 'application/x-amz-json-1.0',
        'x-amz-target': 'DynamoDB_20120810.' + operation,
      },
      body: JSON.stringify(payload),
    });
    const result = await response.json();
    if (!response.ok) {
      const error = new Error(
        'dynamodb_' +
          String(result.__type ?? response.status)
            .split('#')
            .pop(),
      );
      error.conditional = String(result.__type).endsWith('ConditionalCheckFailedException');
      throw error;
    }
    return result;
  }

  return { s3, dynamodb };
}

// Caches role credentials per function instance and refreshes them before expiry.
export function webIdentityCredentials({ region, roleArn, sessionName, token }) {
  let cached;
  return async () => {
    if (cached && cached.expiresAtEpochMs - Date.now() > 120_000) return cached;
    const value = token();
    if (!value) throw new Error('oidc_token_missing');
    cached = await assumeRoleWithWebIdentity({ region, roleArn, token: value, sessionName });
    return cached;
  };
}

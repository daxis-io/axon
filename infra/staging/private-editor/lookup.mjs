// Classified lookups for recovery and teardown. A failed provider or AWS read is either a
// positively confirmed absence (the service said the resource does not exist) or inconclusive
// (timeout, denied, throttled, network, malformed output, anything else). Only confirmed absence
// may be acted on; inconclusive results halt destructive work.

export class LookupError extends Error {
  constructor(kind, message) {
    super(message);
    this.kind = kind; // 'absent' | 'inconclusive'
  }
}
export const isAbsent = (e) => e instanceof LookupError && e.kind === 'absent';

// Vercel CLI `api`: a not-found ends its error line with "(404)". Nothing else is absence.
export function classifyVercelFailure(stderr) {
  return /^Error: [^\n]*\(404\)\s*$/m.test(String(stderr ?? ''))
    ? new LookupError('absent', 'provider: not found')
    : new LookupError('inconclusive', 'provider: lookup inconclusive');
}

// AWS CLI: only these service answers confirm absence.
const AWS_ABSENT = [
  /\(ValidationError\) when calling the DescribeStacks operation: Stack with id \S+ does not exist/,
  /\(NoSuchBucket\) when calling the \w+ operation/,
  /\(NoSuchEntity\) when calling the GetOpenIDConnectProvider operation/,
];
export function classifyAwsFailure(stderr) {
  return AWS_ABSENT.some((re) => re.test(String(stderr ?? '')))
    ? new LookupError('absent', 'aws: not found')
    : new LookupError('inconclusive', 'aws: lookup inconclusive');
}

// Parses CLI output; anything that is not JSON is inconclusive, never empty.
export function parseOutput(text, source) {
  try {
    return JSON.parse(text);
  } catch {
    throw new LookupError('inconclusive', source + ': malformed output');
  }
}

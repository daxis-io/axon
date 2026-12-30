// Private service binding protocol. The descriptor and grants still need
// independent verification. Framing checks are never authorization.
export const PINNED_BINARY = "application/vnd.axon.pinned-v1";
export const MAX_ENVELOPE = 256 * 1024;
const HEADER = 8;

function requireFrame(ok) {
  if (!ok) throw new Error("invalid pinned binary envelope");
}

// In the JSON metadata each body is its length. The corresponding byte
// spans follow the metadata in log order, then hint order. No offsets or
// lengths outside the frame are accepted.
function parts(payload, bytesFor) {
  const { tenant, staged, hints = [] } = payload;
  requireFrame(typeof tenant === "string" && tenant.length > 0 &&
    Array.isArray(staged) && staged.length > 0 && staged.length <= 2 &&
    Array.isArray(hints) && hints.length <= 2);
  const seen = new Set();
  let logBytes = 0;
  function mapItem(item, log) {
    requireFrame(item?.tenant === tenant && typeof item.path === "string" &&
      item.path.length > 0 && item.path.length <= 1024 && !seen.has(item.path));
    seen.add(item.path);
    const length = item.body instanceof Uint8Array ? item.body.byteLength : item.body;
    requireFrame(Number.isSafeInteger(length) && length > 0 && length <= 65536);
    if (log) requireFrame((logBytes += length) <= 8192);
    return { ...item, body: bytesFor(item.body, length) };
  }
  return {
    ...payload,
    staged: staged.map(item => mapItem(item, true)),
    hints: hints.map(item => mapItem(item, false)),
  };
}

export function encodePinnedPayload(payload) {
  const buffers = [];
  let size = HEADER;
  const metadata = parts(payload, (body, length) => {
    requireFrame(body instanceof Uint8Array);
    buffers.push(body);
    size += length;
    return length;
  });
  const json = new TextEncoder().encode(JSON.stringify(metadata));
  size += json.length;
  requireFrame(size <= MAX_ENVELOPE);
  const out = new Uint8Array(size);
  const header = new DataView(out.buffer);
  header.setUint32(0, size);
  header.setUint32(4, json.length);
  out.set(json, HEADER);
  let offset = HEADER + json.length;
  for (const body of buffers) {
    out.set(body, offset);
    offset += body.byteLength;
  }
  return out;
}

function unpack(frame) {
  const view = new DataView(frame.buffer, frame.byteOffset, frame.byteLength);
  const end = HEADER + view.getUint32(4);
  requireFrame(end > HEADER && end < frame.length);
  const json = new TextDecoder("utf-8", { fatal: true }).decode(frame.subarray(HEADER, end));
  let offset = end;
  const result = parts(JSON.parse(json), (count, length) => {
    requireFrame(count === length && offset + length <= frame.length);
    const body = frame.subarray(offset, offset + length);
    offset += length;
    return body;
  });
  requireFrame(offset === frame.length);
  return result;
}

// Accept arbitrary fragmentation. Check the announced size before allocating
// the frame and require EOF before returning any views into it.
export async function readPinnedPayload(request) {
  requireFrame(request.headers.get("content-type") === PINNED_BINARY && request.body);
  const reader = request.body.getReader();
  let frame = new Uint8Array(HEADER);
  let used = 0;
  try {
    for (;;) {
      const { value, done } = await reader.read();
      if (done) break;
      requireFrame(value instanceof Uint8Array);
      let chunk = value;
      if (used < HEADER) {
        const n = Math.min(HEADER - used, chunk.length);
        frame.set(chunk.subarray(0, n), used);
        used += n;
        if (used < HEADER) continue;
        const length = new DataView(frame.buffer).getUint32(0);
        requireFrame(length > HEADER && length <= MAX_ENVELOPE);
        const full = new Uint8Array(length);
        full.set(frame);
        frame = full;
        chunk = chunk.subarray(n);
      }
      requireFrame(used + chunk.length <= frame.length);
      frame.set(chunk, used);
      used += chunk.length;
    }
    requireFrame(used > HEADER && used === frame.length);
    return unpack(frame);
  } catch (error) {
    void reader.cancel().catch(() => {});
    throw error;
  } finally {
    reader.releaseLock();
  }
}

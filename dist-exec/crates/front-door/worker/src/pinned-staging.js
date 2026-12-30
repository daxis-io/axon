// Optional input to a pinned dispatcher's prepare callback. The caller has
// already authenticated the grant and verified the complete snapshot. Only
// its objects can provide R2 keys. Statistics never authorize or prune reads.
const MAX_LOG_BYTES = 8 * 1024;
const MAX_FILE_BYTES = 64 * 1024;
const MAX_FILES = 2;
const MAX_BYTES = 128 * 1024;
const hex = bytes => Array.from(new Uint8Array(bytes), b => b.toString(16).padStart(2, "0")).join("");
const digest = async bytes => hex(await crypto.subtle.digest("SHA-256", bytes));

function relative(path) {
  return typeof path === "string" && path.length <= 1024 &&
    path.split("/").every(part => /^[a-zA-Z0-9_.=-]+$/.test(part) && part !== "." && part !== "..");
}

function matches(stats, column, value) {
  if (typeof stats !== "string") return false;
  let bounds;
  try {
    bounds = JSON.parse(stats);
  } catch {
    return false;
  }
  const min = bounds?.minValues?.[column];
  const max = bounds?.maxValues?.[column];
  return Number.isSafeInteger(min) && Number.isSafeInteger(max) && min <= value && value <= max;
}

// Only a complete, append-only history from version zero is supported.
// Inspect all commits even after reaching the budget: a later deletion or
// unsupported action must disable staging before any data file is fetched.
async function candidates({ objects, logs, tenant, column, value, maxBytes, maxFiles, signal, binary }) {
  if (logs.length < 1 || logs.length > 2 || objects.length > 512) return [];
  const pins = new Map(objects.map(({ path, byte_size, sha256 }) =>
    [path, Object.freeze({ path, byte_size, sha256 })]));
  if (pins.size !== objects.length) throw new Error("ambiguous snapshot");
  if (objects.filter(o => o.path.startsWith("_delta_log/")).length !== logs.length) return [];

  const files = [];
  const seen = new Set();
  let logBytes = 0;
  for (const [version, log] of logs.entries()) {
    const path = "_delta_log/" + String(version).padStart(20, "0") + ".json";
    if (log.path !== path) return [];
    const pin = pins.get(path);
    if (!pin || log.tenant !== tenant || !Number.isSafeInteger(pin.byte_size) || pin.byte_size <= 0) {
      throw new Error("invalid log pin");
    }
    logBytes += pin.byte_size;
    if (logBytes > MAX_LOG_BYTES) return [];
    let bytes;
    if (binary) {
      if (!(log.body instanceof Uint8Array) || log.body.byteLength !== pin.byte_size) {
        throw new Error("invalid log length");
      }
      bytes = new Uint8Array(log.body);
    } else {
      if (typeof log.body !== "string" || log.body.length !== 4 * Math.ceil(pin.byte_size / 3)) {
        throw new Error("invalid log length");
      }
      bytes = Uint8Array.from(atob(log.body), c => c.charCodeAt(0));
    }
    if (bytes.length !== pin.byte_size || await digest(bytes) !== pin.sha256) throw new Error("invalid log digest");
    signal.throwIfAborted();

    for (const line of new TextDecoder("utf-8", { fatal: true }).decode(bytes).trim().split("\n")) {
      const action = JSON.parse(line);
      if (Object.keys(action).length !== 1) return [];
      if (action.commitInfo || action.metaData) continue;
      if (action.protocol?.minReaderVersion === 1 && !action.protocol.readerFeatures) continue;
      const add = action.add;
      if (!add || add.deletionVector || !relative(add.path) || !add.path.endsWith(".parquet")) return [];
      if (seen.has(add.path)) return [];
      seen.add(add.path);
      if (files.length === maxFiles || !matches(add.stats, column, value)) continue;
      const file = pins.get(add.path);
      if (!file || !Number.isSafeInteger(file.byte_size) || file.byte_size <= 0 ||
          add.size !== file.byte_size) {
        throw new Error("invalid Parquet pin");
      }
      if (file.byte_size > MAX_FILE_BYTES || file.byte_size > maxBytes) continue;
      const tagged = add.tags?.["arco.content.sha256"];
      if (tagged === undefined) continue;
      if (typeof file.sha256 !== "string" || !/^[a-f0-9]{64}$/.test(file.sha256) || tagged !== file.sha256) {
        throw new Error("invalid Parquet digest");
      }
      maxBytes -= file.byte_size;
      files.push(file);
    }
  }
  return files;
}

async function readFile(bucket, prefix, tenant, file, signal, binary) {
  signal.throwIfAborted();
  const key = prefix + file.path;
  const blob = await bucket.get(key);
  if (signal.aborted || blob?.key !== key || blob.size !== file.byte_size || blob.customMetadata?.tenant !== tenant ||
      !blob.checksums?.sha256 || hex(blob.checksums.sha256) !== file.sha256) {
    await blob?.body?.cancel().catch(() => {});
    signal.throwIfAborted();
    throw new Error("invalid staged object");
  }
  const bytes = new Uint8Array(await blob.arrayBuffer());
  signal.throwIfAborted();
  if (bytes.length !== file.byte_size || await digest(bytes) !== file.sha256) {
    throw new Error("invalid staged content");
  }
  signal.throwIfAborted();
  if (binary) return { tenant, path: file.path, body: bytes };
  let data = "";
  for (let i = 0; i < bytes.length; i += 4096) data += String.fromCharCode(...bytes.subarray(i, i + 4096));
  return { tenant, path: file.path, body: btoa(data) };
}

export async function stagePinnedParquet({
  grant, objects, logs, column, value, bucket, authorize, signal,
  maxFiles = MAX_FILES, maxBytes = MAX_BYTES, binary = false,
}) {
  signal.throwIfAborted();
  const { tenant, prefix } = grant;
  if (grant.ok !== true || typeof tenant !== "string" || !tenant ||
      typeof prefix !== "string" || !prefix.endsWith("/") || !relative(prefix.slice(0, -1))) {
    throw new Error("invalid staging scope");
  }
  if (typeof binary !== "boolean") throw new TypeError("invalid staging format");
  if (!Number.isSafeInteger(maxFiles) || maxFiles < 0 || maxFiles > MAX_FILES ||
      !Number.isSafeInteger(maxBytes) || maxBytes < 0 || maxBytes > MAX_BYTES) {
    throw new RangeError("invalid staging budget");
  }
  if (!maxBytes || !maxFiles || typeof column !== "string" || !/^[A-Za-z_]\w*$/.test(column) ||
      !Number.isSafeInteger(value)) return [];
  const files = await candidates({ objects, logs, tenant, column, value, maxBytes, maxFiles, signal, binary });
  signal.throwIfAborted();
  for (const file of files) {
    if (await authorize(file, signal) !== true) throw new Error("staging denied");
    signal.throwIfAborted();
  }
  return Promise.all(files.map(file => readFile(bucket, prefix, tenant, file, signal, binary)));
}

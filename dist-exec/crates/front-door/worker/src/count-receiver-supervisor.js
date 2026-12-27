// Private wire contract from Axon 2571a130 (orders-revenue/src/{bin,guest}).
export const SUPERVISOR = "/usr/local/bin/axon-count-receiver-supervisor";
export const MAX_PROFILE_BYTES = 65_536;
const HELPER = "/usr/local/bin/axon-count-receiver-exec";
const MAX_REPLY_BYTES = 4_096;
const DIGEST = /^[0-9a-f]{64}$/;
const unavailable = () => new Error("COUNT receiver launch is unavailable");

// The supervisor inherits the image environment plus these receiver inputs. In particular, callers cannot
// set loader variables or add a shell. Keep this list aligned with the pinned guest's LEGACY_RECEIVER_ENV.
const RECEIVER_ENV = new Set([
  "TABLES", "OUTPUT_URI_PREFIX", "CONTROL_BUCKET", "ENABLE_TEST_LOCAL_STORE", "CONTROL_LOCAL_STORE_ROOT",
  "LEAF_ENDPOINTS", "NATIVE_ENDPOINTS", "LEAF_SHARED_SECRET", "COUNT_DISPATCH_HMAC_KEY", "PRICING_CONFIG",
  "SPEND_GUARD_CONFIG",
]);
export const isSupervisorEnv = env => Object.keys(env).every(key => RECEIVER_ENV.has(key));

const sha256Hex = async bytes => Array.from(new Uint8Array(await crypto.subtle.digest("SHA-256", bytes)),
  byte => byte.toString(16).padStart(2, "0")).join("");

// Use only the launch and credential fields of the pinned handoff schema. The receiver validates
// the rest and still checks the original bytes. Profile.port is the receiver's bind, separate from
// the supervisor argv's forwarder bind. This adapter needs an exact address and refuses port zero.
export async function verifySupervisorProfile(launch, bytes, admit) {
  if (await sha256Hex(bytes) !== launch.profileSha256 || !admit()) throw unavailable();
  const text = new TextDecoder("utf-8", { fatal: true, ignoreBOM: true }).decode(bytes);
  const profile = JSON.parse(text);
  const { port, readiness, bearer_sha256: queryDigest } = profile;
  if (!Number.isInteger(port) || port < 1 || port > 65535 || port === launch.port ||
      readiness === null || typeof readiness !== "object" || Object.keys(readiness).length !== 2 ||
      readiness.launch_id !== launch.launchId || typeof queryDigest !== "string" ||
      queryDigest.length !== 64 || !DIGEST.test(queryDigest)) throw unavailable();

  const stdin = new TextEncoder().encode(launch.readinessBearer);
  const readinessDigest = await sha256Hex(stdin);
  if (!admit() || readiness.bearer_sha256 !== readinessDigest || queryDigest === readinessDigest ||
      Object.values(launch.receiverEnv).some(value =>
        value.includes(launch.readinessBearer) || value.includes(text.trim()))) throw unavailable();
  return { stdin, receiverAddress: `127.0.0.1:${port}` };
}

async function sendInput(stdin, bytes, admit, confirm) {
  const writer = stdin.getWriter();
  try {
    // Exec may have waited for the VM to start. Check the exact claim again before passing any bytes.
    if (!admit()) throw unavailable();
    await confirm();
    if (!admit()) throw unavailable();
    await writer.write(bytes);
    if (!admit()) throw unavailable();
    await writer.close();
  } catch {
    await writer.abort().catch(() => {});
    throw unavailable();
  } finally {
    writer.releaseLock();
  }
}

async function readReply(stdout) {
  const reader = stdout.getReader();
  const buffer = new Uint8Array(MAX_REPLY_BYTES);
  let size = 0;
  try {
    for (;;) {
      const { done, value } = await reader.read();
      if (done) return new TextDecoder("utf-8", { fatal: true, ignoreBOM: true }).decode(buffer.subarray(0, size));
      if (size + value.byteLength > buffer.length) {
        await reader.cancel();
        throw unavailable();
      }
      buffer.set(value, size);
      size += value.byteLength;
    }
  } finally {
    reader.releaseLock();
  }
}

async function runHelper(handle, exec, kind, bytes, admit, confirm) {
  if (!admit()) throw unavailable();
  const child = await Reflect.apply(exec, handle, [[HELPER, kind], {
    stdin: "pipe", stdout: "pipe", stderr: "ignore", pty: false,
  }]);
  // Drain stdout concurrently with writing stdin and observing exit. A rejected read, write or exit
  // cannot release the caller's fence while the other operations are still pending.
  const [exit, output, input] = await Promise.allSettled([
    child.exitCode,
    readReply(child.stdout),
    (async () => {
      if (child.isPty !== false || !child.stdout) {
        await child.stdin?.abort();
        throw unavailable();
      }
      await sendInput(child.stdin, bytes, admit, confirm);
    })(),
  ]);
  if (!admit() || exit.status !== "fulfilled" || exit.value !== 0 || input.status !== "fulfilled" ||
      output.status !== "fulfilled") throw unavailable();
  return output.value;
}

export async function startSupervisorReceiver(handle, exec, launch, profile, readiness, admit, confirm) {
  const delivered = await runHelper(handle, exec, "profile", profile, admit, confirm);
  if (delivered !== '{"ok":true,"state":"delivered"}\n') throw unavailable();
  await confirm();

  const line = await runHelper(handle, exec, "readiness", readiness.stdin, admit, confirm);
  const reply = JSON.parse(line);
  // The helper emits one compact JSON line. Round-tripping detects duplicate fields and partial or trailing data.
  if (line !== JSON.stringify(reply) + "\n" || Object.keys(reply).length !== 6 ||
      reply.ok !== true || reply.state !== "ready" || reply.launch_id !== launch.launchId ||
      reply.profile_sha256 !== launch.profileSha256 || typeof reply.boot_id !== "string" ||
      !/^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/.test(reply.boot_id) ||
      reply.boot_id.length !== 36 || reply.receiver !== readiness.receiverAddress) throw unavailable();
  await confirm();
  return reply.boot_id;
}

// Private wire contract from Axon 2571a130 (orders-revenue/src/{bin,guest}).
export const SUPERVISOR = "/usr/local/bin/axon-count-receiver-supervisor";
export const MAX_PROFILE_BYTES = 65_536;
const HELPER = "/usr/local/bin/axon-count-receiver-exec";
const MAX_REPLY_BYTES = 4_096;
const unavailable = () => new Error("COUNT receiver launch is unavailable");

// The supervisor inherits the image environment plus these receiver inputs. In particular, callers cannot
// set loader variables or add a shell. Keep this list aligned with the pinned guest's RECEIVER_ENV.
const RECEIVER_ENV = new Set([
  "TABLES", "OUTPUT_URI_PREFIX", "CONTROL_BUCKET", "ENABLE_TEST_LOCAL_STORE", "CONTROL_LOCAL_STORE_ROOT",
  "LEAF_ENDPOINTS", "NATIVE_ENDPOINTS", "LEAF_SHARED_SECRET", "COUNT_DISPATCH_HMAC_KEY", "PRICING_CONFIG",
  "SPEND_GUARD_CONFIG",
]);
export const isSupervisorEnv = env => Object.keys(env).every(key => RECEIVER_ENV.has(key));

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

export async function startSupervisorReceiver(handle, exec, launch, profile, admit, confirm) {
  const delivered = await runHelper(handle, exec, "profile", profile, admit, confirm);
  if (delivered !== '{"ok":true,"state":"delivered"}\n') throw unavailable();
  await confirm();

  const bearer = new TextEncoder().encode(launch.readinessBearer);
  const line = await runHelper(handle, exec, "readiness", bearer, admit, confirm);
  const reply = JSON.parse(line);
  // The helper emits one compact JSON line. Round-tripping detects duplicate fields and partial or trailing data.
  if (line !== JSON.stringify(reply) + "\n" || Object.keys(reply).length !== 6 ||
      reply.ok !== true || reply.state !== "ready" || reply.launch_id !== launch.launchId ||
      reply.profile_sha256 !== launch.profileSha256 || typeof reply.boot_id !== "string" ||
      !/^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/.test(reply.boot_id) ||
      reply.boot_id.length !== 36 || typeof reply.receiver !== "string") throw unavailable();
  const receiver = /^127\.0\.0\.1:([1-9][0-9]{0,4})$/.exec(reply.receiver);
  if (!receiver || receiver[0] !== reply.receiver || Number(receiver[1]) > 65535) throw unavailable();
  await confirm();
  return reply.boot_id;
}

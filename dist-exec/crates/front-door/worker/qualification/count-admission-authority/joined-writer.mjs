// Only the qualification host binds this Service. Store headers select a live observation;
// the Service supplies the writer identity and independently observes its owned child exit.
import { fields } from "./joined-exchange.mjs";
import { settlementEnabled } from "./joined-stop.mjs";

const digest = value => typeof value === "string" && /^[0-9a-f]{64}$/.test(value);
const uuid = value => typeof value === "string" &&
  /^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/.test(value);

export const writerEnabled = env => settlementEnabled(env) && env.COUNT_JOINED_WRITER === "1";

export function validWriter(writer) {
  return fields(writer, "boot_id,launch_id,profile_sha256,writer_id") &&
    uuid(writer.boot_id) && uuid(writer.launch_id) && digest(writer.profile_sha256) && digest(writer.writer_id);
}

async function observe(env, path, input) {
  if (!env.COUNT_WRITER_OWNER) return null;
  const response = await env.COUNT_WRITER_OWNER.fetch(`http://owner/${path}`, {
    method: "POST", body: JSON.stringify(input),
  });
  return response.ok ? response.json() : null;
}

export async function observeWriter(env, headers) {
  const token = headers.get("x-axon-count-writer-token");
  const boot = headers.get("x-axon-count-writer-boot");
  if (!digest(token) || !uuid(boot)) return null;
  const writer = await observe(env, "writer", { token, boot });
  return validWriter(writer) && writer.boot_id === boot ? writer : null;
}

export function validWriterExit(exit, writer) {
  return fields(exit, "address,code,listener_closed,pid,signal,writer") &&
    validWriter(exit.writer) && Object.keys(writer).every(key => writer[key] === exit.writer[key]) &&
    Number.isSafeInteger(exit.pid) && exit.pid > 0 &&
    typeof exit.address === "string" && /^127\.0\.0\.1:[1-9][0-9]{0,4}$/.test(exit.address) &&
    exit.listener_closed === true &&
    (exit.signal === "SIGTERM" && exit.code === null || exit.signal === null && exit.code === 0);
}

export async function observeWriterExit(env, writer) {
  const exit = await observe(env, "exit", writer);
  return validWriterExit(exit, writer) ? exit : null;
}

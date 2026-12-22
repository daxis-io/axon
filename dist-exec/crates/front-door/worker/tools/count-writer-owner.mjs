import { randomBytes, randomUUID } from "node:crypto";
import { secretEquals } from "../src/lib.js";
import { createCountReceiverReadinessVerifier } from "../src/count-receiver-readiness.js";

// One owner, one process handle and a private per-spawn transport credential. The Service is
// only bound by the local qualification runtime, and has no route on the Store worker.
export function countWriterOwner() {
  const launchId = randomUUID();
  const readinessBearer = randomBytes(32).toString("hex");
  const token = randomBytes(32).toString("hex");
  const writerId = randomBytes(32).toString("hex");
  let claim;
  let owned;
  let exit;
  const verify = createCountReceiverReadinessVerifier(() => claim);
  const port = address => ({ fetch: (target, init) => fetch(new URL(new URL(target).pathname, `http://${address}`), init) });

  return {
    launchId, readinessBearer, token,
    async bind(child, address, profileSha256, deadline) {
      if (claim || child.exitStatus()) throw new Error("receiver ownership cannot be replaced");
      claim = Object.freeze({ launchId, profileSha256, readinessBearer, port: port(address) });
      const boot = await verify(claim);
      if (!boot || child.exitStatus() || Date.now() >= deadline) throw new Error("owned receiver boot unverified");
      const identity = Object.freeze({ boot_id: boot, launch_id: launchId, profile_sha256: profileSha256, writer_id: writerId });
      owned = { child, address, identity, deadline };
      return identity;
    },
    async replacement(address) {
      const replacement = Object.freeze({ ...claim, port: port(address) });
      const observe = createCountReceiverReadinessVerifier(() => replacement);
      const boot = await observe(replacement);
      return { boot_id: boot, launch_id: launchId, profile_sha256: claim.profileSha256 };
    },
    async confirmExit() {
      const { child, address, identity } = owned;
      const report = await child.stop();
      if (!report.started || !report.confirmed || !report.exited || report.escalated ||
          report.problems.length || report.pid !== child.pid) return null;
      try {
        await fetch(`http://${address}/`, { signal: AbortSignal.timeout(2000) });
        return null;
      } catch (error) {
        if (error.cause?.code !== "ECONNREFUSED") return null;
      }
      exit = { address, code: report.code, listener_closed: true, pid: report.pid, signal: report.signal, writer: identity };
      return exit;
    },
    async service(request) {
      const input = await request.json();
      const { pathname } = new URL(request.url);
      if (owned && pathname === "/writer" && !owned.child.exitStatus() && Date.now() < owned.deadline &&
          secretEquals(token, input.token) && input.boot === owned.identity.boot_id) return Response.json(owned.identity);
      if (exit && pathname === "/exit" && Object.keys(owned.identity).every(key => input[key] === owned.identity[key])) {
        return Response.json(exit);
      }
      return new Response(null, { status: 403 });
    },
  };
}

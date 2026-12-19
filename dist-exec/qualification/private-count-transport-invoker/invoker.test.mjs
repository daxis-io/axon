import assert from "node:assert/strict";
import { randomBytes } from "node:crypto";
import { copyFile, mkdtemp, rm } from "node:fs/promises";
import { request as httpRequest } from "node:http";
import { createRequire } from "node:module";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import { test } from "node:test";

const tools = process.env.AXON_WRANGLER_PACKAGE ??
  new URL("../../crates/scan-leaf-worker/package.json", import.meta.url);
const require = createRequire(tools);
assert.equal(require("wrangler/package.json").version, "4.169.1");
assert.equal(require("miniflare/package.json").version, "5.20261127.1-beta");
assert.equal(require("workerd/package.json").version, "1.20261127.1");
const { unstable_readConfig, unstable_getVarsForDev } = require("wrangler");
const { Miniflare, convertV4MiniflareOptions } = require("miniflare");
const { build } = require("esbuild");

test("loopback invoker with the pinned named CountDispatch binding", { timeout: 20_000 }, async t => {
  const scratch = await mkdtemp(join(tmpdir(), "axon-count-transport-"));
  t.after(() => rm(scratch, { recursive: true, force: true }));
  const configPath = join(scratch, "wrangler.toml");
  await copyFile(new URL("wrangler.transport.example.toml", import.meta.url), configPath);
  const config = unstable_readConfig({ config: configPath });
  assert.equal(config.workers_dev, false);
  assert.equal(config.preview_urls, false);
  assert.deepEqual(config.routes, []);
  assert.equal(config.dev.ip, "127.0.0.1");
  assert.equal(config.dev.inspector_ip, "127.0.0.1");
  assert.deepEqual(config.services.map(service => ({ ...service })), [{
    binding: "COUNT_DISPATCH",
    service: "<exact-reviewed-stage-dispatch-script>",
    entrypoint: "CountDispatch",
    remote: true,
  }]);

  const name = "COUNT_TRANSPORT_CAPABILITY";
  const secret = randomBytes(32).toString("hex");
  process.env[name] = secret;
  let vars;
  try {
    vars = unstable_getVarsForDev(configPath, undefined, config.vars, undefined, true, config.secrets);
  } finally {
    delete process.env[name];
  }
  assert.equal(vars[name]?.type, "secret_text");
  assert.ok(vars[name]?.value === secret, "Wrangler must load the in-memory capability");

  const dispatchUrl = new URL("../../crates/front-door/worker/src/count-dispatch.js", import.meta.url);
  const { outputFiles } = await build({
    stdin: {
      resolveDir: fileURLToPath(new URL(".", dispatchUrl)),
      contents: `
        import { CountDispatch as Dispatch } from "./count-dispatch.js";
        export class CountDispatch extends Dispatch {
          async fetch(request) {
            const result = await this.env.AUDIT.fetch("http://audit.invalid/", {
              method: "POST",
              body: JSON.stringify({
                url: request.url,
                method: request.method,
                hasBody: request.body !== null,
                headerNames: [...request.headers.keys()],
              }),
            });
            switch (await result.text()) {
              case "redirect": return Response.redirect("https://redirect.invalid/");
              case "wrong-json": return Response.json({ error: "different" }, { status: 404 });
              case "wrong-type": return new Response('{"error":"not_found"}', { status: 404 });
              case "oversized": return new Response('{"error":"not_found"}'.repeat(256), {
                status: 404, headers: { "content-type": "application/json" },
              });
              case "stall": return new Response(new ReadableStream({
                async pull(controller) {
                  await scheduler.wait(8_000);
                  controller.close();
                },
              }), {
                status: 404, headers: { "content-type": "application/json" },
              });
              default: return super.fetch(request);
            }
          }
        }
        export default { fetch() { throw new Error("unexpected default entrypoint"); } };
      `,
    },
    bundle: true, write: false, format: "esm", external: ["cloudflare:workers"],
  });

  const calls = [];
  let mode = "";
  let outbound = 0;
  const common = {
    compatibilityDate: config.compatibility_date,
    modules: true,
    outboundService: () => {
      outbound++;
      return new Response(null, { status: 403 });
    },
  };
  const invoker = {
    ...common, name: "invoker", scriptPath: fileURLToPath(new URL("invoker.mjs", import.meta.url)),
    serviceBindings: { COUNT_DISPATCH: { name: "dispatch", entrypoint: "CountDispatch" } },
  };
  const mf = new Miniflare(convertV4MiniflareOptions({
    host: config.dev.ip, inspectorHost: config.dev.inspector_ip, cf: false,
    telemetry: { enabled: false },
    workers: [
      { ...invoker, bindings: { [name]: vars[name].value } },
      { ...invoker, name: "unset" },
      {
        ...common, name: "dispatch", script: outputFiles[0].text,
        serviceBindings: {
          AUDIT: async req => {
            calls.push(await req.json());
            return new Response(mode);
          },
        },
      },
    ],
  }));
  t.after(() => mf.dispose());
  const origin = (await mf.ready).origin;
  const headers = { authorization: `Bearer ${secret}` };

  async function expect(response, status, error) {
    assert.equal(response.status, status);
    assert.deepEqual(await response.json(), { error });
  }

  await t.test("refused and tampered requests cause zero named binding calls", async () => {
    await expect(await fetch(origin + "/v3/count"), 401, "unauthorized");
    const wrong = (secret[0] === "0" ? "1" : "0") + secret.slice(1);
    await expect(await fetch(origin + "/v3/count", {
      headers: { authorization: `Bearer ${wrong}` },
    }), 401, "unauthorized");
    await expect(await fetch(origin + "/v3/count", {
      headers: { authorization: `${headers.authorization}, ${headers.authorization}` },
    }), 401, "unauthorized");
    const unset = await mf.getWorker("unset");
    await expect(await unset.fetch("http://127.0.0.1/v3/count", { headers }), 401, "unauthorized");
    for (const path of ["/", "/v3/count/", "/v3/%63ount", "/v3/count?next=https://example.invalid"]) {
      await expect(await fetch(origin + path, { headers }), 404, "unknown_operation");
    }
    await expect(await fetch(origin + "/v3/count", {
      method: "POST", body: "ignored", headers,
    }), 405, "method_not_allowed");
    const invokerWorker = await mf.getWorker("invoker");
    await expect(await invokerWorker.fetch("http://example.invalid/v3/count", { headers }),
      404, "unknown_operation");
    const status = await new Promise((resolve, reject) => {
      const req = httpRequest(origin + "/v3/count", {
        headers: { ...headers, "content-length": "1" },
      }, response => {
        response.resume();
        resolve(response.statusCode);
      });
      req.on("error", reject);
      req.end("x");
    });
    assert.equal(status, 400);
    assert.deepEqual(calls, []);
  });

  const fixed = {
    url: "http://axon-count-dispatch.invalid/v3/count",
    method: "GET", hasBody: false, headerNames: [],
  };
  await t.test("authorized call sends one fixed unsigned GET", async () => {
    await expect(await fetch(origin + "/v3/count", {
      headers: {
        ...headers,
        "x-axon-count-signature-v1": "ignored",
        "x-forwarded-host": "ignored.invalid",
        cookie: "ignored=1",
      },
    }), 404, "not_found");
    assert.deepEqual(calls.splice(0), [fixed]);
  });

  await t.test("response mismatch and stalled body fail closed without retries", async () => {
    for (mode of ["redirect", "wrong-json", "wrong-type", "oversized", "stall"]) {
      const response = await fetch(origin + "/v3/count", { headers });
      if (mode === "stall") await expect(response, 504, "dispatch_deadline");
      else await expect(response, 502, "unexpected_dispatch_response");
      assert.deepEqual(calls.splice(0), [fixed]);
    }
    assert.equal(outbound, 0);
  });
});

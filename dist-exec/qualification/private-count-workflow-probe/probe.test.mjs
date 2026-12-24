import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { createRequire } from "node:module";
import { fileURLToPath } from "node:url";
import { setTimeout } from "node:timers/promises";
import { test } from "node:test";

const require = createRequire(process.env.AXON_WRANGLER_PACKAGE ??
  new URL("../../crates/scan-leaf-worker/package.json", import.meta.url));
assert.equal(require("wrangler/package.json").version, "4.169.1");
assert.equal(require("miniflare/package.json").version, "5.20261127.1-beta");
assert.equal(require("workerd/package.json").version, "1.20261127.1");
const { unstable_readConfig } = require("wrangler");
const { Miniflare, convertV4MiniflareOptions } = require("miniflare");
const { build } = require("esbuild");
const path = name => fileURLToPath(new URL(name, import.meta.url));

test("route-disabled Workflow invokes the named COUNT handler once per local instance", { timeout: 20_000 }, async t => {
  const config = unstable_readConfig({ config: path("wrangler.example.toml") });
  assert.equal(config.account_id, "00000000000000000000000000000000");
  assert.equal(config.workers_dev, false);
  assert.equal(config.preview_urls, false);
  assert.deepEqual(config.routes, []);
  assert.deepEqual(config.triggers.crons ?? [], []);
  assert.deepEqual(config.workflows, []);
  assert.deepEqual({ ...config.exports.PrivateCountProbe }, {
    type: "workflow", name: "axon-count-workflow-dry-definition",
  });
  assert.deepEqual(config.services.map(service => ({ ...service })), [{
    binding: "COUNT_DISPATCH", service: "axon-count-workflow-dry-dispatch", entrypoint: "CountDispatch",
  }]);

  const { outputFiles } = await build({
    stdin: {
      resolveDir: path("../../crates/front-door/worker/src/"),
      contents: `
        import { CountDispatch as Dispatch } from "./count-dispatch.js";
        export class CountDispatch extends Dispatch {
          async fetch(request) {
            const mode = await this.env.AUDIT.fetch(request).then(response => response.text());
            switch (mode) {
              case "wrong-status": return Response.json({ error: "not_found" }, { status: 200 });
              case "wrong-type": return new Response('{"error":"not_found"}', { status: 404 });
              case "wrong-body": return Response.json({ error: "different" }, { status: 404 });
              case "trailing-body": return new Response('{"error":"not_found"}x', {
                status: 404, headers: { "content-type": "application/json" },
              });
              case "redirect": return Response.redirect("https://redirect.invalid/");
              case "stall": return new Response(new ReadableStream({
                async pull(controller) {
                  await scheduler.wait(8_000);
                  controller.close();
                },
              }), { status: 404, headers: { "content-type": "application/json" } });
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
  const { binding, service, entrypoint } = config.services[0];
  const workflow = { name: config.exports.PrivateCountProbe.name };
  const mf = new Miniflare(convertV4MiniflareOptions({
    host: "127.0.0.1", cf: false, telemetry: { enabled: false },
    workers: [
      {
        ...common, name: config.name, modulesRoot: path("./"),
        modules: ["probe.mjs", "expect-refusal.mjs"].map(name => ({
          type: "ESModule", path: path(name), contents: readFileSync(path(name)),
        })),
        workflowExports: { PrivateCountProbe: workflow },
        serviceBindings: { [binding]: { name: service, entrypoint } },
      },
      {
        ...common, name: service, script: outputFiles[0].text,
        serviceBindings: {
          AUDIT: req => {
            calls.push({
              url: req.url, method: req.method, body: req.body, headers: [...req.headers],
            });
            return new Response(mode);
          },
        },
      },
      {
        ...common, name: "test-trigger", script: "export default {};",
        workflows: { PROBE: { ...workflow, className: "PrivateCountProbe", scriptName: config.name } },
      },
    ],
  }));
  t.after(() => mf.dispose());
  const { PROBE } = await mf.getBindings("test-trigger");

  for (mode of ["match", "wrong-status", "wrong-type", "wrong-body", "trailing-body", "redirect", "stall"]) {
    await t.test(mode, async () => {
      const instance = await PROBE.create({
        id: mode,
        params: { url: "https://ignored.invalid/", method: "POST", body: "ignored", headers: { ignored: "1" } },
      });
      const deadline = Date.now() + 5_000;
      let result;
      do {
        result = await instance.status();
        if (["complete", "errored"].includes(result.status)) break;
        await setTimeout(25);
      } while (Date.now() < deadline);

      if (mode === "match") {
        assert.equal(result.status, "complete");
        assert.deepEqual(result.output, { status: 404, error: "not_found" });
      } else {
        assert.equal(result.status, "errored");
        assert.match(result.error?.message, mode === "stall" ? /timed out/i : /^unexpected_dispatch_response$/);
        assert.equal(result.output, null);
      }
      assert.deepEqual(calls.splice(0), [{
        url: "http://axon-count-dispatch.invalid/v3/count", method: "GET", body: null,
        headers: [["host", "axon-count-dispatch.invalid"]],
      }]);
      assert.equal(outbound, 0);
    });
  }
});

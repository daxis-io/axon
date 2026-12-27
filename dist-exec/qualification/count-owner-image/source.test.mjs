import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import { createHash } from "node:crypto";
import { test } from "node:test";
import { pinOwnerSources } from "./source.mjs";

test("the owner gate pins loaded bytes to the invocation head", async () => {
  const head = process.env.AXON_COUNT_QUALIFICATION_HEAD ??
    execFileSync("git", ["--no-replace-objects", "rev-parse", "HEAD"], { encoding: "utf8" }).trim();
  await assert.rejects(pinOwnerSources("0".repeat(40)), /pin the exact invocation checkout/);
  const { modules, lineage } = await pinOwnerSources(head);
  assert.equal(lineage.head, head);
  for (const { path, contents } of modules) {
    const file = path === "main.js" ? "owner.mjs" : path;
    const inputs = Object.entries(lineage.files).filter(([name]) => name.endsWith("/" + file));
    assert.equal(inputs.length, 1, "one Git input for module " + path);
    assert.deepEqual(inputs[0][1], {
      bytes: Buffer.byteLength(contents),
      sha256: createHash("sha256").update(contents).digest("hex"),
    });
  }
});

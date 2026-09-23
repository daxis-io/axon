import { readFileSync, writeFileSync, realpathSync } from "node:fs";
import { createHash } from "node:crypto";
import { execFileSync } from "node:child_process";
import { isAbsolute, resolve, dirname, basename, sep } from "node:path";
import { fileURLToPath } from "node:url";
const [python, study, output] = process.argv.slice(2);
if (
  !python ||
  !isAbsolute(python) ||
  !study ||
  !output ||
  process.argv.length !== 5
)
  throw new Error(
    "usage: analyze_qualification_pairs.mjs /absolute/python STUDY REPORT.json",
  );
const root = realpathSync(study);
const destination = resolve(
  realpathSync(dirname(resolve(output))),
  basename(output),
);
if (destination === root || destination.startsWith(root + sep))
  throw new Error("report must be outside the sealed study");
const plan = JSON.parse(readFileSync(resolve(root, "manifest.json"), "utf8"));
const statistics = new URL(
  "../../apps/axon-web/tests/worker-pool-benchmark-analysis.ts",
  import.meta.url,
);
const files = {
  python,
  node: process.execPath,
  cli: fileURLToPath(import.meta.url),
  statistics: fileURLToPath(statistics),
};
for (const [role, path] of Object.entries(files)) {
  if (
    createHash("sha256").update(readFileSync(path)).digest("hex") !==
    plan.analysis_sha256?.[role]
  )
    throw new Error(`analysis ${role} identity mismatch`);
}
const verified = JSON.parse(
  execFileSync(
    python,
    [
      "-I",
      "-B",
      fileURLToPath(new URL("./qualification_pairs.py", import.meta.url)),
      "--verify-study",
      root,
    ],
    { encoding: "utf8", maxBuffer: 16 * 1024 * 1024, env: {} },
  ),
);
const { analyzeOverheadPairs } = await import(statistics.href);
writeFileSync(
  destination,
  JSON.stringify(
    { ...analyzeOverheadPairs(verified.pairs), binding: verified.binding },
    null,
    2,
  ) + "\n",
  { flag: "wx" },
);

import assert from "node:assert/strict";
import {createHash} from "node:crypto";
import {appendFile, readFile, writeFile} from "node:fs/promises";
import {createRequire} from "node:module";
import {join} from "node:path";

const [deps, candidate, out, payload] = process.argv.slice(2);
const require = createRequire(join(deps, "package.json"));
const {Miniflare, convertV4MiniflareOptions} = require("miniflare");
const sha = b => createHash("sha256").update(b).digest("hex");
const json = async path => JSON.parse(await readFile(path));
const pinned = await json(join(out, "leaf-artifact.json"));
const packetBytes = await readFile(join(candidate, "one-partition/packet.json"));
assert.equal(sha(packetBytes), "ec7da79961d1dba07a05dbf107929e0b5daba178682a3ac161f8825931c39d6f");
const packet = JSON.parse(packetBytes);
const root = new URL(packet.root);
const artifact = join(payload, "scan-leaf/build");
const frontBytes = await readFile(join(payload, "front-door/src/synthetic-hosted.js"));
assert.equal(sha(frontBytes), pinned.front_door_sha256);
const modules = await Promise.all(pinned.provider_modules.map(async m => {
  const path = join(artifact, m.name);
  assert.equal(sha(await readFile(path)), m.sha256);
  return {path, type: m.content_type === "application/wasm" ? "CompiledWasm" : "ESModule"};
}));
modules.sort((a,b) => Number(b.type === "ESModule") - Number(a.type === "ESModule"));
const bridgeBytes = await readFile(new URL("./read-gate.mjs",import.meta.url));
modules.unshift({path:join(artifact,"read-gate.mjs"), contents:bridgeBytes.toString("utf8"), type:"ESModule"});
await writeFile(join(out,"read-gate-module.sha256"),sha(bridgeBytes)+"\n",{flag:"wx"});
const settlementBytes = await readFile(new URL("./observe-settlement.mjs",import.meta.url));
modules.push({path:join(artifact,"observe-settlement.mjs"), contents:settlementBytes.toString("utf8"), type:"ESModule"});
await writeFile(join(out,"settlement-module.sha256"),sha(settlementBytes)+"\n",{flag:"wx"});
const readGate = async request => {
  const phase = new URL(request.url).pathname.slice(1);
  const data = await request.json();
  const log = async (event) => appendFile(join(out,"worker-gate.jsonl"),JSON.stringify({
    event, at_ms:Date.now(), ...data
  })+"\n");
  await log(phase);
  if (phase === "range-ready" && await readFile(join(out,"arm-cancel")).catch(()=>null)) {
    const deadline = Date.now()+4000;
    await log("gate-held");
    while (!(await readFile(join(out,"release-"+data.query)).catch(()=>null))) {
      if (Date.now()>=deadline) { await log("harness-gate-expired"); return new Response(null,{status:504}); }
      await new Promise(r=>setTimeout(r,15));
    }
    await log("gate-open");
  }
  return new Response(null,{status:204});
};
const names = ["wasm-rows-a", "wasm-rows-b"];
const mf = new Miniflare(convertV4MiniflareOptions({
  host:"127.0.0.1", port:0, cf:false, telemetry:{enabled:false},
  workers:[{
    name:"front-door", compatibilityDate:"2026-11-01", modules:true,
    script:frontBytes.toString("utf8"), r2Buckets:{CONTROL:"rows-control"},
    bindings:{ALLOW_HOSTED:"1", SPEND_CAP_USD:"1", STOP_OWNER:"offline-fixture",
      CLOUDFLARE_ACCOUNT_ID:"0".repeat(32), OUTPUT_URI_PREFIX:"r2://rows-exchange/rows/",
      CONTROL_BUCKET:"rows-control", BUCKET_ALLOWLIST:`rows-exchange,rows-control,${root.hostname}`,
      TABLE_URI_PREFIX:packet.root},
  }, ...names.map(name => ({
    name, modulesRoot:artifact, modules, compatibilityDate:"2026-11-01",
    unsafeDirectSockets:[{host:"127.0.0.1",port:0}],
    r2Buckets:{TABLES:root.hostname, OUTPUT:"rows-exchange"},
    serviceBindings:{STOP_STATUS:{name:"front-door", entrypoint:"StopStatus"},READ_GATE:readGate},
    bindings:{TABLE_URI_PREFIX:packet.root, OUTPUT_URI_PREFIX:"r2://rows-exchange/rows/", OBSERVED_LEAF_SLOT:name,
      LEAF_SHARED_SECRET:"offline-fixture", MAX_CONCURRENT_SCANS:"1", MAX_BUFFERED_BYTES:"16777216"},
  }))],
}));
try {
  const table = await mf.getR2Bucket("TABLES", names[0]);
  const control = await mf.getR2Bucket("CONTROL", "front-door");
  const bytes = new Map();
  for (const o of packet.objects) {
    const body = await readFile(join(candidate, "one-partition/fixture", o.path));
    assert.equal(sha(body), o.sha256);
    bytes.set(o.path,body);
    await table.put(root.pathname.slice(1)+o.path, body);
  }
  const workers = await Promise.all(names.map(n=>mf.unsafeGetDirectURL(n)));
  workers.forEach(url=>assert.equal(url.hostname,"127.0.0.1"));
  assert.notEqual(workers[0].port,workers[1].port);
  const tasks = await Promise.all([0,1].map(async i => {
    const rawTask = await readFile(join(candidate, `paid-revenue-main-094ceaf/task-${i}.json`));
    const before = sha(rawTask);
    assert.equal(before, [
      "0fa21e04e3e2b991f04a6bae1abd71c999f51f8f8a24cc85be100898bc52778c",
      "c60dbfa182fe935c0dbc1dd68fcfabbdee74e33fb1e5d03cd1437901af616558"
    ][i]);
    const task = JSON.parse(rawTask);
    assert.deepEqual(task.files[0].row_groups,[{index:i,first_row_index:i*4,num_rows:4}]);
    assert.equal(task.table.snapshot_version,0);
    assert.equal(task.files[0].path,task.table.root_uri+"sales.parquet");
    assert.deepEqual(task.projection,["region","amount_cents"]);
    task.table.root_uri = packet.root;
    task.files[0].path = packet.root+"sales.parquet";
    task.aggregate = null;
    return {task,before};
  }));
  async function refusal(kind, secret, expectedStatus, errorCode) {
    const task = {...tasks[0].task, query_id:"control-" + kind, task_id:"control"};
    const reply = await fetch(new URL("/scan",workers[0]), {method:"POST",redirect:"error",signal:AbortSignal.timeout(2000),
      headers:{"content-type":"application/json","x-leaf-shared-secret":secret},body:JSON.stringify(task)});
    assert.equal(reply.status, expectedStatus);
    assert.equal((await reply.json()).error,errorCode);
    return {status:reply.status,error:errorCode};
  }
  const stoppedKey="rows/_ops/stop.json";
  await control.put(stoppedKey,"{}");
  const stopped=await refusal("stopped","offline-fixture",503,"stopped");
  await control.delete(stoppedKey);
  const unauthorized=await refusal("unauthorized","wrong",401,"unauthorized");
  const observed=(await readFile(join(out,"worker-gate.jsonl"),"utf8")).trim().split("\n").map(JSON.parse);
  const trials = {};
  for (const [kind,reply] of Object.entries({stopped,unauthorized})) {
    const events = observed.filter(x=>x.query==="control-"+kind);
    assert.deepEqual(events.map(x=>x.event),["leaf-terminal"]);
    assert.equal(events[0].settlement,"normal_return");
    assert.equal(events[0].status,reply.status);
    trials[kind] = {...reply, table_gets:events.filter(x=>x.event==="table-get").length,
      ranges:events.filter(x=>x.event==="table-get" && x.range!==null).length};
  }
  await writeFile(join(out,"leaf-controls.json"),JSON.stringify(trials)+"\n",{flag:"wx"});
  await writeFile(join(out,"bindings.json"), JSON.stringify(tasks.map(x=>x.task)), {flag:"wx"});
  const runtime = require("workerd");
  assert.equal(process.platform,"linux"); assert.equal(process.arch,"x64");
  assert.equal(require("miniflare/package.json").version,"5.20261127.1-beta");
  assert.equal(runtime.version,"1.20261127.1");
  await writeFile(join(out,"runtime.json"),JSON.stringify({
    node:{version:process.version,sha256:sha(await readFile(process.execPath))},
    miniflare:require("miniflare/package.json").version,
    workerd:{version:runtime.version,sha256:sha(await readFile(runtime.default))}
  },null,2)+"\n",{flag:"wx"});
  const gateway = await mf.ready;
  assert.equal(gateway.hostname,"127.0.0.1");
  await writeFile(join(out,"gateway.json"),JSON.stringify(Number(gateway.port)),{flag:"wx"});
  await writeFile(join(out,"ports.json"), JSON.stringify(workers.map(w=>Number(w.port))), {flag:"wx"});
  await new Promise(resolve => { process.once("SIGTERM",resolve); process.once("SIGINT",resolve); });
} finally {
  await mf.dispose();
}

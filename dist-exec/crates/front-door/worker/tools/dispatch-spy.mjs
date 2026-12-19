// Live loopback dispatch spies for the receiver's leaf and reducer endpoints. Each request is counted at callback
// entry, before any body I/O, so an upload that aborts mid-body is still counted. The body is drained with aborts
// and errors swallowed: a client abort is recorded as an observation, never as a crash. Every spy refuses with 503.
import { createServer } from "node:http";

export async function startDispatchSpy(t, names = ["leaf", "native"]) {
  const counts = Object.fromEntries(names.map(name => [name, []]));
  const endpoints = {};
  for (const name of names) {
    const server = createServer((req, res) => {
      const record = { method: req.method, path: req.url, bytes: 0, complete: false, closed: false, aborted: false };
      counts[name].push(record); // before any body I/O
      req.on("data", chunk => { record.bytes += chunk.length; });
      req.on("end", () => { record.complete = true; });
      // A response can be sent before the body finishes, and the request's own 'close' may then never fire. The
      // socket close is the reliable observation: an unfinished body at that point is an abort.
      req.socket?.once("close", () => { record.closed = true; record.aborted = !record.complete; });
      req.on("error", () => {}); // swallowed: a client abort is an observation, not a crash
      res.on("error", () => {});
      res.writeHead(503, { "content-type": "text/plain", "cache-control": "no-store" });
      res.end("refused by test stub");
      req.resume();
    });
    await new Promise((ok, fail) => server.once("error", fail).listen(0, "127.0.0.1", ok));
    t.after(() => new Promise(ok => { server.closeAllConnections(); server.close(() => ok()); }));
    endpoints[name] = `http://127.0.0.1:${server.address().port}/${name}`;
  }
  return {
    counts,
    endpoints,
    total: () => names.reduce((sum, name) => sum + counts[name].length, 0),
    reset: () => { for (const name of names) counts[name].length = 0; },
    // Proves each spy observes a real request before a no-dispatch claim relies on it.
    async selfCheck() {
      for (const endpoint of Object.values(endpoints)) {
        const response = await fetch(`${endpoint}/self-check`, {
          method: "POST", body: "self-check", signal: AbortSignal.timeout(3_000),
        });
        if (response.status !== 503) throw new Error(`spy answered ${response.status}, expected 503`);
        await response.arrayBuffer();
      }
      for (const name of names) {
        if (counts[name].length !== 1) throw new Error(`${name} spy did not observe its self-check`);
      }
      for (const name of names) counts[name].length = 0;
    },
  };
}

// Polls a condition until it holds or the absolute deadline passes.
export async function waitUntil(condition, budgetMs = 3_000) {
  const deadline = performance.now() + budgetMs;
  while (!condition()) {
    if (performance.now() >= deadline) throw new Error(`condition not met within ${budgetMs} ms`);
    await new Promise(ok => setTimeout(ok, 10));
  }
}

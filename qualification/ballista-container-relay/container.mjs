import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { once } from "node:events";
import { createServer as httpServer } from "node:http";
import { createServer as tcpServer } from "node:net";
import { hostname } from "node:os";
import { pathToFileURL } from "node:url";
import { setTimeout as sleep } from "node:timers/promises";
import grpc from "@grpc/grpc-js";
import protoLoader from "@grpc/proto-loader";

const { Shuffle } = grpc.loadPackageDefinition(
  protoLoader.loadSync(new URL("./shuffle.proto", import.meta.url).pathname),
).relay;
export const chunkSize = 64 * 1024;

function chunk(seed, index) {
  const word = Buffer.alloc(4);
  word.writeUInt32LE((seed * 65537 + index) >>> 0);
  return Buffer.alloc(chunkSize, word);
}

export function openClient(port) {
  return new Shuffle(`127.0.0.1:${port}`, grpc.credentials.createInsecure(), {
    "grpc.enable_retries": 0,
    "grpc-node.flow_control_window": 1024 * 1024,
  });
}

export function receive(
  client,
  request,
  { cancel = false, timeout = 120000, onChunk } = {},
) {
  const call = client.fetch(request, { deadline: Date.now() + timeout });
  const received = createHash("sha256");
  const expected = createHash("sha256");
  const started = performance.now();
  let count = 0;
  let size = 0;
  let peer;
  let error;
  call.on("metadata", (metadata) => {
    [peer] = metadata.get("relay-node");
  });
  call.on("error", (failure) => {
    error = failure.code;
  });
  call.on("data", ({ data }) => {
    expected.update(chunk(request.seed, count++));
    received.update(data);
    size += data.length;
    onChunk?.();
    if (cancel) call.cancel();
  });
  return new Promise((resolve, reject) => {
    call.on("status", (status) => {
      try {
        const sha256 = received.digest("hex");
        assert.equal(sha256, expected.digest("hex"));
        assert.equal(size, count * chunkSize);
        if (status.code === grpc.status.OK) assert.equal(count, request.chunks);
        if (status.code !== grpc.status.OK) assert.equal(error, status.code);
        resolve({
          peer,
          size,
          sha256,
          code: status.code,
          ms: Math.round(performance.now() - started),
        });
      } catch (error) {
        reject(error);
      }
    });
  });
}

async function listen(server, port, host) {
  server.listen(port, host);
  await once(server, "listening");
  return server.address().port;
}

export async function startNode(node, ports, host = "0.0.0.0") {
  const stats = {
    node,
    host: hostname(),
    reverse: 0,
    ready: false,
    local: 0,
    paired: 0,
    pairedPort: null,
    active: 0,
    peak: 0,
    cancelled: 0,
    started: 0,
    firstChunks: 0,
    completed: 0,
    clientChunks: 0,
  };
  let readyReverse;
  let running = false;
  let groupArrivals = 0;
  const sockets = new Set();
  function track(socket) {
    socket.setNoDelay();
    sockets.add(socket);
    socket.on("error", () => socket.destroy());
    socket.once("close", () => sockets.delete(socket));
  }
  const reverse = tcpServer((socket) => {
    track(socket);
    stats.reverse++;
    socket.once("close", () => {
      stats.reverse--;
      if (readyReverse === socket) {
        readyReverse = undefined;
        stats.ready = false;
      }
    });
    socket.once("readable", () => {
      // Peer HTTP/2 SETTINGS can arrive in the same TCP read as the enable byte.
      if (socket.read(1)?.[0] !== 2 || readyReverse) {
        socket.destroy();
        return;
      }
      socket.pause();
      readyReverse = socket;
      stats.ready = true;
    });
    socket.write(Uint8Array.of(1));
  });
  const local = tcpServer((socket) => {
    track(socket);
    if (!readyReverse) {
      socket.destroy();
      return;
    }

    const peer = readyReverse;
    readyReverse = undefined;
    stats.ready = false;
    stats.local++;
    stats.paired++;
    stats.pairedPort = socket.remotePort;
    socket.once("close", () => {
      stats.local--;
      peer.destroy();
    });
    peer.once("close", () => socket.destroy());
    socket.pipe(peer);
    peer.pipe(socket);
  });

  const grpcServer = new grpc.Server();
  grpcServer.addService(Shuffle.service, {
    async fetch(call) {
      const { chunks, seed, hold, group } = call.request;
      const abort = new AbortController();
      const cancelled = () => abort.abort();
      call.once("cancelled", cancelled);
      stats.active++;
      stats.started++;
      stats.peak = Math.max(stats.active, stats.peak);
      try {
        assert(chunks >= 1 && chunks <= 16384);
        // A bounded barrier proves that every concurrent RPC reached this server.
        const goal = group > 1 ? Math.ceil(++groupArrivals / group) * group : 0;
        for (let wait = 0; groupArrivals < goal; wait++) {
          assert(wait < 400, "Concurrent streams did not reach the peer");
          await sleep(5, undefined, { signal: abort.signal });
        }
        const metadata = new grpc.Metadata();
        metadata.set("relay-node", node);
        call.sendMetadata(metadata);
        for (let index = 0; index < chunks; index++) {
          if (call.cancelled) return;
          const more = call.write({ data: chunk(seed, index) });
          if (index === 0) {
            stats.firstChunks++;
            if (hold) await sleep(180000, undefined, { signal: abort.signal });
          }
          if (!more) await once(call, "drain", { signal: abort.signal });
        }
        stats.completed++;
        call.end();
      } catch (error) {
        if (!call.cancelled) call.destroy(error);
      } finally {
        call.off("cancelled", cancelled);
        stats.active--;
        if (call.cancelled) stats.cancelled++;
      }
    },
  });

  const grpcPort = await new Promise((resolve, reject) => {
    grpcServer.bindAsync(
      `${host}:${ports.grpc}`,
      grpc.ServerCredentials.createInsecure(),
      (error, port) => (error ? reject(error) : resolve(port)),
    );
  });
  const localPort = await listen(local, ports.local, "127.0.0.1");
  const reversePort = await listen(reverse, ports.reverse, host);
  const control = httpServer(async (request, response) => {
    const url = new URL(request.url, "http://container");
    try {
      let value;
      if (url.pathname === "/stats" || url.pathname === "/ready") {
        value = { ...stats, maxRssKiB: process.resourceUsage().maxRSS };
      } else if (url.pathname === "/run" && !running) {
        const mode = url.searchParams.get("mode");
        const modes = [
          "64",
          "1024",
          "concurrent",
          "cancel",
          "disabled",
          "kill",
        ];
        assert(modes.includes(mode), "Unknown test mode");
        const deadline = Number(url.searchParams.get("deadline") ?? 120000);
        assert(
          Number.isInteger(deadline) && deadline > 0 && deadline <= 240000,
        );
        running = true;
        const client = openClient(localPort);
        try {
          const width = ["concurrent", "cancel"].includes(mode) ? 16 : 1;
          const chunks = {
            64: 1024,
            1024: 16384,
            concurrent: 128,
            cancel: 128,
            kill: 2,
            disabled: 1,
          }[mode];
          const results = await Promise.all(
            Array.from({ length: width }, (_, seed) => {
              const cancel = mode === "cancel" && seed === 0;
              return receive(
                client,
                { chunks, seed, hold: cancel || mode === "kill", group: width },
                {
                  cancel,
                  onChunk: () => stats.clientChunks++,
                  timeout: ["kill", "disabled"].includes(mode)
                    ? 15000
                    : deadline,
                },
              );
            }),
          );
          value = { node, localPort, results };
        } finally {
          client.close();
          running = false;
        }
      } else {
        response.statusCode = 404;
        value = {};
      }
      response.setHeader("Content-Type", "application/json");
      response.end(JSON.stringify(value));
    } catch (error) {
      response.statusCode = 500;
      response.end(JSON.stringify({ error: String(error).slice(0, 250) }));
    }
  });
  const controlPort = await listen(control, ports.control, host);
  return {
    ports: {
      grpc: grpcPort,
      local: localPort,
      reverse: reversePort,
      control: controlPort,
    },
    stats,
    close: async () => {
      grpcServer.forceShutdown();
      for (const socket of sockets) socket.destroy();
      await Promise.all(
        [local, reverse, control].map(
          (server) =>
            new Promise((resolve, reject) =>
              server.close((error) => (error ? reject(error) : resolve())),
            ),
        ),
      );
    },
  };
}

if (import.meta.url === pathToFileURL(process.argv[1]).href) {
  await startNode(process.env.RELAY_NODE, {
    control: 8080,
    grpc: 50051,
    reverse: 50052,
    local: 50053,
  });
}

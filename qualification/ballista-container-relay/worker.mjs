import { DurableObject } from "cloudflare:workers";

const options = { allowHalfOpen: true, secureTransport: "off" };
const controlPort = 8080;
const reversePort = 50052;
const grpcPort = 50051;
const headerSize = 32;

function socketAt(endpoint, address) {
  const socket = endpoint.connect(address, options);
  socket.closed.catch(() => {});
  return socket;
}

function byteCounts(test) {
  if (!test?.startsWith("a-b-native-")) {
    return { towardServer: 0, towardClient: 0 };
  }
}

async function bridge(left, right, bytes, prefix) {
  if (!bytes && prefix?.length) {
    throw new Error("Native socket test received HTTP/2 bytes before arming");
  }
  const abort = new AbortController();
  const options = {
    signal: abort.signal,
    preventAbort: true,
    preventCancel: true,
    preventClose: true,
  };
  const pipe = async (source, target, direction, remainder) => {
    if (!bytes) return source.readable.pipeTo(target.writable, options);
    const reader = source.readable.getReader();
    const readable = new ReadableStream(
      {
        async pull(controller) {
          // Bytes read with the relay header belong at the front of the HTTP/2 stream.
          const { value, done } = remainder?.length
            ? { value: remainder }
            : await reader.read();
          remainder = undefined;
          if (done) controller.close();
          else {
            bytes[direction] += value.byteLength;
            controller.enqueue(value);
          }
        },
      },
      { highWaterMark: 0 },
    );
    try {
      await readable.pipeTo(target.writable, options);
    } finally {
      reader.releaseLock();
    }
  };
  const pipes = [
    pipe(left, right, "towardServer", prefix),
    pipe(right, left, "towardClient"),
  ];
  try {
    await Promise.race(pipes);
  } finally {
    abort.abort();
    // Terminate both sockets together rather than waiting for a cascaded half-close.
    const closing = Promise.allSettled([left.close(), right.close()]);
    await Promise.allSettled(pipes);
    await closing;
  }
}

async function expectByte(socket, byte) {
  const reader = socket.readable.getReader();
  try {
    const { value } = await reader.read();
    if (value?.length !== 1 || value[0] !== byte) {
      throw new Error("Missing TCP probe acknowledgement");
    }
  } finally {
    reader.releaseLock();
  }
}

async function write(socket, bytes, end = false) {
  const writer = socket.writable.getWriter();
  try {
    await writer.write(bytes);
    if (end) await writer.close();
  } finally {
    writer.releaseLock();
  }
}

async function readHeader(socket) {
  const reader = socket.readable.getReader();
  try {
    const header = new Uint8Array(headerSize);
    let size = 0;
    while (size < header.length) {
      const { value, done } = await reader.read();
      if (done) throw new Error("Truncated DO relay header");
      const count = Math.min(value.length, header.length - size);
      header.set(value.subarray(0, count), size);
      size += count;
      if (size === header.length) {
        const test = new TextDecoder().decode(header).trimEnd();
        if (!/^[a-z0-9-]+$/.test(test))
          throw new Error("Invalid DO relay header");
        return { test, remainder: value.subarray(count) };
      }
    }
  } finally {
    reader.releaseLock();
  }
}

export class Relay extends DurableObject {
  active = 0;

  async connect(incoming) {
    incoming.closed.catch(() => {});
    let test;
    let peer;
    let bytes;
    let stage = "do_header";
    this.active++;
    try {
      const header = await readHeader(incoming);
      test = header.test;
      bytes = byteCounts(test);
      if (test === "probe") {
        await write(incoming, Uint8Array.of(42), true);
        return;
      }

      stage = "peer_container_connect";
      peer = this.port(grpcPort);
      await peer.opened;
      this.log(test, "peer_container_open");

      stage = "peer_pipe";
      await bridge(incoming, peer, bytes, header.remainder);
    } catch (error) {
      this.log(test ?? "unidentified", stage, error);
      throw error;
    } finally {
      await Promise.allSettled([incoming.close(), peer?.close()]);
      this.active--;
      this.log(test ?? "unidentified", "destination_closed", undefined, bytes);
    }
  }

  port(port) {
    return socketAt(this.ctx.container.getTcpPort(port), `10.0.0.1:${port}`);
  }

  log(test, stage, error, bytes) {
    console.log(
      "relay-hop",
      JSON.stringify({
        node: this.ctx.id.name,
        test,
        stage,
        active: this.active,
        ...(bytes && { bytes }),
        ...(error && { error: String(error).slice(0, 250) }),
      }),
    );
  }

  async fetch(request) {
    const url = new URL(request.url);
    const [, node, action, test] = url.pathname.split("/");
    const container = this.ctx.container;
    if (action === "start") {
      if (!container.running) {
        container.start({ enableInternet: false, env: { RELAY_NODE: node } });
        await container.setInactivityTimeout(20 * 60 * 1000);
      }
      return Response.json({ running: container.running });
    }
    if (action === "kill") {
      const wasRunning = container.running;
      if (wasRunning) await container.destroy("relay spike stop");
      return Response.json({ wasRunning, running: container.running });
    }
    if (action === "state") {
      return Response.json({ running: container.running, active: this.active });
    }
    if (
      ["stats", "run", "ready", "direct", "release-cancel"].includes(action)
    ) {
      return this.ctx.container
        .getTcpPort(controlPort)
        .fetch(
          new Request(
            new URL(`/${action}${url.search}`, "http://container"),
            request,
          ),
        );
    }

    let reverse;
    let peer;
    const bytes = byteCounts(test);
    let stage = "start";
    this.active++;
    try {
      const destination = this.env.RELAY.getByName(node === "a" ? "b" : "a");
      if (action === "stub-probe") {
        stage = "do_stub_connect";
        peer = socketAt(destination, "probe:50051");
        await peer.opened;
        stage = "do_stub_write";
        await write(peer, new TextEncoder().encode("probe".padEnd(headerSize)));
        stage = "do_stub_read";
        await expectByte(peer, 42);
        this.log(action, "do_stub_probe_ok");
      } else {
        stage = "reverse_container_connect";
        reverse = this.port(reversePort);
        await reverse.opened;
        stage = "reverse_container_read";
        await expectByte(reverse, 1);
        this.log(test ?? action, "origin_container_open");
        if (action === "relay") {
          stage = "do_stub_connect";
          peer = socketAt(destination, `${test}:50051`);
          await peer.opened;
          this.log(test, "do_stub_open");
          stage = "do_header_write";
          await write(peer, new TextEncoder().encode(test.padEnd(headerSize)));
          stage = "origin_enable";
          await write(reverse, Uint8Array.of(2));
          stage = "origin_pipe";
          await bridge(reverse, peer, bytes);
        }
      }
      return Response.json({ ok: true });
    } catch (error) {
      this.log(test ?? action, stage, error);
      return Response.json(
        { stage, error: String(error).slice(0, 250) },
        { status: 502 },
      );
    } finally {
      await Promise.allSettled([reverse?.close(), peer?.close()]);
      this.active--;
      this.log(test ?? action, "origin_closed", undefined, bytes);
    }
  }
}

export default {
  fetch(request, env) {
    const path = new URL(request.url).pathname;
    if (path === "/") return new Response("local relay spike");
    if (
      !/^\/(a|b)\/(start|kill|state|ready|stats|run|direct|release-cancel|stub-probe|port-probe|relay\/[a-z0-9-]{1,32})$/.test(
        path,
      )
    ) {
      return new Response(null, { status: 404 });
    }
    return env.RELAY.getByName(path.split("/")[1]).fetch(request);
  },
};

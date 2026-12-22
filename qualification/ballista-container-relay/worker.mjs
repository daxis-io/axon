import { DurableObject } from "cloudflare:workers";

const options = { allowHalfOpen: true, secureTransport: "off" };
const controlPort = 8080;
const reversePort = 50052;
const grpcPort = 50051;

function socketAt(endpoint, address) {
  const socket = endpoint.connect(address, options);
  socket.closed.catch(() => {});
  return socket;
}

async function bridge(left, right) {
  const abort = new AbortController();
  const options = { signal: abort.signal };
  const pipes = [
    left.readable.pipeTo(right.writable, options),
    right.readable.pipeTo(left.writable, options),
  ];
  try {
    await Promise.race(pipes);
  } finally {
    abort.abort();
    await Promise.allSettled(pipes);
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

export class Relay extends DurableObject {
  active = 0;

  async connect(incoming) {
    incoming.closed.catch(() => {});
    const address = new URL(`tcp://${incoming.localAddress}`);
    if (address.hostname === "probe") {
      const writer = incoming.writable.getWriter();
      try {
        await writer.write(Uint8Array.of(42));
        await writer.close();
      } finally {
        writer.releaseLock();
      }
      return;
    }

    let peer;
    let stage = "peer_container_connect";
    this.active++;
    try {
      peer = this.port(grpcPort);
      await peer.opened;
      this.log(address.hostname, "peer_container_open");
      stage = "peer_pipe";
      await bridge(incoming, peer);
    } catch (error) {
      this.log(address.hostname, stage, error);
      throw error;
    } finally {
      await Promise.allSettled([incoming.close(), peer?.close()]);
      this.active--;
      this.log(address.hostname, "destination_closed");
    }
  }

  port(port) {
    return socketAt(this.ctx.container.getTcpPort(port), `10.0.0.1:${port}`);
  }

  log(test, stage, error) {
    console.log(
      "relay-hop",
      JSON.stringify({
        node: this.ctx.id.name,
        test,
        stage,
        active: this.active,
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
    if (["stats", "run", "ready"].includes(action)) {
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
    let stage = "start";
    this.active++;
    try {
      const destination = this.env.RELAY.getByName(node === "a" ? "b" : "a");
      if (action === "stub-probe") {
        stage = "do_stub_connect";
        peer = socketAt(destination, "probe:50051");
        await peer.opened;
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
          stage = "origin_enable";
          const writer = reverse.writable.getWriter();
          try {
            await writer.write(Uint8Array.of(2));
          } finally {
            writer.releaseLock();
          }
          stage = "origin_pipe";
          await bridge(reverse, peer);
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
      this.log(test ?? action, "origin_closed");
    }
  }
}

export default {
  fetch(request, env) {
    const path = new URL(request.url).pathname;
    if (path === "/") return new Response("local relay spike");
    if (
      !/^\/(a|b)\/(start|kill|state|ready|stats|run|stub-probe|port-probe|relay\/[a-z0-9-]+)$/.test(
        path,
      )
    ) {
      return new Response(null, { status: 404 });
    }
    return env.RELAY.getByName(path.split("/")[1]).fetch(request);
  },
};

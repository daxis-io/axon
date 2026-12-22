export async function observePorts(container) {
  return Object.fromEntries(
    await Promise.all(
      [15000, 15001, 15002, 15003].map(async (port) => {
        let socket;
        let timer;
        try {
          socket = container
            .getTcpPort(port)
            .connect(`127.0.0.1:${port}`, { secureTransport: "off" });
          void socket.closed.catch(() => {});
          const status = await Promise.race([
            socket.opened.then(() => "reachable"),
            new Promise((resolve) => {
              timer = setTimeout(() => resolve("error"), 750);
            }),
          ]);
          return [port, status];
        } catch (error) {
          return [
            port,
            /not listening|ECONNREFUSED|connection refused/i.test(String(error))
              ? "refused"
              : "error",
          ];
        } finally {
          clearTimeout(timer);
          if (socket) void socket.close().catch(() => {});
        }
      }),
    ),
  );
}

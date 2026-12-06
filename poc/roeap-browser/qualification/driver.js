async () => {
  const bytes = await (await fetch("/pkg/proof_bg.wasm")).arrayBuffer();
  const module = await WebAssembly.compile(bytes);
  const hex = (buffer) =>
    Array.from(new Uint8Array(buffer), (b) =>
      b.toString(16).padStart(2, "0"),
    ).join("");
  window.newWorker = () => {
    window.worker?.terminate();
    window.worker = new Worker("/observe.js", { type: "module" });
  };
  window.begin = (data) => {
    const started = performance.now();
    window.result = new Promise((resolve) => {
      let reply, delivery;
      const timer = setTimeout(
        () => resolve({ error: "worker timeout" }),
        45000,
      );
      worker.onerror = (e) => {
        clearTimeout(timer);
        resolve({ error: e.message });
      };
      worker.onmessage = ({ data }) => {
        if (!data.observation) {
          reply = data;
          delivery = performance.now() - started;
          return;
        }
        clearTimeout(timer);
        const { ipc, chunks, ...rest } = reply;
        const output = chunks || (ipc ? [Uint8Array.from(ipc)] : []);
        const parts = [];
        // Encode outside the timed delivery interval for independent PyArrow decoding.
        for (const part of output) {
          for (let i = 0; i < part.length; i += 32768) {
            parts.push(String.fromCharCode(...part.subarray(i, i + 32768)));
          }
        }
        resolve({
          ...rest,
          ...data.observation,
          delivery_ms: delivery,
          output: btoa(parts.join("")),
        });
      };
      worker.postMessage({ ...data, module });
    });
  };
  newWorker();
  return hex(await crypto.subtle.digest("SHA-256", bytes));
};

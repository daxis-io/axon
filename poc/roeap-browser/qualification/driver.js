async () => {
  const bytes = await (await fetch("/pkg/proof_bg.wasm")).arrayBuffer();
  const module = await WebAssembly.compile(bytes);
  const hex = (buffer) =>
    Array.from(new Uint8Array(buffer), (b) =>
      b.toString(16).padStart(2, "0"),
    ).join("");
  let generation = 0;
  let busy = false;
  function replaceWorker() {
    generation++;
    window.worker?.terminate();
    window.worker = new Worker("/observe.js", { type: "module" });
  }
  window.begin = (data) => {
    if (busy) throw new Error("Driver already has an active query");
    busy = true;
    const owner = window.worker;
    const workerGeneration = generation;
    const started = performance.now();
    window.result = new Promise((resolve) => {
      let reply, delivery;
      const done = (value) => {
        if (!busy || owner !== window.worker) return;
        busy = false;
        clearTimeout(timer);
        owner.onmessage = owner.onerror = null;
        if (value.unusable) replaceWorker();
        resolve({ ...value, worker_generation: workerGeneration });
      };
      const timer = setTimeout(
        () => done({ id: data.id, error: "worker timeout", unusable: true }),
        45000,
      );
      owner.onerror = (e) => {
        done({ id: data.id, error: e.message, unusable: true });
      };
      owner.onmessage = ({ data }) => {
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
        done({
          ...rest,
          ...data.observation,
          delivery_ms: delivery,
          output: btoa(parts.join("")),
        });
      };
      owner.postMessage({ ...data, module });
    });
  };
  replaceWorker();
  return hex(await crypto.subtle.digest("SHA-256", bytes));
};

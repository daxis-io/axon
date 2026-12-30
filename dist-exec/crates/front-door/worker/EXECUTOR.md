# Optional first-use initialization for a private Cloudflare executor

An executor Worker can use `src/pinned-executor.js` to move one synchronous
Wasm initialization into module evaluation. Importing the helper alone has
no effect. This changes no routes, bindings, browser entry points or defaults.

Call `createPinnedExecutor(instantiate)` once in the executor module with a
trusted zero-argument factory. Only capture immutable code and a statically
imported `WebAssembly.Module`. Construct the glue **inside** the factory.
Some wasm-bindgen wrappers return the previous instance on a second call to
`initSync`. Reusing such a wrapper would share mutable memory across requests.

This example assumes a static `module` and a bundle-specific `bind` that creates
fresh glue and directs every object read through its argument.

```js
import { createPinnedExecutor } from "./src/pinned-executor.js";

const take = createPinnedExecutor(() => {
  let read;
  const api = bind(input => {
    if (!read) throw new Error("executor is unbound");
    return read(input);
  });
  const exports = api.initSync({ module });
  return {
    api, exports,
    connect(transport) {
      if (read || typeof transport !== "function") throw new Error("invalid binding");
      read = transport;
    },
  };
});
```

The factory and Wasm start routine must perform no I/O and have no access to
request data, grants, bindings, clocks or credentials. The helper checks the
synchronous return contract. The host must audit the factory and imports for
these properties and ensure every invocation produces independent state.

Within an admitted request, call `const { value, primed } = take()` once.
The first successful handoff clears the module's slot before returning.
Later calls, including overlapping requests, construct fresh instances.
Connect only the authorized, verified snapshot transport to that request's
value. Keep cancellation, memory admission, pin validation, object range
checks and final disclosure authorization in force. Discard all references
after completion, cancellation or error. There is no pool or reset path.

If the initial constructor throws, the slot remains empty and `take()`
constructs on demand with `primed: false`. Request-time errors propagate
without retry. A malformed or asynchronous return is a programming error.

An unused slot costs up to one initialized instance per isolate. Count its
memory in the worker budget. Module evaluation can itself delay first use.
Compare end-to-end times, deployment startup and memory under concurrency
with the existing request-time path before opting in. The `primed` flag
records which path supplied the instance and says nothing about latency.

Run `node --test test/pinned-executor.test.mjs` from this directory.

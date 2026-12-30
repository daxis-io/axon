// Opt in from the private executor Worker only. The trusted factory must
// create fresh, unbound glue and memory from static assets on every call.
function validate(value) {
  if (value instanceof Promise) {
    // A regular function can still return a rejected promise. Observe it
    // before rejecting the synchronous factory contract.
    void value.catch(() => {});
  }
  if (!value || typeof value !== "object" || typeof value.then === "function") {
    throw new TypeError("expected a synchronous executor object");
  }
  return value;
}

function prime(instantiate) {
  let value;
  try {
    value = instantiate();
  } catch {
    // Some runtimes disallow initialization outside an active request.
    // Discard this attempt. Normal request-time failures must propagate.
    return undefined;
  }
  return validate(value);
}

export function createPinnedExecutor(instantiate) {
  if (typeof instantiate !== "function" || Object.prototype.toString.call(instantiate) !== "[object Function]") {
    throw new TypeError("expected a synchronous executor factory");
  }
  let ready = prime(instantiate);
  return function take() {
    if (ready === undefined) {
      return { value: validate(instantiate()), primed: false };
    }
    // Synchronous transfer. Never put a used or abandoned instance back.
    const value = ready;
    ready = undefined;
    return { value, primed: true };
  };
}

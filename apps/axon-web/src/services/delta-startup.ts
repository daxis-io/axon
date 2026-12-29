// Start only the static asset work for this Worker. No grant, query, object
// transport, instance or mutable Wasm memory is shared between executions.
export function startDeltaExecutor<Api, Module>(
  loadGlue: () => Promise<Api>,
  loadModule: () => Promise<Module>,
): () => Promise<[Api, Module]> {
  const assets = Promise.all([
    Promise.resolve().then(loadGlue),
    Promise.resolve().then(loadModule),
  ]);
  // A denied or abandoned authorization never consumes this promise. Observe
  // either failure immediately, but propagate the original error on admission.
  void assets.catch(() => {});
  return () => assets;
}

// Compile as bytes arrive without waiting for the grant or creating an
// instance. Preserve bindgen's Response fallback on other MIME types/runtimes.
export async function compileDeltaModule(response: Response) {
  if (!response.ok) throw new Error('Private Delta executor asset unavailable.');
  if (
    response.headers.get('content-type') === 'application/wasm' &&
    typeof WebAssembly.compileStreaming === 'function'
  ) {
    return WebAssembly.compileStreaming(response);
  }
  return response;
}

// Only call for an admitted query with a grant. The listing uses the original
// network transport, and the worker must not replace fetch until init finishes.
export async function prepareDeltaRead<Api, Module, Listing>(
  assets: () => Promise<[Api, Module]>,
  initialize: (api: Api, module: Module) => Promise<unknown>,
  list: () => Promise<Listing>,
): Promise<[Api, Listing]> {
  async function startFacade() {
    const [api, module] = await assets();
    await initialize(api, module);
    return api;
  }

  return Promise.all([startFacade(), list()]);
}

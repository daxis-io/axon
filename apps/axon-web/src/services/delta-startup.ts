// Only call for an admitted query with a grant. The listing uses the original
// network transport, and the worker must not replace fetch until init finishes.
export async function prepareDeltaRead<Api, Module, Listing>(
  loadGlue: () => Promise<Api>,
  loadModule: () => Promise<Module>,
  initialize: (api: Api, module: Module) => Promise<unknown>,
  list: () => Promise<Listing>,
): Promise<[Api, Listing]> {
  async function startFacade() {
    const [api, module] = await Promise.all([loadGlue(), loadModule()]);
    await initialize(api, module);
    return api;
  }

  return Promise.all([startFacade(), list()]);
}

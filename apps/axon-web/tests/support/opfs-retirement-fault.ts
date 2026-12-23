// Imported only into the faulted Chromium child worker by Playwright.
export const RETIREMENT_SAMPLE_PATH = '/__storage-replay-retirement-sample';

export function injectOpfsRetirementFault(mode: 'late' | 'pending'): void {
  const proto = FileSystemDirectoryHandle.prototype;
  const removeEntry = proto.removeEntry;
  let namespace: string | undefined;
  let deletion: Promise<void> | undefined;
  proto.removeEntry = async function (name, options) {
    if (options?.recursive && name === namespace && mode === 'late') {
      // Let the injected file delete complete before the real recursive delete.
      await deletion;
    }
    if (
      namespace !== undefined ||
      options?.recursive ||
      !name.startsWith('spill-') ||
      !/^[0-9a-f-]{36}$/.test(this.name)
    ) {
      return removeEntry.call(this, name, options);
    }
    namespace = this.name;
    const started = performance.now();
    deletion = (async () => {
      if (mode === 'late') {
        await new Promise((resolve) => setTimeout(resolve, 1070));
        await removeEntry.call(this, name, options);
      }
      const sample = new URL(RETIREMENT_SAMPLE_PATH, self.location.href);
      sample.searchParams.set('mode', mode);
      sample.searchParams.set('elapsed_ms', String(performance.now() - started));
      const response = await fetch(sample);
      if (response.status !== 204) throw new Error('retirement boundary sample failed');
      if (mode === 'pending') await new Promise<never>(() => {});
    })();
    return deletion;
  };
}

// Imported only into the faulted Chromium child worker by Playwright.
export type QuotaBoundary = {
  operation: 'FileSystemSyncAccessHandle.write';
  exception: 'QuotaExceededError';
  namespace: string;
  file: string;
  at: number;
  attempted_bytes: number;
  native_size_before: number;
};

export const QUOTA_SAMPLE_PATH = '/__storage-replay-quota-sample';

export function injectOpfsQuotaFault(): void {
  const namespaces = new WeakMap<FileSystemFileHandle, string>();
  const getFile = FileSystemDirectoryHandle.prototype.getFileHandle;
  FileSystemDirectoryHandle.prototype.getFileHandle = async function (name, options) {
    const file = await getFile.call(this, name, options);
    // Execution directories have UUID names. Leave capability probes and leases alone.
    if (name.startsWith('spill-') && /^[0-9a-f-]{36}$/.test(this.name)) {
      namespaces.set(file, this.name);
    }
    return file;
  };

  let fired = false;
  const proto = FileSystemFileHandle.prototype;
  const createAccess = proto.createSyncAccessHandle;
  proto.createSyncAccessHandle = async function () {
    const access = await createAccess.call(this);
    const namespace = namespaces.get(this);
    if (namespace === undefined) return access;

    const file = this.name;
    const write = access.write;
    access.write = function (bytes, options) {
      const size = access.getSize();
      if (!fired && size > 0 && options?.at === size && bytes.byteLength > 0) {
        fired = true;
        const boundary: QuotaBoundary = {
          operation: 'FileSystemSyncAccessHandle.write',
          exception: 'QuotaExceededError',
          namespace,
          file,
          at: options.at,
          attempted_bytes: bytes.byteLength,
          native_size_before: size,
        };
        // The Playwright route answers only after an independent page samples the native file.
        const sampleUrl = new URL(QUOTA_SAMPLE_PATH, self.location.href);
        sampleUrl.searchParams.set('boundary', JSON.stringify(boundary));
        const sample = new XMLHttpRequest();
        sample.open('GET', sampleUrl, false);
        sample.timeout = 30_000;
        sample.send();
        if (sample.status !== 204) throw new Error('quota boundary sample failed');
        throw new DOMException('injected quota failure at spill append', boundary.exception);
      }
      return write.call(access, bytes, options);
    };
    return access;
  };
}

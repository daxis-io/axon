// Serialized into the page. This times one small public DOM result, not paint or engine admission.
export function installPublicQueryTiming(options: {
  columns: string[];
  rows: (string | null)[][];
  timeoutMs: number;
}) {
  if (
    options.columns.length < 1 ||
    options.columns.length > 16 ||
    options.rows.length < 1 ||
    options.rows.length > 32 ||
    options.rows.some((row) => row.length !== options.columns.length) ||
    !Number.isSafeInteger(options.timeoutMs) ||
    options.timeoutMs < 1 ||
    options.timeoutMs > 180_000 ||
    '__axonQualificationPublicTiming' in window
  )
    throw new Error('invalid or duplicate public timing observation');
  type Receipt = {
    status: 'passed' | 'failed';
    error?: string;
    started_at_ms: number | null;
    public_dom_complete_at_ms?: number;
    public_running_seen: boolean;
    observer_disconnected: boolean;
    worker_observer_unchanged: boolean;
  };
  const originalWorkerListener = Worker.prototype.addEventListener;
  let started: number | null = null;
  let runningSeen = false;
  const state: { receipt: Receipt | null; cancel: () => void } = {
    receipt: null,
    cancel: () => finish('public observation cancelled'),
  };
  const observer = new MutationObserver(() => inspect());
  const timer = setTimeout(() => finish('public result deadline exceeded'), options.timeoutMs);
  function finish(error?: string, at?: number) {
    if (state.receipt) return;
    observer.disconnect();
    clearTimeout(timer);
    document.removeEventListener('click', clicked, true);
    window.removeEventListener('pagehide', navigated);
    state.receipt = {
      status: error ? 'failed' : 'passed',
      ...(error ? { error } : { public_dom_complete_at_ms: at }),
      started_at_ms: started,
      public_running_seen: runningSeen,
      observer_disconnected: true,
      worker_observer_unchanged: Worker.prototype.addEventListener === originalWorkerListener,
    };
  }
  const directText = (node: Element) =>
    Array.from(node.childNodes)
      .filter((child) => child.nodeType === Node.TEXT_NODE)
      .map((child) => child.textContent)
      .join('')
      .trim();
  function inspect() {
    const at = performance.now();
    if (started === null || state.receipt) return;
    const roots = document.querySelectorAll('.results');
    if (roots.length !== 1) return;
    const root = roots[0];
    const meta = root.querySelector('.res-meta');
    if (!meta) return;
    const spans = Array.from(meta.children).map((span) => span.textContent?.trim());
    if (spans.some((text) => ['failed', 'rejected', 'cancelled'].includes(text ?? '')))
      return finish('public query failed, rejected or cancelled');
    if (spans.includes('Running on Browser (WASM)')) runningSeen = true;
    const targets = meta.querySelectorAll('.tgt');
    const counts = spans.filter((text) => /\brows\+?$/.test(text ?? ''));
    if (
      !runningSeen ||
      targets.length !== 1 ||
      !targets[0].classList.contains('browser') ||
      targets[0].textContent?.trim() !== 'browser · wasm' ||
      counts.length !== 1 ||
      counts[0] !== `${options.rows.length} rows`
    )
      return;
    const tables = root.querySelectorAll('table.grid');
    if (tables.length !== 1 || tables[0].getClientRects().length === 0) return;
    if (
      root.querySelector('.pagestat')?.textContent?.trim() !==
      `1 – ${options.rows.length} of ${options.rows.length}`
    )
      return;
    const headers = Array.from(tables[0].querySelectorAll('thead th'));
    if (
      headers.length !== options.columns.length + 1 ||
      directText(headers[0]) !== '' ||
      headers.slice(1).some((header, i) => directText(header) !== options.columns[i])
    )
      return;
    const rows = Array.from(tables[0].querySelectorAll('tbody > tr'));
    if (
      rows.length !== options.rows.length ||
      rows.some((row) => row.getAttribute('aria-hidden') === 'true')
    )
      return;
    for (let i = 0; i < rows.length; i++) {
      const cells = Array.from(rows[i].children);
      if (
        cells.length !== options.columns.length + 1 ||
        cells.some((cell) => cell.tagName !== 'TD') ||
        cells[0].textContent?.trim() !== String(i + 1)
      )
        return;
      for (let j = 0; j < options.columns.length; j++) {
        const value = cells[j + 1].querySelector('.cell-null')
          ? null
          : cells[j + 1].textContent?.trim();
        if (value !== options.rows[i][j]) return;
      }
    }
    finish(undefined, at);
  }
  function clicked(event: Event) {
    const button =
      event.target instanceof Element
        ? event.target.closest('.run-group button.btn.primary')
        : null;
    if (!(button instanceof HTMLButtonElement) || button.disabled) return;
    if (started !== null && directText(button) === 'Cancel')
      return finish('public query cancelled');
    if (button.title !== 'Run query') return;
    if (started !== null) return finish('second Run click during public observation');
    started = performance.now();
    // Keep one bounded click listener until finalization to reject another Run.
    observer.observe(document, {
      subtree: true,
      childList: true,
      characterData: true,
      attributes: true,
    });
    inspect();
  }
  function navigated() {
    finish('page navigation during public observation');
  }
  document.addEventListener('click', clicked, true);
  window.addEventListener('pagehide', navigated);
  Object.defineProperty(window, '__axonQualificationPublicTiming', {
    configurable: true,
    value: state,
  });
  return state;
}

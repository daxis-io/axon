import { IDBFactory } from 'fake-indexeddb';
import { createElement } from 'react';
import { renderToStaticMarkup } from 'react-dom/server';
import { expect, it } from 'vitest';
import { replaceMetadataRecords } from '../../services/metadata.ts';
import { loadSaved } from '../../services/saved.ts';
import type { SavedQuery } from '../../services/types.ts';
import { selectActiveSqlTab, selectTabActions } from '../../state/hooks.ts';
import { createAxonClientStore, createMemoryClientStateStorage } from '../../state/store.ts';
import { SavedQueryList } from './Sidebar.tsx';

it('lists a saved query from an older build without a native badge and opens it in the browser', async () => {
  Object.defineProperty(globalThis, 'indexedDB', { configurable: true, value: new IDBFactory() });
  const sql = 'SELECT revenue\nFROM daily_revenue';
  await replaceMetadataRecords<SavedQuery>('saved', [
    { id: 'old', name: 'revenue', owner: 'you', edited: '10:30', target: 'native', sql },
  ]);
  const saved = await loadSaved();

  const markup = renderToStaticMarkup(createElement(SavedQueryList, { saved }));
  expect(markup).toContain('revenue');
  expect(markup).not.toMatch(/native|class="tgt/);

  const store = createAxonClientStore({ storage: createMemoryClientStateStorage() });
  selectTabActions(store.getState()).openSavedQuery(saved[0]!);
  expect(selectActiveSqlTab(store.getState())).toMatchObject({
    savedQueryId: 'old',
    sql,
    preferred: 'browser_wasm',
  });
});

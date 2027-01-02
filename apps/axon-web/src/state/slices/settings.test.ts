import {
  AccentColor,
  AppearanceDensity,
  AppearanceTheme,
} from '../../generated/config/protobuf/axon/config/v1/settings_pb.ts';
import { describe, expect, it } from 'vitest';
import {
  CLIENT_STATE_STORAGE_KEY,
  createAxonClientStore,
  createMemoryClientStateStorage,
} from '../store.ts';
import { selectDefaultTarget } from '../hooks.ts';
import {
  DEFAULT_APPEARANCE_SETTINGS,
  DEFAULT_EXECUTION_SETTINGS,
  accentColorToSetting,
  appearanceDensityToSetting,
  appearanceThemeToSetting,
} from './settings.ts';

describe('settings slice', () => {
  it('maps generated config defaults to app-local setting values', () => {
    expect(appearanceThemeToSetting(AppearanceTheme.LIGHT)).toBe('light');
    expect(appearanceDensityToSetting(AppearanceDensity.COMFORTABLE)).toBe('regular');
    expect(accentColorToSetting(AccentColor.BLUE)).toBe('#1F4FE0');

    const store = createAxonClientStore({ storage: createMemoryClientStateStorage() });
    expect(store.getState().settings.appearance).toEqual(DEFAULT_APPEARANCE_SETTINGS);
    expect(store.getState().settings.execution).toEqual(DEFAULT_EXECUTION_SETTINGS);
    expect(store.getState().settings.appearance).toEqual({
      theme: 'light',
      density: 'regular',
      accent: '#1F4FE0',
      uiFont: 'Geist',
      monoFont: 'Geist Mono',
    });
    expect(selectDefaultTarget(store.getState())).toBe('browser_wasm');
  });

  it('applies sparse appearance patches without replacing other appearance settings', () => {
    const store = createAxonClientStore({ storage: createMemoryClientStateStorage() });

    store.getState().settingsActions.updateAppearance({
      theme: 'dark',
      accent: '#0F9D74',
    });

    expect(store.getState().settings.appearance).toEqual({
      ...DEFAULT_APPEARANCE_SETTINGS,
      theme: 'dark',
      accent: '#0F9D74',
    });

    store.getState().settingsActions.setAppearanceValue('monoFont', 'JetBrains Mono');
    expect(store.getState().settings.appearance.monoFont).toBe('JetBrains Mono');
    expect(store.getState().settings.appearance.uiFont).toBe('Geist');
  });

  it.each(['auto', 'native'])('loads a stored %s default target as browser wasm', (target) => {
    const storage = createMemoryClientStateStorage({
      [CLIENT_STATE_STORAGE_KEY]: JSON.stringify({
        version: 1,
        state: {
          settings: { appearance: { theme: 'dark' }, execution: { defaultTarget: target } },
        },
      }),
    });
    const store = createAxonClientStore({ storage });

    expect(selectDefaultTarget(store.getState())).toBe('browser_wasm');
    expect(store.getState().settings.appearance.theme).toBe('dark');
  });

  it('persists settings and falls back to defaults when stored JSON is invalid', () => {
    const storage = createMemoryClientStateStorage();
    const first = createAxonClientStore({ storage });

    first.getState().settingsActions.updateAppearance({
      density: 'comfy',
      uiFont: 'IBM Plex Sans',
      monoFont: 'Fira Code',
    });

    const second = createAxonClientStore({ storage });
    expect(second.getState().settings).toEqual({
      appearance: {
        ...DEFAULT_APPEARANCE_SETTINGS,
        density: 'comfy',
        uiFont: 'IBM Plex Sans',
        monoFont: 'Fira Code',
      },
      execution: { defaultTarget: 'browser_wasm' },
    });

    storage.setItem(CLIENT_STATE_STORAGE_KEY, '{not valid json');
    const fallback = createAxonClientStore({ storage });
    expect(fallback.getState().settings.appearance).toEqual(DEFAULT_APPEARANCE_SETTINGS);
    expect(fallback.getState().settings.execution).toEqual(DEFAULT_EXECUTION_SETTINGS);
  });
});

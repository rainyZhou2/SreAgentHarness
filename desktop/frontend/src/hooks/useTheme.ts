import type { Settings } from "../bridge/types";
import { useEffect, useSyncExternalStore } from "react";

export type ThemePreference = "system" | "light" | "dark";
export type ResolvedTheme = "light" | "dark";

const STORAGE_KEY = "sre.ui.theme";

function readStoredTheme(): ThemePreference {
  try {
    const stored = window.localStorage.getItem(STORAGE_KEY);
    if (stored === "system" || stored === "light" || stored === "dark") {
      return stored;
    }
  } catch {
    // Ignore storage failures; fall back to the system theme.
  }
  return "system";
}

function mediaQuery(): MediaQueryList | null {
  if (typeof window === "undefined" || typeof window.matchMedia !== "function") {
    return null;
  }
  return window.matchMedia("(prefers-color-scheme: dark)");
}

function subscribeSystemTheme(onChange: () => void): () => void {
  const query = mediaQuery();
  if (!query) {
    return () => undefined;
  }
  query.addEventListener("change", onChange);
  return () => query.removeEventListener("change", onChange);
}

function getSystemTheme(): ResolvedTheme {
  return mediaQuery()?.matches ? "dark" : "light";
}

export function readThemePreference(): ThemePreference {
  return readStoredTheme();
}

export function useTheme() {
  const systemTheme = useSyncExternalStore<ResolvedTheme>(
    subscribeSystemTheme,
    getSystemTheme,
    () => "light",
  );
  const preference = useSyncExternalStore<ThemePreference>(
    (onChange) => {
      const handler = (event: StorageEvent) => {
        if (event.key === STORAGE_KEY) {
          onChange();
        }
      };
      window.addEventListener("storage", handler);
      window.addEventListener(STORAGE_KEY, onChange);
      return () => {
        window.removeEventListener("storage", handler);
        window.removeEventListener(STORAGE_KEY, onChange);
      };
    },
    readStoredTheme,
    () => "system",
  );

  const resolved: ResolvedTheme = preference === "system" ? systemTheme : preference;

  useEffect(() => {
    if (preference === "system") window.runtime?.WindowSetSystemDefaultTheme?.();
    else if (resolved === "dark") window.runtime?.WindowSetDarkTheme?.();
    else window.runtime?.WindowSetLightTheme?.();
  }, [preference, resolved]);

  useEffect(() => {
    document.documentElement.dataset.theme = resolved;
    document.documentElement.style.colorScheme = resolved;
  }, [resolved]);

  return { preference, resolved };
}

export function applyTheme(preference: ThemePreference): void {
  try {
    window.localStorage.setItem(STORAGE_KEY, preference);
  } catch {
    // Storage is best effort.
  }
  window.dispatchEvent(new Event(STORAGE_KEY));
  const resolved = preference === "system" ? getSystemTheme() : preference;
  document.documentElement.dataset.theme = resolved;
  document.documentElement.style.colorScheme = resolved;
}

export function restoreAppearance(settings: Settings) {
  document.documentElement.dataset.opaque = String(!!settings.no_glass);
  if (settings.theme !== "light" && settings.theme !== "dark") return;
  try {
    if (!window.localStorage.getItem(STORAGE_KEY)) applyTheme(settings.theme);
  } catch {
    applyTheme(settings.theme);
  }
}

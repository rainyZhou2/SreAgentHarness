import { useMutation, useQueryClient } from "@tanstack/react-query";

import { getAppBridge } from "../bridge/bridge";
import type { DesktopPreferences } from "../bridge/types";
import { useConnection } from "../features/connect/ConnectionContext";
import type { BootData } from "../features/connect/useBoot";
import { qk } from "../lib/queryKeys";
import { applyTheme, readThemePreference } from "./useTheme";

export function useDesktopPreferences() {
  const client = useQueryClient();
  const { settings } = useConnection();
  return useMutation({
    scope: { id: "desktop-preferences" },
    mutationFn: async (patch: Partial<DesktopPreferences>) => {
      const saved = client.getQueryData<BootData>(qk.boot())?.settings;
      const currentTheme = readThemePreference();
      const next: DesktopPreferences = {
        no_glass: saved?.no_glass ?? !!settings.no_glass,
        notify_off: saved?.notify_off ?? !!settings.notify_off,
        poll_seconds: saved?.poll_seconds || settings.poll_seconds || 8,
        theme: currentTheme === "system" ? "" : currentTheme,
        ...patch,
      };
      await getAppBridge().SetPreferences(next);
      return next;
    },
    onSuccess: (next, patch) => {
      if (patch.theme !== undefined) applyTheme(next.theme || "system");
      document.documentElement.dataset.opaque = String(next.no_glass);
      client.setQueryData<BootData>(
        qk.boot(),
        (boot) =>
          boot && {
            ...boot,
            settings: { ...boot.settings, ...next },
          },
      );
    },
  });
}

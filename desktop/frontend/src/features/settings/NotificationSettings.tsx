import { useState } from "react";

import { toDesktopError } from "../../bridge/errors";
import type { DesktopPreferences } from "../../bridge/types";
import { ErrorMessage } from "../../components/ui/ErrorState";
import { useDesktopPreferences } from "../../hooks/useDesktopPreferences";
import { useI18n } from "../../i18n/I18nProvider";
import { useConnection } from "../connect/ConnectionContext";

export function NotificationSettings() {
  const { t } = useI18n();
  const { settings } = useConnection();
  const save = useDesktopPreferences();
  const [prefs, setPrefs] = useState({
    no_glass: !!settings.no_glass,
    notify_off: !!settings.notify_off,
    poll_seconds: settings.poll_seconds || 8,
  });
  function change(patch: Partial<DesktopPreferences>) {
    const next = { ...prefs, ...patch };
    save.mutate(next, { onSuccess: () => setPrefs(next) });
  }
  const choices = [...new Set([5, 8, 15, 30, 60, prefs.poll_seconds])].sort((a, b) => a - b);
  return (
    <section className="settings-card">
      <fieldset className="desktop-options" disabled={save.isPending}>
        <label>
          <input
            type="checkbox"
            checked={!prefs.no_glass}
            onChange={(e) => change({ no_glass: !e.target.checked })}
          />
          {t("settings.glass")}
        </label>
        <label>
          <input
            type="checkbox"
            checked={!prefs.notify_off}
            onChange={(e) => change({ notify_off: !e.target.checked })}
          />
          {t("settings.notifications")}
        </label>
        <label>
          {t("settings.interval")}
          <select
            value={prefs.poll_seconds}
            onChange={(e) => change({ poll_seconds: Number(e.target.value) })}
          >
            {choices.map((seconds) => (
              <option key={seconds} value={seconds}>
                {seconds}
              </option>
            ))}
          </select>
        </label>
      </fieldset>
      {save.error && <ErrorMessage error={toDesktopError(save.error)} />}
    </section>
  );
}

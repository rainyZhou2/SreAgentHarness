import { useIsMutating, useQueryClient } from "@tanstack/react-query";
import { useState } from "react";

import { bridge } from "../../bridge/bridge";
import { toDesktopError, type DesktopError } from "../../bridge/errors";
import { Dialog } from "../../components/ui/Dialog";
import { ErrorMessage } from "../../components/ui/ErrorState";
import { Icon, type IconName } from "../../components/ui/Icon";
import { StatusBadge } from "../../components/ui/StatusBadge";
import { useDesktopPreferences } from "../../hooks/useDesktopPreferences";
import { qk } from "../../lib/queryKeys";
import type { BootData } from "../connect/useBoot";
import { useTheme, type ThemePreference } from "../../hooks/useTheme";
import { useI18n } from "../../i18n/I18nProvider";
import type { LocalePreference, MessageKey } from "../../i18n/messages";
import { useUiStore } from "../../state/uiStore";
import { ConnectScreen, remoteConnectionKey } from "../connect/ConnectScreen";
import { useConnection } from "../connect/ConnectionContext";
import { DiagnosticsPanel } from "./DiagnosticsPanel";
import { NotificationSettings } from "./NotificationSettings";
import { AccountPermissions } from "./AccountPermissions";
import { GovernancePanel } from "./GovernanceDialog";
import { ModelSettings } from "./ModelSettings";
import "./SettingsDialog.css";

type SettingsSection = "account" | "general" | "models" | "network" | "governance" | "about";

const languageOptions: Array<{ value: LocalePreference; label: MessageKey }> = [
  { value: "system", label: "settings.languageSystem" },
  { value: "en", label: "settings.languageEn" },
  { value: "zh", label: "settings.languageZh" },
];

const themeOptions: Array<{ value: ThemePreference; label: MessageKey }> = [
  { value: "system", label: "settings.themeSystem" },
  { value: "light", label: "settings.themeLight" },
  { value: "dark", label: "settings.themeDark" },
];

export function SettingsDialog({ initialSection }: { initialSection: "account" | "models" }) {
  const { t, preference, setPreference } = useI18n();
  const closeSettings = useUiStore((state) => state.closeSettings);
  const { settings, whoami, mode, offline } = useConnection();
  const { preference: theme } = useTheme();
  const preferences = useDesktopPreferences();
  const client = useQueryClient();
  const [section, setSection] = useState<SettingsSection>(initialSection);
  const [accountDialog, setAccountDialog] = useState<"connect" | "logout" | null>(null);
  const connecting = useIsMutating({ mutationKey: remoteConnectionKey }) > 0;
  const [leaving, setLeaving] = useState(false);
  const [leaveError, setLeaveError] = useState<DesktopError | null>(null);

  async function signOut() {
    setLeaving(true);
    setLeaveError(null);
    try {
      await bridge.disconnect();
      window.location.reload();
    } catch (error) {
      setLeaveError(toDesktopError(error));
      setLeaving(false);
    }
  }

  const [proxyURL, setProxyURL] = useState(settings.network?.proxy_url ?? "");
  const [caPath, setCaPath] = useState(settings.network?.ca_cert_path ?? "");
  const [networkError, setNetworkError] = useState<DesktopError | null>(null);
  const [networkNotice, setNetworkNotice] = useState<string | null>(null);
  const [savingNetwork, setSavingNetwork] = useState(false);
  const [testing, setTesting] = useState(false);
  const [diagnostics, setDiagnostics] = useState<Record<string, unknown> | null>(null);
  const [copiedPath, setCopiedPath] = useState(false);

  const roles = whoami?.roles ?? [];
  const admin = roles.includes("admin");
  const accountName =
    mode === "remote"
      ? whoami?.subject || whoami?.tenant || t("common.notAvailable")
      : t("connection.localWorkspace");
  const accountInitial = accountName.slice(0, 1).toUpperCase();
  const endpointOrPath =
    mode === "remote" ? settings.server_url || "" : settings.local_data_dir || "";

  const [languageError, setLanguageError] = useState<DesktopError | null>(null);
  const [savingLanguage, setSavingLanguage] = useState(false);
  async function changeLanguage(next: LocalePreference) {
    setLanguageError(null);
    setSavingLanguage(true);
    try {
      await bridge.setLanguage(next === "system" ? "" : next);
      setPreference(next);
    } catch (error) {
      setLanguageError(toDesktopError(error));
    } finally {
      setSavingLanguage(false);
    }
  }

  async function copyEndpointOrPath() {
    if (!endpointOrPath || !navigator.clipboard) {
      return;
    }
    try {
      await navigator.clipboard.writeText(endpointOrPath);
      setCopiedPath(true);
      window.setTimeout(() => setCopiedPath(false), 1600);
    } catch {
      setCopiedPath(false);
    }
  }

  async function saveNetwork() {
    setNetworkError(null);
    setNetworkNotice(null);
    try {
      setSavingNetwork(true);
      const network = { proxy_url: proxyURL.trim(), ca_cert_path: caPath.trim() };
      await bridge.setNetwork(network);
      client.setQueryData<BootData>(qk.boot(), (boot) => boot && {
        ...boot, settings: { ...boot.settings, network },
      });
      setDiagnostics(null);
      setNetworkNotice(t("settings.networkSaved"));
    } catch (cause) {
      setNetworkError(toDesktopError(cause));
    } finally {
      setSavingNetwork(false);
    }
  }

  async function testNetwork() {
    setTesting(true);
    setNetworkError(null);
    setNetworkNotice(null);
    setDiagnostics(null);
    try {
      setDiagnostics((await bridge.networkDiagnostics()) as Record<string, unknown>);
    } catch (cause) {
      setNetworkError(toDesktopError(cause));
    } finally {
      setTesting(false);
    }
  }

  const navItems: Array<{ key: SettingsSection; icon: IconName; label: string }> = [
    { key: "account", icon: "user", label: t("settings.accountSection") },
    { key: "general", icon: "sliders", label: t("settings.general") },
    { key: "models", icon: "cpu", label: t("models.title") },
    { key: "network", icon: "globe", label: t("settings.network") },
    { key: "about", icon: "pulse", label: t("settings.about") },
    ...(admin
      ? [{ key: "governance" as const, icon: "shield" as const, label: t("governance.title") }]
      : []),
  ];

  return (
    <Dialog icon="settings" title={t("settings.title")} onClose={closeSettings} wide className="dialog--settings">
      <div className="settings-layout">
        <nav className="settings-nav" aria-label={t("settings.title")}>
          {navItems.map((item) => (
            <button
              key={item.key}
              type="button"
              className="settings-nav__item"
              aria-current={section === item.key ? "page" : undefined}
              onClick={() => setSection(item.key)}
            >
              <span className="settings-nav__icon" aria-hidden="true">
                <Icon name={item.icon} size={15} />
              </span>
              <span>{item.label}</span>
            </button>
          ))}
        </nav>

        <div className="settings-content" data-section={section}>
          <div data-panel="account" className="settings-panel">
            <header className="settings-section-head">
              <h3>{t("settings.accountSection")}</h3>
              <p>{t("settings.connectionHint")}</p>
            </header>

            <div className="settings-profile">
              <span className="settings-profile__avatar" aria-hidden="true">
                {accountInitial}
              </span>
              <div className="settings-profile__body">
                <div className="settings-profile__title-row">
                  <strong>{accountName}</strong>
                  <StatusBadge
                    tone={offline ? "warning" : "positive"}
                    label={offline ? t("connection.offline") : t("connection.connected")}
                  />
                </div>
                <span className="settings-profile__sub">
                  {mode === "remote" ? t("connection.remoteMode") : t("connection.localMode")}
                  {whoami?.subject ? ` · ${whoami.subject}` : ""}
                </span>
              </div>
              <button type="button" className="btn btn-sm" onClick={() => setAccountDialog("connect")}>
                {t(mode === "local" ? "connection.switchToRemote" : "connection.edit")}
              </button>
              {mode === "remote" && (
                <button type="button" className="btn btn-sm" onClick={() => setAccountDialog("logout")}>
                  {t("connection.signOut")}
                </button>
              )}
            </div>

            <section className="settings-card" aria-labelledby="settings-connection-heading">
              <header className="settings-card__head">
                <span className="settings-card__icon" aria-hidden="true">
                  <Icon name="layers" size={16} />
                </span>
                <div>
                  <h3 id="settings-connection-heading">{t("settings.connection")}</h3>
                  <p>
                    {mode === "remote" ? t("connection.remoteHint") : t("connection.localHint")}
                  </p>
                </div>
              </header>

              <dl className="settings-kv">
                <div className="settings-kv__row">
                  <dt>{t("settings.mode")}</dt>
                  <dd>
                    <span className="chip">
                      {mode === "remote" ? t("connection.remoteMode") : t("connection.localMode")}
                    </span>
                  </dd>
                </div>

                {whoami?.subject ? (
                  <div className="settings-kv__row">
                    <dt>{t("settings.account")}</dt>
                    <dd className="mono">{whoami.subject}</dd>
                  </div>
                ) : null}

                {whoami?.tenant || settings.creds?.tenant ? (
                  <div className="settings-kv__row">
                    <dt>{t("settings.tenant")}</dt>
                    <dd className="mono">
                      {whoami?.tenant ?? settings.creds?.tenant ?? t("common.notAvailable")}
                    </dd>
                  </div>
                ) : null}

                <div className="settings-kv__row">
                  <dt>{t("settings.roles")}</dt>
                  <dd className="settings-role-list">
                    {roles.length === 0 ? (
                      <span>{t("composer.role.unknown")}</span>
                    ) : (
                      roles.map((role) => (
                        <span className="chip" key={role}>
                          {role}
                        </span>
                      ))
                    )}
                    <AccountPermissions />
                  </dd>
                </div>

                <div className="settings-kv__row settings-kv__row--stack">
                  <dt>
                    {mode === "remote" ? t("connection.serverUrl") : t("settings.dataLocation")}
                  </dt>
                  <dd>
                    <div className="settings-path-box">
                      <code className="mono">
                        {endpointOrPath || t("common.notAvailable")}
                      </code>
                      {endpointOrPath ? (
                        <button
                          type="button"
                          className="btn btn-ghost btn-sm settings-path-box__copy"
                          onClick={() => void copyEndpointOrPath()}
                        >
                          {copiedPath ? t("common.copied") : t("common.copy")}
                        </button>
                      ) : null}
                    </div>
                  </dd>
                </div>
              </dl>
            </section>
          </div>

          {section === "about" && <div data-panel="about"><DiagnosticsPanel /></div>}
          <div data-panel="general" className="settings-panel">
            <header className="settings-section-head">
              <h3>{t("settings.general")}</h3>
              <p>{t("settings.appliesImmediately")}</p>
            </header>

            <div className="settings-preferences">
              <section className="settings-card" aria-labelledby="settings-language-heading">
                <header className="settings-card__head">
                  <span className="settings-card__icon" aria-hidden="true">
                    <Icon name="globe" size={16} />
                  </span>
                  <div>
                    <h3 id="settings-language-heading">{t("settings.language")}</h3>
                    <p>{t("settings.languageHint")}</p>
                  </div>
                </header>
                <div
                  className="settings-options"
                  role="radiogroup"
                  aria-labelledby="settings-language-heading"
                >
                  {languageOptions.map((option) => (
                    <label key={option.value} className="settings-option">
                      <input
                        type="radio"
                        name="settings-language"
                        value={option.value}
                        checked={preference === option.value}
                        disabled={savingLanguage}
                        onChange={() => void changeLanguage(option.value)}
                      />
                      <span className="settings-option__label">{t(option.label)}</span>
                      <span className="settings-option__check" aria-hidden="true">
                        <Icon name="check" size={14} />
                      </span>
                    </label>
                  ))}
                </div>
              </section>

              {languageError && <ErrorMessage error={languageError} />}
              <section className="settings-card" aria-labelledby="settings-appearance-heading">
                <header className="settings-card__head">
                  <span className="settings-card__icon" aria-hidden="true">
                    <Icon name="sparkles" size={16} />
                  </span>
                  <div>
                    <h3 id="settings-appearance-heading">{t("settings.appearance")}</h3>
                    <p>{t("settings.appearanceHint")}</p>
                  </div>
                </header>
                <div
                  className="settings-options"
                  role="radiogroup"
                  aria-labelledby="settings-appearance-heading"
                >
                  {themeOptions.map((option) => (
                    <label key={option.value} className="settings-option">
                      <input
                        type="radio"
                        name="settings-theme"
                        value={option.value}
                        checked={theme === option.value}
                        disabled={preferences.isPending}
                        onChange={() => preferences.mutate({ theme: option.value === "system" ? "" : option.value })}
                      />
                      <span className="settings-option__label">{t(option.label)}</span>
                      <span className="settings-option__check" aria-hidden="true">
                        <Icon name="check" size={14} />
                      </span>
                    </label>
                  ))}
                </div>
              </section>
              {preferences.error && <ErrorMessage error={toDesktopError(preferences.error)} />}
              <NotificationSettings />
            </div>
          </div>

          <div data-panel="models" className="settings-panel">
            <header className="settings-section-head">
              <h3>{t("models.title")}</h3>
              <p>{t("models.hint")}</p>
            </header>
            <ModelSettings canEdit={admin} />
          </div>

          <div data-panel="network" className="settings-panel">
            <header className="settings-section-head">
              <h3>{t("settings.network")}</h3>
              <p>{t("settings.networkHint")}</p>
            </header>

            <section className="settings-card" aria-label={t("settings.network")}>
              <div className="settings-field-grid">
                <label className="field">
                  <span className="field-label">{t("settings.proxyUrl")}</span>
                  <input
                    className="input mono"
                    value={proxyURL}
                    onChange={(event) => setProxyURL(event.target.value)}
                    placeholder="http://proxy.example.com:8080"
                    spellCheck={false}
                  />
                </label>
                <label className="field">
                  <span className="field-label">{t("settings.caCertPath")}</span>
                  <input
                    className="input mono"
                    value={caPath}
                    onChange={(event) => setCaPath(event.target.value)}
                    placeholder="/etc/ssl/certs/enterprise-ca.pem"
                    spellCheck={false}
                  />
                </label>
              </div>
              {networkError ? <ErrorMessage error={networkError} /> : null}
              {networkNotice ? (
                <div className="settings-status-banner" data-tone="positive">
                  <Icon name="check-circle" size={15} />
                  <span>{networkNotice}</span>
                </div>
              ) : null}
              {diagnostics ? (
                <div
                  className="settings-status-banner"
                  data-tone={diagnostics.ok ? "positive" : "danger"}
                  role="status"
                >
                  <Icon name={diagnostics.ok ? "check-circle" : "shield"} size={15} />
                  <span>
                    {diagnostics.ok ? t("settings.networkOk") : t("settings.networkFailed")}
                    {typeof diagnostics.status === "number" ? ` · HTTP ${diagnostics.status}` : ""}
                    {typeof diagnostics.latency_ms === "number"
                      ? ` · ${diagnostics.latency_ms} ms`
                      : ""}
                    {typeof diagnostics.error === "string" ? ` · ${diagnostics.error}` : ""}
                  </span>
                </div>
              ) : null}
              <div className="settings-actions">
                <button
                  type="button"
                  className="btn btn-sm"
                  onClick={() => void testNetwork()}
                  disabled={testing || savingNetwork}
                >
                  {testing ? t("common.loading") : t("settings.testNetwork")}
                </button>
                <button
                  type="button"
                  className="btn btn-primary btn-sm"
                  disabled={testing || savingNetwork}
                  onClick={() => void saveNetwork()}
                >
                  {t("common.save")}
                </button>
              </div>
            </section>
          </div>

          <div data-panel="governance" className="settings-panel settings-panel--wide">
            <header className="settings-section-head">
              <h3>{t("governance.title")}</h3>
              <p>{t("settings.governanceHint")}</p>
            </header>
            {section === "governance" ? <GovernancePanel /> : null}
          </div>
        </div>
      </div>

      <footer className="settings-footer">

        <div className="settings-footer__actions">
          <button type="button" className="btn btn-primary" onClick={closeSettings}>
            {t("settings.dismiss")}
          </button>
        </div>
      </footer>
      {accountDialog && (
        <Dialog
          title={t(accountDialog === "logout" ? "connection.signOut" : mode === "local" ? "connection.switchToRemote" : "connection.edit")}
          icon="globe"
          onClose={() => setAccountDialog(null)}
          busy={leaving || connecting}
        >
          {accountDialog === "connect" ? (
            <ConnectScreen
              settings={mode === "local" ? null : settings}
              initialMode="remote"
              initialError={null}
              remoteOnly
              onRetryBoot={() => window.location.reload()}
            />
          ) : (
            <>
              <p className="note">{t("connection.signOutHint")}</p>
              {leaveError && <ErrorMessage error={leaveError} />}
              <div className="dialog-actions">
                <button type="button" className="btn" disabled={leaving} onClick={() => setAccountDialog(null)}>
                  {t("common.cancel")}
                </button>
                <button type="button" className="btn btn-primary" disabled={leaving} onClick={() => void signOut()}>
                  {t("connection.signOut")}
                </button>
              </div>
            </>
          )}
        </Dialog>
      )}
    </Dialog>
  );
}

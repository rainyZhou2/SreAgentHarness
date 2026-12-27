import { Icon } from "../../components/ui/Icon";
import { useSessionsQuery } from "../../hooks/useSessionsQuery";
import { toDesktopError } from "../../bridge/errors";
import { useDesktopPreferences } from "../../hooks/useDesktopPreferences";
import { useTheme } from "../../hooks/useTheme";
import { useI18n } from "../../i18n/I18nProvider";
import { useUiStore } from "../../state/uiStore";
import { useConnection } from "../connect/ConnectionContext";
import "./ConversationHeader.css";

export function ConversationHeader() {
  const { t } = useI18n();
  const { scope, mode, offline } = useConnection();
  const { resolved } = useTheme();
  const preferences = useDesktopPreferences();
  const showNotice = useUiStore((state) => state.showNotice);
  const dark = resolved === "dark";
  const currentSessionId = useUiStore((state) => state.currentSessionId);
  const workspaceView = useUiStore((state) => state.workspaceView);
  const setWorkspaceView = useUiStore((state) => state.setWorkspaceView);
  const setCurrentSession = useUiStore((state) => state.setCurrentSession);
  const sessions = useSessionsQuery(scope, true);
  const current = sessions.data?.sessions.find((session) => session.id === currentSessionId);
  const title = currentSessionId ? current?.title?.trim() || t("session.untitled") : t("sidebar.newChat");
  const switchLabel = t(dark ? "settings.themeLight" : "settings.themeDark");

  return (
    <header className="conversation-header">
      <div className="conversation-header__title">
        {currentSessionId && (
          <>
            <button
              type="button"
              className="conversation-header__home"
              onClick={() => setCurrentSession(null)}
              title={t("home.workspace")}
            >
              <Icon name="layout" />
              <span>{t("home.workspace")}</span>
            </button>
            <Icon name="chevron-right" size={13} />
          </>
        )}
        <strong title={title}>{title}</strong>
      </div>
      {currentSessionId && (
        <nav className="conversation-tabs" role="tablist" aria-label={t("sidebar.conversations")}>
          {(["conversation", "trace"] as const).map((tab) => (
            <button
              key={tab}
              type="button"
              role="tab"
              aria-selected={workspaceView === tab}
              className="conversation-tab"
              onClick={() => setWorkspaceView(tab)}
            >
              <Icon name={tab === "trace" ? "branch" : "chat"} size={14} />
              {t(`tabs.${tab}`)}
            </button>
          ))}
        </nav>
      )}
      <div className="conversation-header__meta">
        <span className="connection-status" data-offline={offline} role="status">
          {offline ? t("connection.offline") : t("connection.connected")}
          <span>{mode === "remote" ? t("connection.remote") : t("connection.local")}</span>
        </span>
        <button
          className="btn btn-sm btn-ghost"
          type="button"
          aria-label={switchLabel}
          title={switchLabel}
          disabled={preferences.isPending}
          onClick={() => preferences.mutate({ theme: dark ? "light" : "dark" }, {
            onError: (error) => showNotice(toDesktopError(error).message),
          })}
        >
          <Icon name={dark ? "sun" : "moon"} size={17} />
        </button>
      </div>
    </header>
  );
}

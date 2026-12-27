import { useMutation, useQuery } from "@tanstack/react-query";

import { desktopDiagnostics, exportDiagnostics } from "../../bridge/diagnostics";
import { toDesktopError } from "../../bridge/errors";
import { ErrorMessage } from "../../components/ui/ErrorState";
import { useI18n } from "../../i18n/I18nProvider";
import { useConnection } from "../connect/ConnectionContext";

export function DiagnosticsPanel() {
  const { locale, t } = useI18n();
  const zh = locale === "zh";
  const { scope, mode } = useConnection();
  const query = useQuery({
    queryKey: ["diagnostics", scope],
    queryFn: () => desktopDiagnostics(mode === "local"),
    retry: false,
    gcTime: 0,
  });
  const save = useMutation({ mutationFn: exportDiagnostics });
  const data = query.data;
  const info = data?.info;
  const server = info?.server;
  const error = query.error ?? save.error;

  return (
    <>
      <header className="settings-section-head">
        <h3>{t("settings.about")}</h3>
        <p>
          {zh
            ? "导出内容包含版本、健康状态、偏好和最近的客户端事件，不包含对话、连接地址或凭据。"
            : "Exports include versions, health, preferences and recent client events. Chats, endpoints and credentials are excluded."}
        </p>
      </header>
      {error && <ErrorMessage error={toDesktopError(error)} />}
      {info && server && (
        <dl className="settings-kv">
          <div className="settings-kv__row">
            <dt>SRE Harness</dt>
            <dd>
              {info.version} · {info.os}/{info.arch} · {info.go}
            </dd>
          </div>
          <div className="settings-kv__row">
            <dt>{zh ? "设置文件" : "Settings file"}</dt>
            <dd className="mono">{info.settings_path}</dd>
          </div>
          <div className="settings-kv__row">
            <dt>{t("connection.serverUrl")}</dt>
            <dd className="mono">{info.server_url}</dd>
          </div>
          <div className="settings-kv__row">
            <dt>{zh ? "认证方式" : "Authentication"}</dt>
            <dd>{info.auth_mode}</dd>
          </div>
          {data.status && (
            <div className="settings-kv__row">
              <dt>{zh ? "本地运行时" : "Local runtime"}</dt>
              <dd>{data.status.status}</dd>
            </div>
          )}
          <div className="settings-kv__row">
            <dt>{zh ? "服务健康" : "Service health"}</dt>
            <dd>
              {server.ok ? t("settings.networkOk") : t("settings.networkFailed")}
              {server.status != null && ` · HTTP ${server.status}`}
              {server.latency_ms != null && ` · ${server.latency_ms} ms`}
              {server.error && ` · ${server.error}`}
            </dd>
          </div>
        </dl>
      )}
      <div className="settings-actions">
        <button
          className="btn btn-sm"
          type="button"
          disabled={query.isFetching}
          onClick={() => void query.refetch()}
        >
          {query.isFetching ? t("common.loading") : zh ? "重新检查" : "Check again"}
        </button>
        <button
          className="btn btn-primary btn-sm"
          type="button"
          disabled={save.isPending}
          onClick={() => save.mutate()}
        >
          {zh ? "导出诊断信息" : "Export diagnostics"}
        </button>
      </div>
      {save.data && (
        <p className="mono" role="status">
          {save.data}
        </p>
      )}
      <h3>{zh ? "最近事件" : "Recent events"}</h3>
      {data && !data.logs.length && <p>{zh ? "暂无事件" : "No recent events"}</p>}
      <ol className="settings-events">
        {data?.logs.map(({ time, level, msg }, i) => (
          <li key={time + i}>
            <time dateTime={time}>{new Date(time).toLocaleString(locale)}</time> · {level} · {msg}
          </li>
        ))}
      </ol>
    </>
  );
}

import { useMutation } from "@tanstack/react-query";
import { useState } from "react";

import { toDesktopError } from "../../bridge/errors";
import { Dialog } from "../../components/ui/Dialog";
import { ErrorMessage } from "../../components/ui/ErrorState";
import { Icon, type IconName } from "../../components/ui/Icon";
import { StatusBadge } from "../../components/ui/StatusBadge";
import { useToolCatalog } from "../../hooks/useToolCatalog";
import { useI18n } from "../../i18n/I18nProvider";
import { useConnection } from "../connect/ConnectionContext";
import "./AccountPermissions.css";

const roleOrder = ["admin", "approver", "operator", "break_glass", "viewer", "service"] as const;
type KnownRole = typeof roleOrder[number];
type DisplayRole = KnownRole | "member" | "unknown";
const roleIcons: Record<DisplayRole, IconName> = {
  admin: "shield-check",
  approver: "check-circle",
  operator: "sliders",
  viewer: "eye",
  service: "cpu",
  break_glass: "shield-alert",
  member: "user",
  unknown: "shield-alert",
};

type ToolQuery = ReturnType<typeof useToolCatalog>;

function enabledCount(tools: ToolQuery) {
  if (!tools.data || tools.isError) return "—";
  const catalog = tools.data.tools;
  return `${catalog.filter((tool) => tool.enabled).length} / ${catalog.length}`;
}

export function AccountPermissions() {
  const { t } = useI18n();
  const [open, setOpen] = useState(false);
  return (
    <>
      <button type="button" className="btn btn-sm btn-ghost" onClick={() => setOpen(true)}>
        <Icon name="shield" size={14} />{t("composer.permissionDetails")}
      </button>
      {open && <PermissionDetails onClose={() => setOpen(false)} />}
    </>
  );
}

function PermissionDetails({ onClose }: { onClose: () => void }) {
  const { t } = useI18n();
  const { whoami, offline, reconnect, scope: connectionScope } = useConnection();
  const tools = useToolCatalog(connectionScope);
  const scope = whoami?.scope;
  const roles = [...new Set(whoami?.roles?.filter(Boolean))];
  const role: DisplayRole = offline || !roles.length
    ? "unknown"
    : roleOrder.find((key) => roles.includes(key)) ?? "member";
  const refresh = useMutation({
    mutationFn: async () => {
      await reconnect();
      await tools.refetch({ throwOnError: true });
    },
  });
  const restrictions = [
    { label: t("permissions.resources"), value: scope?.resources?.join(", ") },
    { label: t("permissions.risk"), value: scope?.max_risk },
    { label: t("permissions.eventSources"), value: scope?.event_sources?.join(", ") },
    { label: t("permissions.eventTypes"), value: scope?.event_types?.join(", ") },
  ];
  const catalog = tools.isError || offline ? undefined : tools.data;
  const restricted = catalog?.tools.filter((tool) => tool.allowed_by_profile === false).length;
  return (
    <Dialog title={t("composer.permissionTitle")} onClose={onClose} icon="shield" className="dialog--permission">
      <div className="permission-heading">
        <span className="permission-symbol" data-role={role}><Icon name={roleIcons[role]} size={22} /></span>
        <div>
          <strong>{whoami?.subject || t("common.unknown")}</strong>
          <p>{t("settings.tenant")} · {whoami?.tenant || t("permissions.unset")}</p>
        </div>
        <StatusBadge
          tone={offline ? "warning" : "positive"}
          label={t(offline ? "connection.offline" : "connection.connected")}
        />
      </div>
      <dl className="permission-fields">
        <div>
          <dt>{t("permissions.roles")}</dt>
          <dd>
            {roles.length ? roles.map((name) => {
              const key = roleOrder.find((item) => item === name);
              return (
                <span className="permission-role" key={name} title={name}>
                  <Icon name={key ? roleIcons[key] : "user"} size={14} />
                  {key ? t(`composer.role.${key}`) : name}
                </span>
              );
            }) : t("composer.role.unknown")}
          </dd>
        </div>
        {restrictions.map(({ label, value }) => value ? (
          <div key={label}><dt>{label}</dt><dd className="mono">{value}</dd></div>
        ) : null)}
        <div>
          <dt>{t("composer.permissionProfile")}</dt>
          <dd className="mono">{catalog ? catalog.profile || t("permissions.unset") : "—"}</dd>
        </div>
        <div>
          <dt>{t("composer.permissionTools")}</dt>
          <dd>
            {offline ? "—" : tools.isPending ? t("common.loading") : enabledCount(tools)}
            {restricted ? <span className="permission-limit"><Icon name="lock" size={13} />{t("permissions.restricted")} {restricted}</span> : null}
          </dd>
        </div>
      </dl>
      <p className="permission-notice">
        <Icon name="lock" size={15} />
        {offline ? t("permissions.offline") : role === "unknown" ? t("permissions.unknown") : t("composer.permissionNote")}
      </p>
      {refresh.error ? <ErrorMessage error={toDesktopError(refresh.error)} /> : tools.isError && !offline ? (
        <p className="note note--danger" role="alert">{t("permissions.toolsError")}</p>
      ) : null}
      <div className="permission-footer">
        <button
          type="button"
          className="btn btn-sm"
          disabled={refresh.isPending}
          onClick={() => refresh.mutate()}
        >
          <Icon name="refresh" size={14} />
          {t(refresh.isPending ? "common.loading" : "permissions.refresh")}
        </button>
        {refresh.isSuccess && role !== "unknown" && !tools.isError && (
          <span className="permission-updated" role="status">
            <Icon name="check" size={14} />{t("permissions.refreshed")}
          </span>
        )}
        <button type="button" className="btn btn-primary btn-sm" onClick={onClose}>
          {t("settings.dismiss")}
        </button>
      </div>
    </Dialog>
  );
}

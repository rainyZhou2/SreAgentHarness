import { useQuery } from "@tanstack/react-query";
import { useState } from "react";

import { bridge } from "../../bridge/bridge";
import { toDesktopError } from "../../bridge/errors";
import type { AuditEntry, Revocation, RoleBinding } from "../../bridge/types";
import { Dialog } from "../../components/ui/Dialog";
import { ErrorMessage } from "../../components/ui/ErrorState";
import { StatePanel } from "../../components/ui/StatePanel";
import { useI18n } from "../../i18n/I18nProvider";
import { formatDateTime } from "../../lib/format";
import { useConnection } from "../connect/ConnectionContext";
import "./GovernanceDialog.css";

type Tab = "audit" | "roles" | "revocations";

function useGovernanceQueries(scope: string, tab: Tab, enabled: boolean) {
  const audit = useQuery({
    queryKey: ["governance", "audit", scope],
    queryFn: () => bridge.listAudit(100),
    enabled: enabled && tab === "audit",
    staleTime: 10_000,
  });
  const roles = useQuery({
    queryKey: ["governance", "roles", scope],
    queryFn: () => bridge.listRoleBindings(),
    enabled: enabled && tab === "roles",
    staleTime: 30_000,
  });
  const revocations = useQuery({
    queryKey: ["governance", "revocations", scope],
    queryFn: () => bridge.listRevocations(100),
    enabled: enabled && tab === "revocations",
    staleTime: 30_000,
  });
  return { audit, roles, revocations };
}

export function GovernancePanel() {
  const { t, locale } = useI18n();
  const { scope, whoami, mode } = useConnection();
  const [tab, setTab] = useState<Tab>("audit");
  const isRemote = mode === "remote";
  const queries = useGovernanceQueries(scope, tab, isRemote);
  const admin = whoami?.roles?.includes("admin") ?? false;

  const active =
    tab === "audit" ? queries.audit : tab === "roles" ? queries.roles : queries.revocations;
  const skipped =
    tab === "audit"
      ? queries.audit.data?.skipped
      : tab === "roles"
        ? queries.roles.data?.skipped
        : queries.revocations.data?.skipped;
  const localBindings: RoleBinding[] = (whoami?.roles ?? []).map((role) => ({
    principal_id: whoami?.subject || "desktop",
    role,
    created_by: "local-runtime",
    created_at: "",
  }));

  return (
    <div className="governance-panel">
      <div className="governance-toolbar">
        <div className="governance-tabs" role="tablist">
          {(["audit", "roles", "revocations"] as Tab[]).map((value) => (
            <button
              key={value}
              type="button"
              role="tab"
              aria-selected={tab === value}
              className="governance-tab"
              onClick={() => setTab(value)}
            >
              {value === "audit"
                ? t("governance.audit")
                : value === "roles"
                  ? t("governance.roles")
                  : t("governance.revocations")}
            </button>
          ))}
        </div>
        {isRemote ? (
          <button
            type="button"
            className="btn btn-sm"
            onClick={() => void active.refetch()}
            disabled={active.isFetching}
          >
            {t("common.refresh")}
          </button>
        ) : null}
      </div>

      {!isRemote ? (
        tab === "roles" && localBindings.length > 0 ? (
          <>
            <StatePanel
              tone="info"
              icon="shield"
              title={t("governance.localModeTitle")}
              body={t("governance.localModeBody")}
              compact
            />
            <RolesTable bindings={localBindings} locale={locale} />
          </>
        ) : (
          <StatePanel
            tone="info"
            icon="shield"
            title={t("governance.localModeTitle")}
            body={t("governance.localModeBody")}
          />
        )
      ) : (
        <>
          {!admin ? <p className="note note--warning">{t("governance.adminOnly")}</p> : null}
          {active.isPending ? (
            <StatePanel tone="loading" title={t("governance.loading")} compact />
          ) : null}
          {active.isError ? (
            <div className="governance-alert" role="alert">
              <p className="note note--danger">{t("governance.error")}</p>
              <ErrorMessage error={toDesktopError(active.error)} />
              <button type="button" className="btn btn-sm" onClick={() => void active.refetch()}>
                {t("common.retry")}
              </button>
            </div>
          ) : null}
          {skipped ? <p className="note note--warning">{t("governance.partial")}</p> : null}

          {tab === "audit" && queries.audit.data ? (
            <AuditTable entries={queries.audit.data.entries} locale={locale} />
          ) : null}
          {tab === "roles" && queries.roles.data ? (
            <RolesTable bindings={queries.roles.data.bindings} locale={locale} />
          ) : null}
          {tab === "revocations" && queries.revocations.data ? (
            <RevocationsTable revocations={queries.revocations.data.revocations} locale={locale} />
          ) : null}
        </>
      )}
    </div>
  );
}

export function GovernanceDialog({ onClose }: { onClose: () => void }) {
  const { t } = useI18n();
  return (
    <Dialog title={t("governance.title")} onClose={onClose} wide>
      <GovernancePanel />
    </Dialog>
  );
}

function AuditTable({ entries, locale }: { entries: AuditEntry[]; locale: "en" | "zh" }) {
  const { t } = useI18n();
  if (entries.length === 0) {
    return (
      <StatePanel
        tone="empty"
        icon="shield"
        title={t("governance.empty")}
        body={t("settings.governanceHint")}
      />
    );
  }
  return (
    <div className="governance-table-wrap">
      <table className="governance-table">
        <thead>
          <tr>
            <th>{t("governance.time")}</th>
            <th>{t("governance.actor")}</th>
            <th>{t("governance.action")}</th>
            <th>{t("governance.resource")}</th>
            <th>{t("governance.outcome")}</th>
          </tr>
        </thead>
        <tbody>
          {entries.map((entry, index) => (
            <tr key={`${entry.occurred_at}-${entry.actor_id}-${entry.action}-${index}`}>
              <td>{formatDateTime(entry.occurred_at, locale)}</td>
              <td className="mono">{entry.actor_id}</td>
              <td className="mono">{entry.action}</td>
              <td className="mono">
                {entry.resource_type}
                {entry.resource_id ? ` / ${entry.resource_id}` : ""}
              </td>
              <td>
                <span className="chip" data-outcome={entry.outcome}>
                  {entry.outcome}
                </span>
              </td>
            </tr>
          ))}
        </tbody>
      </table>
    </div>
  );
}

function RolesTable({ bindings, locale }: { bindings: RoleBinding[]; locale: "en" | "zh" }) {
  const { t } = useI18n();
  if (bindings.length === 0) {
    return (
      <StatePanel
        tone="empty"
        icon="shield"
        title={t("governance.empty")}
        body={t("settings.governanceHint")}
      />
    );
  }
  return (
    <div className="governance-table-wrap">
      <table className="governance-table">
        <thead>
          <tr>
            <th>{t("governance.principal")}</th>
            <th>{t("governance.role")}</th>
            <th>{t("governance.createdBy")}</th>
            <th>{t("governance.time")}</th>
          </tr>
        </thead>
        <tbody>
          {bindings.map((binding) => (
            <tr key={`${binding.principal_id}-${binding.role}`}>
              <td className="mono">{binding.principal_id}</td>
              <td>
                <span className="chip">{binding.role}</span>
              </td>
              <td className="mono">{binding.created_by}</td>
              <td>{binding.created_at ? formatDateTime(binding.created_at, locale) : "—"}</td>
            </tr>
          ))}
        </tbody>
      </table>
    </div>
  );
}

function RevocationsTable({
  revocations,
  locale,
}: {
  revocations: Revocation[];
  locale: "en" | "zh";
}) {
  const { t } = useI18n();
  if (revocations.length === 0) {
    return (
      <StatePanel
        tone="empty"
        icon="shield"
        title={t("governance.empty")}
        body={t("settings.governanceHint")}
      />
    );
  }
  return (
    <div className="governance-table-wrap">
      <table className="governance-table">
        <thead>
          <tr>
            <th>{t("governance.time")}</th>
            <th>{t("governance.scope")}</th>
            <th>{t("governance.version")}</th>
            <th>{t("governance.actor")}</th>
            <th>{t("governance.reason")}</th>
          </tr>
        </thead>
        <tbody>
          {revocations.map((event) => (
            <tr key={event.id}>
              <td>{formatDateTime(event.created_at, locale)}</td>
              <td className="mono">
                {event.scope} / {event.scope_id}
              </td>
              <td>{event.version}</td>
              <td className="mono">{event.actor_id}</td>
              <td>{event.reason}</td>
            </tr>
          ))}
        </tbody>
      </table>
    </div>
  );
}

import { useQueryClient } from "@tanstack/react-query";
import { useState } from "react";

import { toDesktopError } from "../../bridge/errors";
import { ErrorMessage } from "../../components/ui/ErrorState";
import { Icon } from "../../components/ui/Icon";
import { StatePanel } from "../../components/ui/StatePanel";
import { StatusBadge } from "../../components/ui/StatusBadge";
import { useModelCatalog } from "../../hooks/useModelCatalog";
import { useI18n } from "../../i18n/I18nProvider";
import { modelDisplayName, presetFor, type ModelRecord } from "../../lib/modelCatalog";
import { qk } from "../../lib/queryKeys";
import { useUiStore } from "../../state/uiStore";
import { useConnection } from "../connect/ConnectionContext";
import { ModelEditorDialog } from "./ModelEditorDialog";
import "./ModelSettings.css";

export function ModelSettings({ canEdit }: { canEdit: boolean }) {
  const { t } = useI18n();
  const { scope } = useConnection();
  const queryClient = useQueryClient();
  const showNotice = useUiStore((state) => state.showNotice);
  const [editorOpen, setEditorOpen] = useState(false);
  const [editing, setEditing] = useState<ModelRecord | null>(null);
  const query = useModelCatalog(scope);
  const { catalog } = query;
  const current = catalog.current;
  const currentModel = current?.model ?? "";
  const configured = current?.tenant_configured ?? false;
  const currentRecord = catalog.models.find((model) => model.spec.model === currentModel);
  const isUnconfigured =
    !configured && (currentModel === "" || currentModel === "rule-based-sre");
  const currentLabel = isUnconfigured
    ? t("models.notConfigured")
    : currentRecord
      ? modelDisplayName(currentRecord.spec, presetFor(currentRecord.spec))
      : currentModel;

  function refresh() {
    void queryClient.invalidateQueries({ queryKey: qk.extensions(scope) });
    void queryClient.invalidateQueries({ queryKey: qk.slash(scope) });
  }

  function saved() {
    setEditorOpen(false);
    refresh();
    showNotice(t("models.saved"));
  }

  return (
    <div className="settings-models-stack">
      <div className="settings-model-current">
        <span className="settings-model-current__icon" aria-hidden="true">
          <Icon name="cpu" size={18} />
        </span>
        <div className="settings-model-current__body">
          <div className="settings-model-current__top">
            <span className="field-label">{t("models.current")}</span>
            <StatusBadge
              tone={configured ? "positive" : isUnconfigured ? "warning" : "info"}
              label={
                configured
                  ? t("models.configured")
                  : isUnconfigured
                    ? t("models.noModels")
                    : t("models.workspaceDefault")
              }
            />
          </div>
          <strong className="mono">{currentLabel}</strong>
        </div>
        <button
          type="button"
          className="btn btn-primary btn-sm"
          onClick={() => {
            setEditing(null);
            setEditorOpen(true);
          }}
          disabled={!canEdit}
        >
          <Icon name="plus" size={14} />
          {t("models.add")}
        </button>
      </div>

      {!canEdit ? <p className="note note--warning">{t("models.adminOnly")}</p> : null}
      {query.isError ? <ErrorMessage error={toDesktopError(query.error)} /> : null}

      {query.isPending ? (
        <StatePanel tone="loading" title={t("common.loading")} compact />
      ) : catalog.models.length === 0 ? (
        <StatePanel
          tone="empty"
          icon="cpu"
          title={t("models.none")}
          body={t("models.defaultHint")}
        />
      ) : (
        <div className="settings-model-list">
          {catalog.models.map((model) => {
            const preset = presetFor(model.spec);
            return (
              <button
                key={model.name}
                type="button"
                className="settings-model-row"
                onClick={() => {
                  setEditing(model);
                  setEditorOpen(true);
                }}
                disabled={!canEdit}
                title={t("models.edit")}
              >
                <span className="settings-model-row__mark" aria-hidden="true">
                  {preset.mark}
                </span>
                <span className="settings-model-row__main">
                  <span className="settings-model-row__title">
                    {modelDisplayName(model.spec, preset)}
                  </span>
                  <span className="note">
                    {preset.name} · {model.spec.model} · {model.name}
                    {model.spec.base_url ? ` · ${model.spec.base_url}` : ""}
                  </span>
                </span>
                <span className="settings-model-row__meta">
                  {model.spec.default ? (
                    <span className="chip chip--accent">{t("models.default")}</span>
                  ) : null}
                  <span className="chip">
                    {model.enabled ? t("models.enabled") : t("models.disabled")}
                  </span>
                </span>
              </button>
            );
          })}
        </div>
      )}

      <div className="settings-model-footnote">
        <Icon name="lock" size={13} />
        <span>
          {t("models.keyStored")} {t("models.defaultHint")}
        </span>
      </div>

      {editorOpen ? (
        <ModelEditorDialog
          model={editing ?? undefined}
          models={catalog.models}
          onClose={() => setEditorOpen(false)}
          onSaved={saved}
        />
      ) : null}
    </div>
  );
}

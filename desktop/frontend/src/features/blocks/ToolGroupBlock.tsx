import type { ToolGroupBlockData } from "../../bridge/types";
import { useI18n } from "../../i18n/I18nProvider";
import { useUiStore } from "../../state/uiStore";
import { Icon } from "../../components/ui/Icon";
import { StatusBadge } from "../../components/ui/StatusBadge";
import "./blocks.css";

export function ToolGroupBlock({
  data,
  runId,
}: {
  data: ToolGroupBlockData;
  runId: string;
}) {
  const { t } = useI18n();
  const openDrawer = useUiStore((state) => state.openDrawer);
  const count = data.step_count ?? data.step_ids.length;
  const failed = data.failed_count ?? 0;
  return (
    <button
      type="button"
      className="tool-group"
      onClick={() => openDrawer({ type: "tool-group", runId, block: data })}
    >
      <Icon name="sliders" />
      <span>{t("run.tools", { count })}</span>
      {failed > 0 && <StatusBadge tone="danger" label={t("run.toolsFailed", { count: failed })} />}
      <Icon name="chevron-right" />
    </button>
  );
}

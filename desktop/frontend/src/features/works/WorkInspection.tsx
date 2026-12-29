import { useQuery } from "@tanstack/react-query";
import { useMemo, useState } from "react";

import { getAppBridge } from "../../bridge/bridge";
import { assignedRuns, inspectRun } from "../../bridge/inspection";
import type { WorkHistory } from "../../bridge/workflow";
import { useI18n } from "../../i18n/I18nProvider";
import { qk } from "../../lib/queryKeys";
import { useConnection } from "../connect/ConnectionContext";

type Inspection = ReturnType<typeof inspectRun>;

function StepReview({ data }: { data: Inspection }) {
  const { t, locale } = useI18n();
  const zh = locale === "zh";
  const [index, select] = useState(data.steps.length - 1);
  const step = data.steps[index];
  return (
    <>
      {data.partial && <p className="note note--warning">{t("common.partialData")}</p>}
      <p className="note">
        {zh ? "运行版本" : "Run version"} {data.version} · {zh ? "已记录模型费用" : "Recorded model costs"} · {data.costs.length
          ? data.costs.map(([model, amount]) => ` ${model} ${amount} µUSD`).join(" · ")
          : t("common.unknown")}
      </p>
      {data.unknown !== 0 && <p className="note note--warning">
        {zh ? "用量未知的调用" : "Unmetered attempts"} · {data.unknown ?? t("common.unknown")}
      </p>}
      {step ? (
        <>
          <div className="works-filters">
            <button type="button" className="btn btn-sm" onClick={() => select(index - 1)} disabled={!index}>
              {zh ? "上一步" : "Previous step"}
            </button>
            <span>{index + 1} / {data.steps.length}</span>
            <button type="button" className="btn btn-sm" onClick={() => select(index + 1)} disabled={index + 1 === data.steps.length}>
              {zh ? "下一步" : "Next step"}
            </button>
          </div>
          <dl>
            <div><dt>#{step.seq} · {step.kind}</dt><dd>{step.name} · {step.status}</dd></div>
            <div><dt>{zh ? "计划节点" : "Plan node"}</dt><dd>{step.node ?? "—"}</dd></div>
            <div><dt>{zh ? "上下文快照" : "Context snapshot"}</dt><dd>{step.snapshot ?? "—"}</dd></div>
            <div><dt>{zh ? "记录结果" : "Recorded output"}</dt><dd>
              {step.recorded ? (zh ? "有" : "Present") : t("common.notAvailable")}
            </dd></div>
          </dl>
          {step.changed !== undefined && <p>
            {zh ? "与上次同一工具调用相比" : "Compared with the previous call to this tool"} ·{" "}
            <strong>{step.changed ? (zh ? "参数有变化" : "Arguments changed") : (zh ? "参数相同" : "Arguments unchanged")}</strong>
          </p>}
        </>
      ) : <p className="note">{t("trace.empty")}</p>}
    </>
  );
}

export function WorkInspection({ workID, generation, events }: {
  workID: string; generation: number; events: WorkHistory["events"];
}) {
  const { locale, t } = useI18n();
  const zh = locale === "zh";
  const { scope, offline } = useConnection();
  const runs = useMemo(() => assignedRuns(workID, events), [workID, events]);
  const [selected, choose] = useState("");
  const [active, inspect] = useState("");
  const runID = runs.has(selected) ? selected : Array.from(runs.keys()).at(-1) ?? "";
  const stage = runs.get(runID) ?? "";
  const open = active === runID && !!stage && !offline;
  const query = useQuery({
    queryKey: [...qk.runSteps(scope, runID), "inspection", workID, generation, stage],
    queryFn: async () => inspectRun(await getAppBridge().RunView(runID), workID, generation, stage, runID),
    enabled: open,
    retry: false,
    gcTime: 0,
    subscribed: open,
    refetchOnWindowFocus: false,
  });
  if (!runs.size) return null;
  return (
    <section className="works-handoff">
      <h4>{zh ? "只读调试" : "Read-only inspection"}</h4>
      <div className="works-filters">
        <select aria-label={zh ? "调查运行" : "Investigation run"} value={runID}
          onChange={(e) => { inspect(""); choose(e.target.value); }}>
          {Array.from(runs, ([id, stageID]) => <option key={id} value={id}>{stageID} · {id}</option>)}
        </select>
        <button type="button" className="btn btn-sm" disabled={offline} onClick={() => inspect(open ? "" : runID)}>
          {open ? (zh ? "收起记录" : "Close inspection") : (zh ? "查看运行" : "Inspect run")}
        </button>
      </div>
      {open && (query.isFetching ? <p>{t("common.loading")}</p> : query.isError ? (
        <p className="note note--warning" role="alert">
          {zh ? "无法获取匹配当前任务及代次的运行记录。" : "Run details unavailable for this Work and generation."}
        </p>
      ) : query.data && <StepReview key={`${runID}:${query.data.version}`} data={query.data} />)}
    </section>
  );
}

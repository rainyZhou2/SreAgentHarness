import { useQuery } from "@tanstack/react-query";
import { useMemo, useState } from "react";

import { getAppBridge } from "../../bridge/bridge";
import { assignedRuns, inspectRun, type Inspection } from "../../bridge/inspection";
import type { WorkHistory } from "../../bridge/workflow";
import { useI18n } from "../../i18n/I18nProvider";
import { qk } from "../../lib/queryKeys";
import { useConnection } from "../connect/ConnectionContext";

import { ForkExport, InspectionDetails } from "./InspectionDetails";
import "./WorkInspection.css";

function StepReview({ data, enter, history }: {
  data: Inspection; enter: (id: string) => void; history: WorkHistory;
}) {
  const { t, locale } = useI18n();
  const zh = locale === "zh";
  const [index, select] = useState(data.steps.length - 1);
  const step = data.steps[index];
  const actions = Object.values(history.plans).filter((a) => a.work_id === data.work_owner.work_id
    && a.generation === data.work_owner.generation && (!a.run_id || a.run_id === data.run_id));
  const [notice, message] = useState("");
  const [selectedNode, setNode] = useState("");
  function jump(to: number) {
    if (to < 0) {
      message(zh ? "没有可关联的已提交步骤。" : "No matching committed step.");
      return;
    }
    message("");
    setNode("");
    select(to);
  }
  function follow(ref: string) {
    jump(data.steps.findIndex((row) => row.calls.some((c) => c.ref === ref)));
  }
  function visit(id: string) {
    const to = data.steps.findIndex((row) => row.node === id);
    jump(to);
    setNode(id);
  }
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
      {actions.length > 0 && <ul>{actions.map((a) => (
        <li key={a.id}>
          {a.run_id ? (zh ? "运行关联动作" : "Run action") : (zh ? "本代任务动作" : "Work action in this generation")}
          {" · "}{a.stage_id} · {a.action_name} · {a.state ?? t("common.unknown")}
          {" · "}{a.dry_run || a.dispatch_class === "simulated" ? (zh ? "模拟派发" : "Simulated dispatch") :
            a.dispatch_class ?? t("common.unknown")}
          {a.approvals?.length ? <> · {zh ? "审批" : "Approvals"} · {a.approvals.map((x) => x.decision).join(" / ")}</> : null}
          {a.dispatched_at && <> · <time>{a.dispatched_at}</time></>}
          {a.effect_evaluation && <> · {zh ? "效果核验" : "Effect"} · {a.effect_evaluation.verdict}</>}
        </li>
      ))}</ul>}
      {data.plan && <>
        <b>{zh ? "计划图 · 代次" : "Plan graph · generation"} {data.plan.generation}</b>
        <div className="inspection-graph">
          {data.plan.nodes.map((node) => (
            <div key={node.id}>
              <button type="button" className="btn btn-sm" aria-label={`${zh ? "计划节点" : "Plan node"} ${node.id}`}
                aria-pressed={(selectedNode || step?.node) === node.id} onClick={() => visit(node.id)}>
                {node.id} · {node.kind} {node.status && `· ${node.status}`}
              </button>
              {node.executions.map((attempt) => (
                <button key={attempt.child_run_id} type="button" className="btn btn-sm"
                  onClick={() => enter(attempt.child_run_id)}>
                  {zh ? "子运行" : "Child run"} #{attempt.attempt} · {attempt.status}
                </button>
              ))}
              {node.next.map((target, i) => <span key={i}> → <button type="button" className="btn btn-sm"
                onClick={() => visit(target)}>{target}</button></span>)}
            </div>
          ))}
        </div>
      </>}
      {notice && <p role="status" className="note">{notice}</p>}
      {step ? (
        <>
          <b>{zh ? "证据时间线" : "Evidence timeline"}</b>
          <div className="inspection-timeline">
            {data.steps.map((row, i) => <button key={row.seq} type="button" className="btn btn-sm"
              onClick={() => jump(i)} aria-pressed={i === index}>
              #{row.seq} · {row.name || row.kind} · {row.status}
              <time>{row.updated_at}</time>
            </button>)}
          </div>
          <div className="works-filters">
            <button type="button" className="btn btn-sm" onClick={() => jump(index - 1)} disabled={!index}>
              {zh ? "上一步" : "Previous step"}
            </button>
            <span>{index + 1} / {data.steps.length}</span>
            <button type="button" className="btn btn-sm" onClick={() => jump(index + 1)} disabled={index + 1 === data.steps.length}>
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
          <InspectionDetails step={step} follow={follow} />
          <ForkExport key={step.seq} data={data} step={step} />
        </>
      ) : <p className="note">{t("trace.empty")}</p>}
    </>
  );
}

export function WorkInspection({ workID, generation, history }: {
  workID: string; generation: number; history: WorkHistory;
}) {
  const { locale, t } = useI18n();
  const zh = locale === "zh";
  const { scope, offline } = useConnection();
  const { events } = history;
  const runs = useMemo(() => assignedRuns(workID, events), [workID, events]);
  const [selected, choose] = useState("");
  const [active, inspect] = useState("");
  const [children, navigate] = useState<string[]>([]);
  const rootID = runs.has(selected) ? selected : Array.from(runs.keys()).at(-1) ?? "";
  const runID = children.at(-1) ?? rootID;
  const stage = runs.get(rootID) ?? "";
  const open = active === rootID && !!stage && !offline;
  const query = useQuery({
    queryKey: [...qk.runSteps(scope, runID), "inspection", workID, generation, stage],
    queryFn: async () => inspectRun(await getAppBridge().InspectRun(runID, workID, generation, stage), workID, generation, stage, runID),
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
        <select aria-label={zh ? "调查运行" : "Investigation run"} value={rootID}
          onChange={(e) => { inspect(""); navigate([]); choose(e.target.value); }}>
          {Array.from(runs, ([id, stageID]) => <option key={id} value={id}>{stageID} · {id}</option>)}
        </select>
        <button type="button" className="btn btn-sm" disabled={offline} onClick={() => inspect(open ? "" : rootID)}>
          {open ? (zh ? "收起记录" : "Close inspection") : (zh ? "查看运行" : "Inspect run")}
        </button>
        {open && <button className="btn btn-sm" type="button" disabled={query.isFetching} onClick={() => void query.refetch()}>
          {zh ? "刷新" : "Refresh"}
        </button>}
      </div>
      {open && children.length > 0 && <p>
        <button className="btn btn-sm" type="button" onClick={() => navigate(children.slice(0, -1))}>
          {zh ? "父运行" : "Parent run"}
        </button> · <code>{runID}</code>
      </p>}
      {open && (query.isFetching ? <p>{t("common.loading")}</p> : query.isError ? (
        <p className="note note--warning" role="alert">
          {zh ? "无法获取匹配当前任务及代次的运行记录。" : "Run details unavailable for this Work and generation."}
        </p>
      ) : query.data && <StepReview key={`${runID}:${query.data.version}`} data={query.data} history={history}
        enter={(id) => navigate([...children, id])} />)}
    </section>
  );
}

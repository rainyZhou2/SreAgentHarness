import { useMutation } from "@tanstack/react-query";
import { useState } from "react";
import { toDesktopError } from "../../bridge/errors";
import { serviceReliability, type WeeklyReport } from "../../bridge/reliability";
import { ErrorMessage } from "../../components/ui/ErrorState";
import { useI18n } from "../../i18n/I18nProvider";
import { en, type MessageKey } from "../../i18n/messages";
import { useConnection } from "../connect/ConnectionContext";

export default function ReliabilityPanel({ initial }: { initial: string }) {
  const [service, setService] = useState(initial);
  const { t } = useI18n();
  const { offline } = useConnection();
  const read = useMutation({ mutationFn: serviceReliability, retry: false });
  const ref = service.trim();
  return (
    <>
      <form onSubmit={(event) => {
        event.preventDefault();
        if (!read.isPending && !offline && ref) read.mutate(ref);
      }}>
        <input aria-label={t("review.service")} placeholder="service://prod/chat" required value={service}
          onChange={(event) => { setService(event.target.value); read.reset(); }} />
        <button type="submit" className="btn btn-sm" disabled={offline || !ref || read.isPending}>
          {read.isPending ? t("common.loading") : t("review.load")}
        </button>
      </form>
      {read.error && <ErrorMessage error={toDesktopError(read.error)} />}
      {!offline && read.data && read.data.service === ref && <ServiceReport report={read.data} />}
    </>
  );
}

function ServiceReport({ report: r }: { report: WeeklyReport }) {
  const { t, locale } = useI18n();
  const m = r.metrics;
  const format = (value: number | null | undefined, unit = "") =>
    value == null ? "—" : value.toLocaleString(locale, Number.isInteger(value) ? {} : { maximumSignificantDigits: 5 }) + unit;
  const rate = (value: number | null) => value == null ? "—" : format(value * 100, "%");
  const time = (value: string) => new Date(value).toLocaleString(locale);
  const affectedHours = (label: MessageKey, hours?: string[]) => hours?.length ? (
    <details>
      <summary>{t(label)} ({hours.length})</summary>
      <ul>{hours.map((hour) => <li key={hour}><time dateTime={hour}>{time(hour)}</time></li>)}</ul>
    </details>
  ) : null;
  const values: [MessageKey, string][] = [
    ["review.coverage", r.observed_hours + " / 168"],
    ["review.good", format(m.good_requests) + " / " + format(m.requests)],
    ["review.goodRate", rate(m.good_rate)],
    ["review.burn", format(r.budget.burn_rate, "×")],
    ["review.recent", format(r.last_hour_budget.burn_rate, "×")],
    ["review.remaining", format(r.budget.remaining)],
    ["review.forecast", format(r.capacity?.forecast_rps)],
    ["review.ready", format(r.capacity?.ready_rps)],
    ["review.reserve", format(r.capacity?.rollback_rps)],
    ["review.headroom", format(r.headroom_rps)],
    ["review.gpu", format(m.gpu_minutes)],
    ["review.cost", format(m.gpu_cost_usd_micros == null ? null : m.gpu_cost_usd_micros / 1e6)],
    ["review.unit", format(m.usd_per_good_request)],
    ["review.impact", format(m.impact_minutes)],
    ["review.reviewed", m.review ? m.review.reviewed + " / " + m.review.alerts : "—"],
    ["review.false", rate(m.false_positive_rate)],
    ["review.duplicates", format(m.review?.duplicate_alerts)],
    ["review.interventions", rate(m.intervention_rate)],
    ["review.repeats", m.review ? m.review.repeat_incidents + " / " + m.review.incidents : "—"],
    ["review.manual", format(r.toil_hours ? r.toil_seconds / 60 : null)],
    ["review.repeated", format(r.toil_hours ? r.repeated_tasks : null)],
  ];
  return (
    <>
      <time dateTime={r.from}>{time(r.from)} – {time(r.until)}</time>
      {r.risks.length > 0 && <ul>{r.risks.map((risk) => {
        const key = "review." + risk;
        return <li key={risk}><strong>{key in en ? t(key as MessageKey) : risk}</strong></li>;
      })}</ul>}
      <dl>{values.map(([label, value]) => <div key={label}><dt>{t(label)}</dt><dd>{value}</dd></div>)}</dl>
      {r.releases.length > 0 && <>
        <h4>{t("review.releases")}</h4>
        <ul>{r.releases.map((item) => <li key={item.change_id}>
          <code>{item.change_id}</code> · {rate(item.good_rate_delta)}
          {item.planned_at && <> · {t("review.planned")} {time(item.planned_at)}</>}
          {item.started_at && <> · {t("review.started")} {time(item.started_at)}</>}
          {affectedHours("review.regressedHours", item.regressed_hours)}
          {affectedHours("review.unpairedHours", item.unpaired_hours)}
        </li>)}</ul>
      </>}
      {r.tasks.length > 0 && <>
        <h4>{t("review.tasks")}</h4>
        <ul>{r.tasks.map((item) => <li key={item.operation}>
          <code>{item.operation}</code> · {item.count}× · {format(item.seconds / 60)} min
        </li>)}</ul>
      </>}
    </>
  );
}

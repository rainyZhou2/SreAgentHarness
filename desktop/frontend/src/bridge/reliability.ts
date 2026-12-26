import { z } from "zod";
import { getAppBridge } from "./bridge";
import { DataContractError } from "./errors";

const count = z.number().int().nonnegative();
const metric = z.number().finite().nullable();
const rate = z.number().min(0).max(1).nullable();
const time = z.string().datetime({ offset: true });
const report = z.object({
  service: z.string(),
  from: time,
  until: time,
  observed_hours: count,
  missing_hours: z.array(time).max(168),
  risks: z.array(z.string()),
  budget: z.object({ burn_rate: metric, remaining: metric }),
  last_hour_budget: z.object({ burn_rate: metric }),
  capacity: z.object({ forecast_rps: count, ready_rps: count, rollback_rps: count }).nullable(),
  headroom_rps: metric,
  metrics: z.object({
    requests: count, good_requests: count, good_rate: rate, gpu_minutes: metric, impact_minutes: metric,
    gpu_cost_usd_micros: metric, usd_per_good_request: metric, false_positive_rate: rate, intervention_rate: rate,
    review: z.object({
      alerts: count, reviewed: count, incidents: count, repeat_incidents: count, duplicate_alerts: count,
    }).nullable(),
  }),
  toil_hours: count, repeated_tasks: count, toil_seconds: count,
  tasks: z.array(z.object({ operation: z.string(), count, seconds: count })),
  releases: z.array(z.object({
    change_id: z.string(), planned_at: time.optional(), started_at: time.optional(), good_rate_delta: metric,
    regressed_hours: z.array(time).max(168).optional(), unpaired_hours: z.array(time).max(168).optional(),
  })),
});

export type WeeklyReport = z.infer<typeof report>;

export async function serviceReliability(service: string): Promise<WeeklyReport> {
  const result = report.safeParse(await getAppBridge().ServiceReliability(service));
  if (!result.success || result.data.service !== service ||
      result.data.observed_hours + result.data.missing_hours.length !== 168 ||
      Date.parse(result.data.until) - Date.parse(result.data.from) !== 168 * 3600_000) {
    throw new DataContractError("Invalid weekly reliability report");
  }
  return result.data;
}

import { z } from "zod";

const id = z.string().min(1);
const timestamp = z.string().datetime({ offset: true });
const status = z.object({ status: id });

export const incidentHandoffSchema = z.object({
  work_id: id,
  generation: z.number().int().positive(),
  projected_at: timestamp,
  recovery: status,
  rca: status,
  postmortem: status,
  handoff: z.object({
    checks: z.array(id),
    incomplete: z.boolean().optional(),
    actions: z.array(z.object({
      work_id: id,
      action_id: id,
      name: id,
      state: id,
      check: id,
    })).optional(),
    follow_ups: z.array(z.object({
      work_id: id,
      title: z.string(),
      status: id,
      owner: id.optional(),
      due: timestamp.optional(),
      overdue: z.boolean().optional(),
    })).optional(),
  }),
});

export type IncidentHandoff = z.infer<typeof incidentHandoffSchema>;

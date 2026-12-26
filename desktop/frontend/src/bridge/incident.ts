import { z } from "zod";

const id = z.string().min(1);
const timestamp = z.string().datetime({ offset: true });
const status = z.object({ status: id });

const seconds = z.number().finite().nonnegative().nullable();
const assignment = z.object({
  owner: id,
  since: timestamp,
  to: id.optional(),
  offer_id: id.optional(),
  deadline: timestamp.optional(),
}).refine((a) => !!a.to === !!a.offer_id && !!a.to === !!a.deadline);

export const incidentHandoffSchema = z.object({
  duty: z.object({
    generation: z.number().int().positive(),
    severity: id.optional(),
    roles: z.record(assignment),
    ack_due: timestamp.optional(),
    next_update: timestamp.optional(),
    first_symptom_at: timestamp.optional(),
    detected_at: timestamp.optional(),
    escalate_to: id,
    escalations: z.array(id).optional(),
    impact: z.object({
      affected: z.number().int().nonnegative(),
      total: z.number().int().positive(),
      region: id.optional(),
      customer_tier: id.optional(),
    }).optional(),
    notice: z.object({
      id, body: id, author: id, approver: id.optional(), attempts: z.number().int().nonnegative(),
      status: z.enum(["draft", "queued", "sending", "delivered", "failed", "unknown", "cancelled", "revoked"]),
    }).optional(),
  }).optional(),
  symptom_seconds: z.object({
    detection: seconds, acknowledgement: seconds, mitigation: seconds, sustained_recovery: seconds,
  }).optional(),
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

import { z } from "zod";
import { getAppBridge } from "./bridge";
import { DataContractError } from "./errors";

const report = z.object({
  version: z.string(),
  os: z.string(),
  arch: z.string(),
  go: z.string(),
  settings_path: z.string(),
  server_url: z.string(),
  auth_mode: z.string(),
  server: z.object({
    ok: z.boolean(),
    status: z.number().optional(),
    latency_ms: z.number().optional(),
    error: z.string().optional(),
  }),
});
const events = z.array(z.object({ time: z.string(), level: z.string(), msg: z.string() })).max(30);
const runtime = z.object({ status: z.string(), running: z.boolean() }).nullable();

export async function desktopDiagnostics(local: boolean) {
  const app = getAppBridge();
  const [info, logs, status] = await Promise.all([
    app.About(),
    app.RecentLog(30),
    local ? app.LocalStatus() : null,
  ]);
  const result = z.object({ info: report, logs: events, status: runtime }).safeParse({ info, logs, status });
  if (!result.success) throw new DataContractError("invalid desktop diagnostics");
  return result.data;
}

export async function exportDiagnostics() {
  const path = await getAppBridge().ExportDiagnostics();
  if (typeof path !== "string") throw new DataContractError("invalid export result");
  return path;
}

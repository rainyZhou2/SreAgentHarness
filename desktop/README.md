# SRE Harness desktop client

English | [中文](README.zh-CN.md)

SRE Harness uses [Wails v2](https://wails.io) and the system WebView. Run the bundled SQLite runtime on this device or connect with your team server account and roles.

<p align="center"><img src="../docs/images/desktop-workspace.png" alt="SRE Harness workspace with investigation templates, composer and session navigation" width="860"></p>

## Workspace

- Paste a log and choose a service, GPU inference, Kubernetes or change review template. Templates append to the draft. Press Enter to send, Shift+Enter for a new line or `/` to browse skills and tools.
- Use the shield beside the input to choose how tools run. **Auto-review** runs routine reads automatically and requests approval for changes, web access, sandbox code, external connectors and untrusted tools. **Ask for approval** pauses before each tool call. **Full access** requires confirmation and removes extra prompts for permitted tools. Mandatory server approvals, file permissions and network restrictions still apply.
- The selection applies to future messages in this chat. Switching chats or restarting restores Auto-review. Check roles, scope and tool policy under **Settings → Account → View effective permissions**. Older servers show **Server policy**.
- Press ⌘K or Ctrl+K to start a new chat. Switch between conversation and execution trace in the header. Select a tool group to inspect its steps, status, inputs and outputs.
- Open tasks, approvals, skills and tools, or memory from the sidebar. The header shows connection status and a theme switch. Open settings at the bottom left for account, language, models, network and governance. Available actions depend on server roles.
- Open **Skills & tools** to probe MCP servers, configure HTTP tools and search providers, or install playbooks from the gallery. Admins can edit extensions. Leave existing secret fields blank to keep the stored values. Team admins can also inspect plugins.
- The graph connects capabilities, services, memories and runs. Admins can manage declared relations. Use **Memory** to update preferences, review verified memories and evaluate cleanup suggestions.
- In an incident, use **Overview** to check change effect, service recovery and root cause separately. **Attribution** shows the server's assessment of each action. Approvals and resolution of uncertain effects require server permissions.
- In **Evidence**, search by source, ID or hypothesis. Filter for counterevidence or gaps to inspect both sides together. The observation interval, capture time and expiry have different meanings. Status reflects the server snapshot shown in the handoff.
- **Timeline** sorts the loaded task events, dispatches and goal evaluations by time. Filter by category or search for an ID or actor. The desktop request includes up to the first 500 events and 100 recent evaluations. Missing or limited history is flagged.
- Configure notifications, inbox refresh frequency and translucency under **General**. Check health or export client diagnostics under **About & diagnostics**.

## Build and run

Build with Go 1.26+, Node.js 22 and npm 10+.
- macOS: Xcode command line tools.
- Linux: `libgtk-3-dev` and `libwebkit2gtk-4.1-dev`.
- Windows: WebView2.

The build script installs locked frontend dependencies and builds the workspace without the Wails CLI.

```bash
# Local-capable build: bundle the SQLite-backed harness core.
./build.sh
./build.sh run
```

The app starts in **Local runtime** mode by default:

- the desktop process starts the bundled SQLite-backed harness core;
- the UI talks to it over loopback with a per-launch random token;
- no Docker, system PostgreSQL, NATS or terminal is needed;
- data lives under `<user config dir>/sre-harness-desktop/local/`:
  ```text
  local/
    harness.db          SQLite state, events and query indexes
    events/local/*.jsonl retained legacy audit archives, if present
    artifacts/
    logs/
  ```
- execution events, state changes and event cursors commit in one SQLite transaction. Schema v2 verifies and imports legacy JSONL events after taking a database snapshot; corrupt or incomplete histories stop the upgrade. Archives remain untouched, and new events are stored only in SQLite. `RebuildEventIndex` rebuilds SQLite lookup indexes without replaying archives. Older binaries refuse schema v2; downgrade requires stopping the runtime and restoring the pre-upgrade database plus its original archives, discarding post-backup changes.
- Local and team modes use the same `/api/extensions` API. The local runtime keeps models and extensions in SQLite.
- Local mode supports the full command set: pause/resume/cancel, approve/reject, provide input, retry, resolve unknown, replace pending input, override result, inject evidence and migrate profile. Version-guarded commands require `expected_version`; idempotency keys survive restarts; a rejected command leaves no partial state; cancel cascades to child runs and pending approvals.
- The same state surface is available offline: compaction summaries and pinned memory hits feed later steps, checkpoints are recorded per committed step and can be forked, step output revisions are queryable, and the memory, graph and evaluation APIs are served by the local store.
- stdio MCP servers stay disabled unless `HARNESS_MCP_ALLOW_STDIO=true`; loopback destinations are allowed by default, additional networks use `HARNESS_EXTENSIONS_ALLOW_NETWORKS`.

Choose **Settings → Account → Use remote server**. Sign in with a bearer token, SSO or development headers (local development only). A successful switch stops the local runtime and reloads the workspace. Save unsent drafts first.

## Browser preview

The same binary can serve the UI to a browser instead of opening a window. This is useful for UI work and automated checks. It binds to loopback only.

```bash
SRE_DESKTOP_PREVIEW=127.0.0.1:34115 "build/bin/SRE Harness.app/Contents/MacOS/sre-harness-desktop"
```

Then open http://127.0.0.1:34115/.

## Layout

| Path | Purpose |
|---|---|
| `main.go` | Wails window and options; switches to preview mode when `SRE_DESKTOP_PREVIEW` is set |
| `app.go` | methods bound to the UI (`window.go.main.App.*`): sessions, transcript, send, run view, commands, live watch; all HTTP happens in Go |
| `inbox.go` | chat search, rename, archive, delete and Markdown export; the approvals inbox and system notifications |
| `harness/` | dependency-free `/api` client: auth headers, idempotency keys, errors, SSE parsing with resume |
| `preview.go` | browser preview bridge (`/__call/<Method>`, `/__events`) |
| `frontend/src/` → `frontend/bundle/` | Default React and TypeScript workspace built by Vite |

## Tests

```bash
(cd frontend && npm ci && npm test && npm run build)
go test ./...
```

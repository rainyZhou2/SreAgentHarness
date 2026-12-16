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
- Use the classic interface to register MCP servers, edit HTTP tools and skills, or browse plugins, the gallery and the graph. Quit the app first, then run the same macOS bundle as shown below. The next normal launch restores the new workspace.

```bash
DESKTOP_UI=legacy "build/bin/SRE Harness.app/Contents/MacOS/sre-harness-desktop"
```

<details>
<summary>Classic interface guide</summary>

- **Chats** (sidebar): your conversations, most recently used first. A dot marks chats where the agent is working. **New chat** starts one from your first message, and the suggestions help you start. The search box filters chats by title, and **Archived** switches to archived chats. Each chat's ⋯ menu (also in the chat header) can **rename**, **archive**/unarchive, **export as Markdown** (question, tool calls and answer per turn) and **delete** it. Click the title in the header to rename the chat.
- **Replies**: each message you send becomes a turn; the agent answers it with a run. A reply shows:
  - a **work log**, open while working and collapsed to "Worked for 9s · 2 tool calls" when done:
    - memory search;
    - reasoning summaries, with streamed model text while it thinks;
    - tool calls (name, arguments, status) that you can click open to see the output;
  - an **answer** (light Markdown) and **hypotheses** with status and confidence;
  - run id, model calls and tokens.
- **Approvals inline**: when a tool needs approval, its card shows the risk class, target, expiry and action hash, with **Approve** and **Reject** (with an optional reason).
- **Approvals inbox**: the sidebar's **Approvals** lists pending approvals from every chat in the tenant, with a count badge. You can approve or reject them there, or open the chat. The app checks every few seconds and posts a macOS notification for each new approval; clicking the notification opens the inbox. macOS asks once for notification permission.
- **Composer**: Enter sends and Shift+Enter adds a new line. Enter that confirms an IME candidate (Chinese input) does not send. While the agent works:
  - new messages are queued and run in order;
  - ■ stops the current reply;
  - **Pause** and **Resume** are available under the reply.

  Typing `/` opens a picker: skills (`/<skill>` turns a manual skill on for this chat) and tools (inserts `use <tool> {…}` with the tool's arguments filled in from its schema). ↑/↓ moves, Enter or Tab picks, and Esc closes the picker.
- **Customize**: the tenant's runtime extensions, in five tabs.
  - **Model**: the tenant's model. Use Anthropic (model and effort) or an OpenAI-compatible endpoint (base URL and model). **Test** sends a short request before saving. The top of the tab shows the model that new runs use. With a model set, the agent chooses tools itself.
  - **MCP servers**: add a server by URL and headers, then *Connect & list tools*. Tick the tools the agent may call and give each a risk class (R0–R3) and an optional target argument.
  - **HTTP tools**: endpoint, method, risk and input schema.
  - **Skills**: Markdown playbooks added to the system prompt, either *always* or *manual* (only in chats that mention `/<name>`).
  - **Tools**: everything a run can be offered, with its source, risk and whether the default profile allows it.

  Reading needs the viewer role, changes need admin. Header values and API keys are write-only: leave them blank to keep the saved value. In a chat, `use <tool> {json}` asks the agent to call a tool.
- **Plugins**: the server's plugin inventory (needs the admin role).

The server enforces every permission. Commands carry the run's current `expected_version`, so a stale view gets `409` rather than acting on old state.

</details>

## Build and run

Build with Go 1.26+, Node.js 22 and npm 10+.
- macOS: Xcode command line tools.
- Linux: `libgtk-3-dev` and `libwebkit2gtk-4.1-dev`.
- Windows: WebView2.

The build script installs locked frontend dependencies and enables `nextui`. Use `DESKTOP_UI=legacy ./build.sh` for a classic-only build without Node.js. Both builds work without the Wails CLI.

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
| `frontend/src/` → `frontend/dist-next/` | Default React and TypeScript workspace built by Vite |
| `frontend/dist/` | Classic interface, also used by Go builds without the `nextui` tag |

## Tests

```bash
(cd frontend && npm ci && npm test && npm run build)
go test ./...
go test -tags nextui ./...
```

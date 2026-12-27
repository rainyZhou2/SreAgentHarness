# SRE Harness desktop workspace

Run `npm ci && npm run build` before Go commands in `desktop/`. The desktop build script performs both steps and embeds the resulting `bundle/`.

## Visual language

Light and dark themes share semantic colors, spacing and typography in
`src/styles/tokens.css`. The workspace adapts to the available column width
when the sidebar or detail drawer changes. The header shows connection status
and theme controls. The home composer and four templates share one draft.

## Commands

```bash
npm ci
npm run typecheck   # tsc --noEmit
npm test            # Vitest + Testing Library
npm run build       # typecheck + Vite production build -> bundle/
```

The package manager is npm. Node 22 and npm 10+ are expected.

## Structure

```text
src/
├── app/              App bootstrap, providers, ConnectedApp, AppShell
├── bridge/           Typed Wails bridge facade, Zod validation, error model
├── components/ui/    Reusable primitives (badges, errors, panels, dialog, markdown)
├── features/
│   ├── agent-run/    RunProjection view and run pause/resume/stop controls
│   ├── blocks/       Projection block renderers (status … action … unknown)
│   ├── composer/     Message composer (IME-safe Enter/Shift+Enter)
│   ├── connect/      Boot flow, local/remote connection screen, connection context
│   ├── conversation/ Home, conversation header and transcript viewport
│   ├── drawer/       Right-hand detail drawer with focus trap
│   ├── sessions/     Sidebar: server-side search/filter, rename/archive/delete/export
│   ├── approvals/    Global approval inbox with server-authoritative decisions
│   ├── works/        Works inbox, goal/stage view and safe command controls
│   ├── trace/        Run timeline and tool details
│   ├── tools/        Skills, gallery, MCP, HTTP, web search, plugins and graph
│   ├── memory/       Personal and learned memories, review and curation
│   └── settings/     Account, preferences, models, network, diagnostics and governance
├── hooks/            Query/event/watch hooks, theme, focus trap, connection health
├── i18n/             en/zh dictionaries and provider (system default + switch)
├── lib/              Query keys/client, formatting, status mappings, version checks
├── state/            Zustand UI state and streaming buffers (non-authoritative)
├── styles/           Design tokens and global base styles
└── test/             Vitest setup, mock bridge, fixtures and component tests
```

All server data flows through `window.go.main.App.*`; the UI never talks to the
network and does not import `wailsjs`. Bridge payloads are validated with Zod,
and the projection parser degrades unknown block kinds to read-only cards and
missing required fields to per-block error cards.

## Behavior notes

- **Connection**: `GetSettings` → local mode starts the bundled runtime with
  `ConnectLocal`; remote mode shows the connection screen (server URL, bearer
  token, optional development headers, or SSO). SSO uses the server’s
  `/api/auth/config` when issuer/client ID are not filled in; the Go side runs
  Authorization Code + PKCE in the system browser, stores the refresh token in
  the OS keychain and restores the session on launch. Access tokens are refreshed
  before expiry; after 15 minutes without activity the SSO session locks and the
  lock screen clears the in-memory token. Identity and sessions load after connect.
- **Streaming**: runtime events (`run:event`, `run:delta`, `run:stream-error`,
  `approvals:update`) invalidate projections, batch token deltas (~60 ms) and
  surface interrupted streams with a reconnect action. A 3 s projection poll is
  the fallback when the stream is unavailable.
- **Composer**: the goal bar above the input shows the current session title,
  latest-run status and jump-to-latest/rename/delete actions. The input card has
  a `+` menu (skills/tools, context), a tool approval menu, a model
  selector, a send button and a metrics line (turns, tool steps,
  tokens and tokens/s when the latest run exposes them). `/` opens a skills/tools
  menu; picking a skill inserts `/name`, picking a tool inserts `use name` and a JSON template for required arguments. The
  tool switches, account permission details and slash picker share the same
  scoped tool catalog. The model chip opens
  the model catalog and links directly to model settings.
  A context panel pins environment, comma-separated services and a local time
  window; the turn is sent through `SendTurn` with those fields.
- **Tool approvals**: `GET /api/whoami` advertises `supports_tool_approval_mode`.
  When available, `SendTurn` sends `tool_approval_mode` alongside the text on
  `POST /api/sessions/{session_id}/turns`. The server pins it to the turn,
  including queued work and flow children. `ask` reviews every tool call,
  `auto` adds review for writes, web tools, sandbox execution, T4 tools and
  external connectors, and `full` adds no further review. Server and profile
  rules always apply. Omitting the field preserves the legacy behavior.
  Upgrade workers before advertising this capability on remote API servers.
- **Sessions**: server-side `SearchSessions` with cursor pagination, active and
  archived filters, and title search. Row actions rename, archive/unarchive, delete and Markdown export; the open session
  closes when it is archived or deleted.
- **Works**: the sidebar opens a Works inbox (active/closed/all), with goal,
  actions, hypotheses, outcomes, scorecards, and postmortems. Work commands
  require the displayed version. Approvals require a matching action card.
  The client requests inline cards and fetches pending decisions individually
  from older servers. Operators can inspect unknown effects and approvers can
  record manual findings.
- **Preferences**: Theme, transparency, notifications and the approval refresh
  interval are saved in desktop settings. The workspace also reads the previous
  browser theme and language preferences.
- **Network**: Settings stores an HTTP(S)/SOCKS proxy and an optional PEM CA
  bundle. They are applied to the team HTTP/SSE client and OIDC discovery; a
  diagnostics action checks `/healthz` through the configured transport. PAC is
  not supported yet.
- **Governance**: admins can open a read-only Governance dialog from Settings
  with audit entries, role bindings and revocation events. The server enforces
  the admin role; the UI only hides the entry point.
- **Approvals**: the global inbox lists pending approvals and sends
  `ApproveFromInbox` with the exact run, approval and intent hash. The badge is
  refreshed by `approvals:update`. The desktop polls every 8 seconds by default.
  Configure the interval and notifications in Settings.
- **Commands**: run pause/resume/stop and action approve/reject send
  `expected_version` from the projection's positive `run_version`. Action
  decisions use `{approval_request_id, action_hash}` where `action_hash` falls
  back to the block's `intent_hash`. No optimistic success; conflicts and
  unknown effects are shown explicitly and never retried automatically.
- **Intermediate states**: loading/empty/error/offline/forbidden/stale/partial are
  covered for sessions, transcript, runs, cards and operations, with retry or
  another explicit next step on errors.
- **Accessibility**: keyboard navigation, dialog/drawer focus trap and Escape
  close with focus restoration, text-based statuses (no color-only meaning),
  restrained `aria-live` (run status only; token deltas are not announced).

## Tests

`src/test/` holds the Vitest setup, the in-memory bridge mock and fixtures. It is
only imported by tests, so no fixtures reach the production bundle.

- `BlockRenderer.test.tsx`: unknown block kind degrades read-only (raw payload is
  never rendered, no executable controls); an action missing required fields
  becomes an invalid read-only block with no approve/reject buttons.
- `ActionBlock.test.tsx`: no success state until the server confirms the command
  (asserts the exact command payload and `expected_version`), and a 409 conflict
  stays explicit without a success state.
- `ApprovalInbox.test.tsx`: decision sends the exact run/approval/intent hash and
  the empty state is explicit.
- `SessionMenu.test.tsx`: rename goes through the bridge with the new title.
- `WorksInbox.test.tsx`: a safe Work command sends the Work version and command
  type through the bridge.
- `Workspace.test.tsx` covers draft preservation, theme switching, collapsed navigation,
  tool details, session activity, remote sign-in and modal focus restoration.
- `Composer.test.tsx`: slash insertion and the pinned context payload.
- `GovernanceDialog.test.tsx`: audit, role and revocation tables render parsed
  server records.

## Known limitations

- Metrics come from the latest run projection; cache-hit percentage is not
  exposed yet, and old sessions without a run show an idle goal bar.
- OIDC tenant switching and multi-environment profiles are not implemented yet;
  the current SSO session restores at launch, locks after idle and signs out on
  `Disconnect`.
- The bridge commands do not expose an idempotency key. The UI never retries
  writes automatically and requires re-confirmation for action decisions, but a
  transport-level retry (user-triggered) can submit a new request after an
  unknown first outcome; the server remains authoritative.
- Streaming deltas are best effort. If deltas are dropped, the durable
  projection is re-fetched; Go resumes from the durable event cursor scoped to the server,
  tenant, subject and run. Token sequence numbers never advance this cursor.
- Remote-URL images render through the WebView with `referrerPolicy="no-referrer"`;
  stored `ref` attachments are fetched through the Go bridge. Links/files still
  open through `OpenURL`.
- The transcript is not virtualized yet; very long sessions rely on browser
  scrolling.

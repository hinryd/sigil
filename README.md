# Sigil

> A local-first agent runtime. Canonical `sigil-server` daemon, thin `sigil` client/compat CLI, SQLite-backed, pub/sub from day one.

Sigil is the boring, reliable part underneath an agent stack: persistent sessions, event-sourced history, an HTTP+WebSocket API, and pluggable adapters for chat platforms. Everything else — TUIs, desktops, dashboards — is a thin client.

## Why

- **Canonical daemon + thin client.** `sigil-server` is the canonical server entrypoint. `sigil` is a thin client plus a compatibility `serve` shim that delegates to the shared server boot path.
- **SQLite is truth.** Events are append-only; sessions and chat history are derived. Nothing to sync.
- **Pub/sub WebSocket.** Subscribe to `events`, `events.session.<id>`, `events.agent.<id>`, `events.kind.<kind>`, or `logs`. Replay-then-live in one subscribe call.
- **Adapters out of process.** Telegram, Discord (and more) run as separate webhook processes that only speak the public API.
- **Local-first auth.** Bearer token records are stored hashed in SQLite. First run mints one admin-scoped token, writes the full token once to `~/.sigil/token` (mode 0600), and prints it once.

## Architecture

```
   sigil invoke      sigil logs      desktop / dashboard       Telegram
        \               |                    |                    |
         \              |                    |                    v
          \             |                    |          ┌──────────────────┐
           \            |                    |          │  sigil-adapters  │  (separate process)
            \           |                    |          │   webhook + WS   │
             v          v                    v          └────────┬─────────┘
        ┌──────────────────── sigil-server ────────────────────┐ │
        │            canonical HTTP + WebSocket daemon         │◄┘
        │        /agents /providers /sessions /tokens          │
        │             /adapters /events /ws /health            │
        └─────────────────────────┬────────────────────────────┘
                                  │
                          ┌───────▼────────┐
                          │     SQLite     │
                          │ events agents  │
                          │ sessions ...   │
                          └────────────────┘

   sigil serve = compatibility shim delegating to shared server boot
```

## Quick start

```bash
# Build
cargo build --release

# Start the server (canonical entrypoint; mints a token on first run, prints it once)
./target/release/sigil-server --port 7878 --db-path ~/.sigil/sigil.db

# Compatibility shim: the old CLI entrypoint still works, but `sigil-server` is preferred
./target/release/sigil serve

# In another terminal: tail server tracing logs over WS
./target/release/sigil logs --level INFO

# Default agent uses OpenAI; either set OPENAI_API_KEY or swap to the echo provider:
./target/release/sigil provider create --id echo --kind echo
./target/release/sigil agent update default --provider echo --model echo --tools ''

# Talk to it
./target/release/sigil invoke --agent default "hello"
```

The CLI reads the bearer token from `~/.sigil/token` automatically. Override with `--token` or `SIGIL_TOKEN`.

## CLI

```
sigil-server [--host 127.0.0.1] [--port 7878] [--db-path ~/.sigil/sigil.db] [--token-file ~/.sigil/token] [--no-bootstrap-token]

# Compatibility shim
sigil serve [--bind 127.0.0.1:7878] [--db ~/.sigil/sigil.db] [--token-file ~/.sigil/token] [--no-bootstrap-token]

sigil agent     {list,get,create,update,delete}
sigil provider  {list,get,create,update,delete}
sigil session   {list,create,turns,events,delete}
sigil adapter   {list,config,setup telegram|discord,enable,disable,delete}
sigil token     {mint,list,revoke}
# `sigil token mint --scopes read,invoke` is supported; scopes are comma-delimited and may be repeated.
# If `--scopes` is omitted, the CLI preserves existing/default server semantics by sending no explicit scopes.

sigil invoke   --agent <id> [--session <id>] "<message>"
sigil events   [--after <id>] [--limit <n>]
sigil logs     [--level INFO|DEBUG|TRACE]
```

## Telegram adapter

```bash
# Register the adapter (config stored server-side, secrets masked on read)
sigil adapter setup telegram \
  --bot-token "123456:ABC-..." \
  --public-url "https://your.tunnel.example" \
  --webhook-secret "any-random-string" \
  --agent default

# Run the adapter process (registers the webhook with Telegram, opens a local listener)
./target/release/sigil-adapters
```

`public_url` must be HTTPS (Telegram's requirement). Use ngrok or a real domain.

## Workspace

| Crate | Role |
|-------|------|
| `sigil-server` | Library + canonical server binary. Runtime, SQLite store, HTTP+WS router, tracing log bus, and shared boot entrypoint. |
| `sigil-client` | Typed HTTP+WS client (`Client`, `EventStream`, `StreamMessage`). |
| `sigil` | Thin client / compatibility CLI. `serve` delegates to shared `sigil-server` boot; other commands use `sigil-client`. |
| `sigil-adapter` | Library + `sigil-adapters` binary. Telegram (real) + Discord (stub). |

## WebSocket protocol

Legacy top-level WS commands still work for pub/sub and invoke flows:

Send:
```json
{ "type": "subscribe",   "topic": "events.session.sess_x", "after": 0 }
{ "type": "subscribe",   "topic": "logs", "level": "INFO" }
{ "type": "unsubscribe", "topic": "events.session.sess_x" }
{ "type": "invoke",      "agent_id": "default", "session_id": "sess_x", "message": "hi" }
```

Receive:
```json
{ "type": "subscribed",   "topic": "events.session.sess_x", "delivered_after": 42 }
{ "type": "event",        "topic": "events.session.sess_x", "data": { ... StoredEvent ... } }
{ "type": "log",          "topic": "logs", "data": { "level": "INFO", "message": "...", ... } }
{ "type": "error",        "error": "unknown topic: events.cat" }
```

For runtime and management operations, prefer command envelopes with private replies:

```json
{ "type": "command", "command_id": "cmd_123", "command": { "type": "runtime.health" } }
{ "type": "command_reply", "command_id": "cmd_123", "status": "ok", "data": { "uptime_secs": 12 } }
```

Accepted command envelopes now cover more than health/runtime basics. At a high level they include:
- runtime read operations (`runtime.info`, `runtime.stats`) plus admin health/detail flows
- event/log subscribe + unsubscribe
- run and approval management (`run.list_active`, `run.get_active`, `run.state`, `run.get`, `run.events`, `run.send`, `run.cancel`, `approval.list_pending`)
- session management (`session.list`, `session.get`, `session.create`, `session.turns`, `session.events`, `session.delete`)
- provider CRUD flows (`provider.list`, `provider.get`, `provider.create`, `provider.update`, `provider.delete`)
- token operations (`token.mint`, `token.list`, `token.revoke`)
- memory and artifact CRUD/search flows
- adapter CRUD/config plus enable/disable flows
- store/admin operations (`store.backup`, `store.vacuum`, `store.setting.get`, `store.setting.set`)

`runtime.info` and `runtime.stats` are read-only private `command_reply` operations. They require `read` scope when auth is enabled, work in open mode, and do not emit durable audit events. At a high level:
- `runtime.info` returns non-sensitive runtime metadata such as server name, version, open-mode flag, and supported command families
- `runtime.stats` returns cheap non-sensitive operational counts/stats such as uptime, active runs, auth-token count, entity counts, and DB size

These runtime replies should not expose API keys, token values, adapter config, secret refs, raw setting values, or other secret-bearing details.

Store/admin envelope commands require `manage_store`. `store.setting.get` is read-like but intentionally still uses `manage_store` because settings can be operationally sensitive. Mutating store commands emit privacy-safe audit events rather than raw secret-bearing payloads.

`command_reply` messages are connection-private and are not persisted as events. Subscribe with `after: N` to drain SQLite history first, then continue live without duplicates. `sigil-client` exposes typed helpers for the provider envelope commands and publicly re-exports `ProviderView` for parity with the helper return types.

Streaming assistant output is intentionally coalesced to reduce event noise:
- `assistant_delta` events are appendable chunks whose concatenation forms the assistant response; clients should not assume one delta event per upstream provider chunk.
- the corresponding `assistant_message` payload is updated during streaming with the full current assistant content
- coalescing flushes before important ordering boundaries such as provider-usage emission, tool-call boundaries, and terminal run events (`run_finished` / `run_failed`)
- replay and session turns preserve the final assistant content exactly even though intermediate delta granularity is coalesced

Client guidance: wait for terminal events (`run_finished` / `run_failed`) or use bounded timeouts when testing/streaming, rather than assuming a fixed number of `assistant_delta` events.

Run guardrails are also enforced by default. Each run has a `RunBudget` with defaults:
- `max_steps = 12`
- `max_wall_time_secs = 300`
- `max_tool_calls = 24`
- `max_prompt_tokens = 8000`
- `max_completion_tokens = 4000`

Optional overrides can be supplied at invoke time under `metadata.run_budget`. Active-run inspection (`run.state` / `run.get`) includes both configured limits and observed usage. Budget events are privacy-safe and numeric only:
- `run_max_steps_exceeded { limit, used }`
- `run_budget_exceeded { budget_kind, limit, used }`

Enforcement is intentionally conservative:
- max steps emits `run_max_steps_exceeded`, then a budget-exceeded event, then run failure
- wall time is enforced around provider stream acquisition, chunk waits, approval waits, and tool execution waits
- tool-call budget fails before executing one extra tool
- prompt/completion token limits are enforced only when providers emit usage chunks, so those limits are visible for all runs but not yet fully enforceable for providers without usage reporting

Invoke-time context assembly is now owned by `context_assembler.rs`. It builds a `ContextBundle { context_messages, history }` from `Store` data without depending on the whole `Runtime`, preserving the existing snapshot-aware `history_for(..., 200)` behavior and bounded durable-memory context injection (`global` → optional `project` → `agent` → `session`, max 12 memories, max 8000 chars, one `Relevant durable memories:` system message). `Runtime::invoke` still owns session ensure/load, policy lookup, cancellation, budget resolution, active-run state, and spawning.

## Auth and token scopes

- Token records are stored hashed (`token_hash`) with previews and timestamps; the raw bearer token is shown only once at bootstrap or mint time.
- Tokens carry coarse scopes such as `admin`, `read`, `invoke`, `manage_agents`, `manage_providers`, `manage_tokens`, `manage_adapters`, and `manage_store`.
- The bootstrap token is admin-scoped.
- If the auth token table is empty, the server runs in local open mode and HTTP/WS requests do not require a bearer token.

## Provider secrets

Provider rows store `api_key` (TEXT, nullable). Resolution order:

1. `providers.api_key` if set
2. Environment variable named by `providers.secret_ref`
3. Fail

Provider read surfaces use `ProviderView`, never raw `ProviderRecord`. `ProviderView` hides `secret_ref` and exposes only safe fields such as `has_api_key: bool` and `api_key_preview: "sk-1...XYZ9"`. WS command envelopes include `provider.get` (requires `read`, returns `ProviderView`) plus `provider.create` / `provider.update` / `provider.delete` (require `manage_providers`). The create/update commands return `ProviderView`, invalidate the provider cache, and emit privacy-safe `provider_created` / `provider_updated` audit events. `provider.update` supports `{ "clear_api_key": true }`. `provider.delete` returns `{ "deleted": true }` on success, returns a private unknown-provider error otherwise, invalidates the cache, and emits `provider_deleted` only when a record was actually deleted.

Durable provider audit events must not contain raw API keys, secret refs, `api_key_preview`, or raw model strings. Safe booleans such as `has_api_key` and `secret_ref_present` are acceptable.

Adapter config reads follow the same principle: redacted config is readable at read-level, but revealing plaintext secret fields is admin-only.

Provider tool-call support is implemented for Sigil's current provider stream accumulator:
- Anthropic maps `ProviderCall.tools` to Anthropic `tools` with `input_schema`, assistant tool calls to `tool_use` blocks, and tool results to `tool_result` blocks.
- Gemini maps tool specs to `functionDeclarations`, assistant tool calls to `functionCall` parts, and tool results to `functionResponse` when the function name can be inferred, with a safe text fallback otherwise.
- Anthropic and Gemini streaming tool/function-call deltas are normalized to dense Sigil tool-call indexes in the live stream path so downstream accumulation does not depend on vendor raw content-block ordering.
- After provider output is parsed, Sigil conservatively validates tool calls before allowlist, risk, approval, or execution. Rejected cases include empty tool name, empty tool call id, unknown tool name, non-object args for object schemas, missing required fields, and basic primitive type mismatches (`string`, `number`, `integer`, `boolean`, `array`, `object`).
- Rejected tool calls emit `tool_call_rejected { call_id, name, reason }` with no args payload, do not emit `tool_call_started`, do not execute the tool, and append a concise recovery `tool_result` message so the provider can correct itself on the next step.

This validation layer is intentionally conservative rejection: it does not attempt broad repair/coercion and does not yet detect repeated identical calls. Privacy rules also apply here: `tool_call_rejected` must not include full args, tool output, prompts, or secrets.

These integrations cover Sigil's current tool-calling accumulator and streaming loop; they should not be read as a claim of exhaustive parity with every vendor-specific edge case.

## Token storage

Auth token rows store hashed token records (`token_hash`), labels, previews, scopes, and timestamps rather than raw bearer tokens. Full token values are only shown at bootstrap/mint time and in local token files.

## Tool output artifacts

Large tool outputs are pruned before they go back into model context. When pruning happens, Sigil stores the full raw output as a session-scoped artifact and keeps durable events, session history, and future model context on the previewed/pruned text plus artifact references only.

## Security notes

- Durable events must never contain raw tokens, provider API keys, adapter secrets, or full large tool outputs.
- Newly minted raw tokens may appear only in the private mint/bootstrap response path and local token file.
- Command replies are private to the WS connection; durable events remain the audit-safe shared record.

## Status

Working: server, CLI, sessions, agents, providers, adapters CRUD, telegram webhook adapter, pub/sub WS, replay+live, log streaming, bearer auth, Anthropic tool-use/tool-result support, and Gemini function-calling support for Sigil's current provider stream accumulator.

Not yet: discord adapter (stub), full multi-user/SaaS auth model, exhaustive provider edge-case parity across every vendor/tool-calling surface.

## License

MIT

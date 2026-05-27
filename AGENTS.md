# AGENTS.md

Sigil is a local-first agent runtime. One async server (`sigil-server`) owns everything; thin clients talk to it over HTTP + WebSocket.

## Build & Run

```bash
cargo check                                   # fast verify
cargo build                                   # debug
cargo build --release                         # release

# Server (canonical daemon is `sigil-server`; `sigil serve` is a compatibility shim)
sigil-server --host 127.0.0.1 --port 7878 --db-path ~/.sigil/sigil.db
cargo run -p sigil-server -- --port 9000 --db-path ./tmp.db --token-file ./tok
sigil serve --bind 127.0.0.1:9000 --db ./tmp.db --token-file ./tok

# Thin client commands talk over HTTP/WS using $SIGIL_URL + token file
sigil agent {list,get,create,update,delete}
sigil provider {list,get,create,update,delete}
sigil adapter {list,config,setup,enable,disable,delete}
sigil session {list,create,turns,events,delete}
sigil token {mint,list,revoke}
sigil invoke --agent default "hello"          # subscribes session-scoped, prints until run_finished
sigil events --after 0 --limit 100            # raw HTTP replay
sigil logs --level DEBUG                      # WS-tail server tracing in real time

# Telegram/Discord adapters run in their own process
sigil-adapters                                # reads /adapters, spawns enabled ones
```

`sigil-server` is now the **canonical server binary** as well as the runtime library. The `sigil` binary in `crates/sigil` is a thin client plus a compatibility `serve` shim that delegates to the shared `sigil_server` boot path; its other commands use `sigil_client::Client`. That split remains deliberate: a future desktop client can still link `sigil-server` in-process and use `sigil-client` for the UI.

## Workspace (4 crates)

| Crate | Role |
|-------|------|
| `sigil-server` | Library + canonical server binary. Runtime, SQLite store, HTTP+WS router, tracing log bus, and shared boot entrypoint. |
| `sigil-client` | Typed HTTP+WS client. Re-exports `sigil-server` records (`AgentRecord`, etc.). Used by every consumer. |
| `sigil` | Thin client / compatibility CLI. Depends on both. `serve` delegates to shared `sigil-server` boot; everything else delegates to `sigil-client`. |
| `sigil-adapter` | Library + `sigil-adapters` binary. Reads `/adapters`, spawns telegram/discord runners. Uses `sigil-client`. |

## Architecture

- **SQLite is the source of truth.** Tables include `events`, `agents`, `sessions`, `providers`, `adapters`, `auth_tokens`, `settings`, `session_policies`, and `memories` plus the FTS companion tables that back memory search. Sessions and chat history are *derived* from events (`session::history_for`, `turns_for`) — do not add a parallel messages table.
- **All event fan-out goes through one `tokio::sync::broadcast<StoredEvent>`** owned by `Runtime`. Every WS connection subscribes; events also persist via `RuntimeSink` before broadcast.
- **WS is pub/sub with topics plus a private command bus**, not a single firehose. Subscribe per connection:
  - `events`, `events.session.<id>`, `events.agent.<id>`, `events.kind.<kind>`, `logs`
  - Legacy protocol still works: `{type: subscribe|unsubscribe|invoke|cancel|approve|reject, ...}` → `{type: subscribed|unsubscribed|event|log|error, topic, data}`
  - Preferred management/runtime protocol uses envelopes: `{ "type": "command", "command_id": "cmd_...", "command": { ... } }` → private `{ "type": "command_reply", "command_id": "cmd_...", "status": "ok"|"error", ... }`
  - `command_reply` messages are connection-private and are not persisted as events.
  - Server tracks `min_emit_id` per subscription so `subscribe { topic, after: N }` does SQLite replay then live-tails without duplicates. See `topic.rs` and the `process_command` in `server.rs`.
- **Logs are ephemeral**, not persisted. `LogLayer` (in `log.rs`) feeds a separate `LogBus` only when subscribers exist (`has_subscribers()` short-circuit).
- **No `channel.rs` and no `config.rs` in `sigil-server`.** Adapters and chat-platform routing are out-of-process concerns. Server config is CLI flags only (env vars are not honored on `serve` other than `SIGIL_CONFIG` historically — currently flags only).

## Auth model

- HTTP/WS protected by Bearer token; `/health` is the only open route.
- `auth_required(runtime)` returns true iff `auth_tokens` table is non-empty. Empty table = wide open. **Mint at least one token in production.**
- First `sigil-server` run on a fresh DB mints a `bootstrap`-labelled token, stores only its hash in SQLite, writes the full bearer token once to `--token-file` (default `~/.sigil/token`, mode 0600), and prints it once at bootstrap time. The compatibility `sigil serve` shim uses the same shared boot path and behavior. That file is what every other CLI command reads.
- WS auth: `?token=<value>` query param (Authorization header doesn't pass through the WS upgrade dance). The middleware checks both.

## Provider + secrets

- `providers.api_key` (TEXT, nullable) holds the actual key in the DB.
- `providers.secret_ref` (TEXT, nullable) is an env var name used as a fallback when `api_key` is empty.
- `ProviderView` (and any HTTP response involving providers) **never returns the raw key** — only `has_api_key: bool` and `api_key_preview` (`mask()` in `provider.rs`).
- `ProviderRegistry` caches built providers by id. **Always call `invalidate(id)` after upsert/delete** or the next call uses stale credentials. The HTTP routes do this.
- `update_provider` body has `clear_api_key: bool`; this is the only way to wipe the key (omitting the field doesn't clear it because `coalesce(excluded.api_key, providers.api_key)` keeps the old value).

## Adapters

- The adapter `config` JSON is opaque to the server. Validation lives in each `Adapter::from_config`.
- `AdapterView` (list/get) hides the config blob. `GET /adapters/:id/config` masks secrets by key name (`bot_token`, `token`, `secret`, `api_key`, `password`, `webhook_secret`); `?reveal=true` returns plaintext.
- `sigil adapter setup {telegram,discord}` is the only way to create/update adapters via CLI. There is no generic create/update; each kind has typed flags. Calling setup again upserts (server-side `on conflict(id) do update`).
- Telegram adapter calls Telegram's `setWebhook` itself on start and `deleteWebhook` on shutdown. Public URL must be HTTPS.

## Tracing

- `sigil-server` sets up a `tracing_subscriber::registry` with `EnvFilter` (`info,sigil_server=debug` default) + fmt layer + `LogLayer` (broadcasts to `LogBus`). The compatibility `sigil serve` shim uses the same shared boot path.
- Other CLI commands do not init tracing (kept quiet).
- `sigil logs --level DEBUG` is the canonical way to see what the server is doing live.

## Common gotchas

- **Bootstrap token race in tests.** `sigil-server` writes the token file just before listening. Tests that immediately `cat ~/.sigil/token` can race the write — poll until the file is non-empty before the first authed call. The same race exists when using the compatibility `sigil serve` shim.
- **The `OPENAI_API_KEY` default.** `DefaultBootstrap` creates a `default` agent pointed at `gpt-4o-mini` via an `openai` provider with `secret_ref = "OPENAI_API_KEY"` and **no `api_key`**. Without that env var or an explicit `api_key`, real LLM calls fail. Use the `echo` provider kind (no key required) for tests:

  ```bash
  curl -X POST $SIGIL_URL/providers -H "Authorization: Bearer $TOK" -H 'content-type: application/json' \
       -d '{"id":"echo","kind":"echo"}'
  curl -X PATCH $SIGIL_URL/agents/default -H "Authorization: Bearer $TOK" -H 'content-type: application/json' \
       -d '{"provider_id":"echo","model":"echo","tool_allowlist":[]}'
  ```

- **`tool_allowlist` defaults to all default tools** (`read_file, write_file, list_files`). If a test agent shouldn't use tools, set the allowlist to `[]` explicitly. The `Agent::run` loop only includes allowed tools in the provider tool spec.
- **CLI invoke filters by `run_id`.** Multiple concurrent runs against the same session would otherwise interleave. The first `agent_invoked` event sets the run id; later events with different run ids are dropped client-side.
- **Cancel/Approve/Reject WS commands are implemented, but the command bus is still evolving.** Prefer the newer command-envelope APIs where available and verify behavior against current tests when changing them.
- **Use `sigil-server` as the canonical daemon entrypoint.** `cargo run -p sigil-server -- --port 7878 --db-path ./tmp.db` starts the server directly; `cargo run -p sigil -- serve` remains a compatibility shim.

## Reference

- `crates/sigil-server/src/topic.rs` — the topic taxonomy. Adding new topics means updating `topics_for_event` and `is_valid_event_topic` together.

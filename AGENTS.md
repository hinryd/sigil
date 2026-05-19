# AGENTS.md

Sigil is a local-first agent runtime. One async server (`sigil-server`) owns everything; thin clients talk to it over HTTP + WebSocket.

## Build & Run

```bash
cargo check                                   # fast verify
cargo build                                   # debug
cargo build --release                         # release

# Server (binary is `sigil`, not `sigil-server`)
sigil serve                                   # listens on 127.0.0.1:7878, db ~/.sigil/sigil.db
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

There is **no `sigil-server` binary** — the runtime ships as a library; the `sigil` binary in `crates/sigil` calls `sigil_server::serve` for `serve` and `sigil_client::Client` for everything else. That split is deliberate: a future desktop client links `sigil-server` to host an in-process server and uses `sigil-client` for the UI.

## Workspace (4 crates)

| Crate | Role |
|-------|------|
| `sigil-server` | Library only. Runtime, SQLite store, HTTP+WS router, tracing log bus. No `main.rs`. |
| `sigil-client` | Typed HTTP+WS client. Re-exports `sigil-server` records (`AgentRecord`, etc.). Used by every consumer. |
| `sigil` | The `sigil` binary. Depends on both. `serve` boots in-process; everything else delegates to `sigil-client`. |
| `sigil-adapter` | Library + `sigil-adapters` binary. Reads `/adapters`, spawns telegram/discord runners. Uses `sigil-client`. |

## Architecture

- **SQLite is the source of truth.** Tables: `events`, `agents`, `sessions`, `providers`, `adapters`, `auth_tokens`, `settings`. Sessions and chat history are *derived* from events (`session::history_for`, `turns_for`) — do not add a parallel messages table.
- **All event fan-out goes through one `tokio::sync::broadcast<StoredEvent>`** owned by `Runtime`. Every WS connection subscribes; events also persist via `RuntimeSink` before broadcast.
- **WS is pub/sub with topics**, not a single firehose. Subscribe per connection:
  - `events`, `events.session.<id>`, `events.agent.<id>`, `events.kind.<kind>`, `logs`
  - Protocol: `{type: subscribe|unsubscribe|invoke, ...}` → `{type: subscribed|unsubscribed|event|log|error, topic, data}`
  - Server tracks `min_emit_id` per subscription so `subscribe { topic, after: N }` does SQLite replay then live-tails without duplicates. See `topic.rs` and the `process_command` in `server.rs`.
- **Logs are ephemeral**, not persisted. `LogLayer` (in `log.rs`) feeds a separate `LogBus` only when subscribers exist (`has_subscribers()` short-circuit).
- **No `channel.rs` and no `config.rs` in `sigil-server`.** Adapters and chat-platform routing are out-of-process concerns. Server config is CLI flags only (env vars are not honored on `serve` other than `SIGIL_CONFIG` historically — currently flags only).

## Auth model

- HTTP/WS protected by Bearer token; `/health` is the only open route.
- `auth_required(runtime)` returns true iff `auth_tokens` table is non-empty. Empty table = wide open. **Mint at least one token in production.**
- First `sigil serve` on a fresh DB mints a `bootstrap`-labelled token and writes it to `--token-file` (default `~/.sigil/token`, mode 0600). That file is what every other CLI command reads.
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

- `sigil serve` sets up a `tracing_subscriber::registry` with `EnvFilter` (`info,sigil_server=debug` default) + fmt layer + `LogLayer` (broadcasts to `LogBus`).
- Other CLI commands do not init tracing (kept quiet).
- `sigil logs --level DEBUG` is the canonical way to see what the server is doing live.

## Common gotchas

- **Bootstrap token race in tests.** `sigil serve` is async and writes the token file just before listening. Tests that immediately `cat ~/.sigil/token` race the write — poll until the file is non-empty before the first authed call.
- **The `OPENAI_API_KEY` default.** `DefaultBootstrap` creates a `default` agent pointed at `gpt-4o-mini` via an `openai` provider with `secret_ref = "OPENAI_API_KEY"` and **no `api_key`**. Without that env var or an explicit `api_key`, real LLM calls fail. Use the `echo` provider kind (no key required) for tests:

  ```bash
  curl -X POST $SIGIL_URL/providers -H "Authorization: Bearer $TOK" -H 'content-type: application/json' \
       -d '{"id":"echo","kind":"echo"}'
  curl -X PATCH $SIGIL_URL/agents/default -H "Authorization: Bearer $TOK" -H 'content-type: application/json' \
       -d '{"provider_id":"echo","model":"echo","tool_allowlist":[]}'
  ```

- **`tool_allowlist` defaults to all default tools** (`read_file, write_file, list_files`). If a test agent shouldn't use tools, set the allowlist to `[]` explicitly. The `Agent::run` loop only includes allowed tools in the provider tool spec.
- **CLI invoke filters by `run_id`.** Multiple concurrent runs against the same session would otherwise interleave. The first `agent_invoked` event sets the run id; later events with different run ids are dropped client-side.
- **Cancel/Approve/Reject WS commands are no-ops.** Defined in the protocol but unimplemented. Don't rely on them.
- **`sigil-server` has no `main.rs`.** Anyone running `cargo run -p sigil-server` will get a "no binary" error. Run `cargo run -p sigil -- serve`.

## Reference

- `crates/sigil-server/src/topic.rs` — the topic taxonomy. Adding new topics means updating `topics_for_event` and `is_valid_event_topic` together.

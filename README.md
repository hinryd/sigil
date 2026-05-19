# Sigil

> A local-first agent runtime. One server, one binary, SQLite-backed, pub/sub from day one.

Sigil is the boring, reliable part underneath an agent stack: persistent sessions, event-sourced history, an HTTP+WebSocket API, and pluggable adapters for chat platforms. Everything else — TUIs, desktops, dashboards — is a thin client.

## Why

- **One binary.** `sigil` runs the server in-process or talks to one over the network. Same code path.
- **SQLite is truth.** Events are append-only; sessions and chat history are derived. Nothing to sync.
- **Pub/sub WebSocket.** Subscribe to `events`, `events.session.<id>`, `events.agent.<id>`, `events.kind.<kind>`, or `logs`. Replay-then-live in one subscribe call.
- **Adapters out of process.** Telegram, Discord (and more) run as separate webhook processes that only speak the public API.
- **Local-first auth.** Bearer tokens stored in SQLite. First run mints one, writes it to `~/.sigil/token` (mode 0600), prints it once.

## Architecture

```
   sigil invoke      sigil logs      desktop / dashboard       Telegram
        \               |                    |                    |
         \              |                    |                    v
          \             |                    |          ┌──────────────────┐
           \            |                    |          │  sigil-adapters  │  (separate process)
            \           |                    |          │   webhook + WS   │
             v          v                    v          └────────┬─────────┘
              ┌────────────── sigil ───────────────┐             │
              │  HTTP /agents /providers /sessions │ ◄───────────┘
              │       /tokens /adapters /events    │
              │  WebSocket /ws  (subscribe / pub)  │
              └────────────────┬───────────────────┘
                               │
                       ┌───────▼────────┐
                       │     SQLite     │
                       │ events agents  │
                       │ sessions ...   │
                       └────────────────┘
```

## Quick start

```bash
# Build
cargo build --release

# Start the server (mints a token on first run, prints it once)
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
sigil serve [--bind 127.0.0.1:7878] [--db ~/.sigil/sigil.db] [--token-file ~/.sigil/token]

sigil agent     {list,get,create,update,delete}
sigil provider  {list,get,create,update,delete}
sigil session   {list,create,turns,events,delete}
sigil adapter   {list,config,setup telegram|discord,enable,disable,delete}
sigil token     {mint,list,revoke}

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
| `sigil-server` | Library only. Runtime, SQLite store, HTTP+WS router, tracing log bus. |
| `sigil-client` | Typed HTTP+WS client (`Client`, `EventStream`, `StreamMessage`). |
| `sigil` | The `sigil` binary. `serve` boots in-process; everything else uses the client. |
| `sigil-adapter` | Library + `sigil-adapters` binary. Telegram (real) + Discord (stub). |

## WebSocket protocol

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

Subscribe with `after: N` to drain SQLite history first, then continue live without duplicates.

## Provider secrets

Provider rows store `api_key` (TEXT, nullable). Resolution order:

1. `providers.api_key` if set
2. Environment variable named by `providers.secret_ref`
3. Fail

API keys are masked in every read response (`has_api_key: bool`, `api_key_preview: "sk-1...XYZ9"`). To wipe a key, `PATCH /providers/:id` with `{ "clear_api_key": true }`.

## Status

Working: server, CLI, sessions, agents, providers, adapters CRUD, telegram webhook adapter, pub/sub WS, replay+live, log streaming, bearer auth.

Not yet: cancel/approve/reject WS commands (defined, no-op), discord adapter (stub), policy enforcement beyond `tool_allowlist`, multi-user.

## License

MIT

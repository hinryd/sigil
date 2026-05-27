# Telegram Bot via ngrok

This guide walks through running a Telegram bot connected to Sigil through a public HTTPS URL provided by ngrok.

## Prerequisites

- A running Sigil server (`sigil-server`; `sigil serve` still works as a compatibility shim)
- [ngrok](https://ngrok.com/download) installed
- A Telegram bot token from [@BotFather](https://t.me/BotFather)

## Step-by-step

### 1. Start Sigil

```bash
sigil-server
```

Compatibility shim:

```bash
sigil serve
```

By default this listens on `http://127.0.0.1:7878`.

### 2. Get the token

Copy the bootstrap token from the server output (written to `~/.sigil/token` by default). Set it as an env var so CLI commands use it:

```bash
export SIGIL_TOKEN=$(cat ~/.sigil/token)
```

### 3. Start ngrok

Telegram requires HTTPS for webhooks. ngrok provides a public HTTPS URL that tunnels to your local machine.

The Telegram adapter runs its own webhook listener (default port 8081). Point ngrok to that port:

```bash
ngrok http 8081
```

Copy the HTTPS URL shown (e.g. `https://abc123.ngrok-free.app`). This is your `public_url`.

### 4. Setup the Telegram adapter

```bash
sigil adapter setup telegram \
  --bot-token "YOUR_BOT_TOKEN_FROM_BOTFATHER" \
  --public-url "https://abc123.ngrok-free.app" \
  --bind "0.0.0.0:8081" \
  --agent default \
  --enabled
```

The adapter registers the webhook URL `https://abc123.ngrok-free.app/telegram/webhook` with Telegram. ngrok tunnels that to your adapter on `localhost:8081`. The adapter then uses the Sigil client API to communicate with the Sigil server.

### 5. Run the adapters

```bash
sigil-adapters
```

This connects to the Sigil server, reads the adapter config, calls `setWebhook` on Telegram's API, and starts the webhook listener.

### 6. Test

Open Telegram and send `/new` to your bot, then send any message. You should get an echo response.

## Troubleshooting

- **401 from Telegram on setWebhook** — Check your bot token. Regenerate it from BotFather if needed.
- **Webhook not called** — Ensure `public_url` is HTTPS and reaches your ngrok tunnel. Run `curl -X POST https://abc123.ngrok-free.app/telegram/webhook -H 'Content-Type: application/json' -d '{}'` to verify connectivity.
- **No response from bot** — Check `sigil-adapters` output for errors. Check the Sigil server logs with `sigil logs --level DEBUG`.

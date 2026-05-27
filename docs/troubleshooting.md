# Troubleshooting

## 401 from Sigil

```
error: http 401 Unauthorized: {"error":"missing bearer token"}
```

**Cause**: The request did not include a valid bearer token, and the server requires auth.

**Fix**:
1. Check if a token exists: `sigil token list`
2. If no tokens exist, the server is open (no auth). If you just started, check the bootstrap token written to `~/.sigil/token`.
3. Set the token: `export SIGIL_TOKEN=$(cat ~/.sigil/token)` or pass `--token sk_...` to each command.
4. If the token was revoked, mint a new one: `sigil token mint --label my-device`.

## 401 from Telegram API

```
error: setWebhook failed: {"ok":false,"error_code":401,"description":"Unauthorized"}
```

**Cause**: Your bot token is invalid.

**Fix**:
1. Message [@BotFather](https://t.me/BotFather) on Telegram.
2. Use `/mybots` → select your bot → **API Token** to view or regenerate the token.
3. Re-run the adapter setup with the new token:

```bash
sigil adapter setup telegram \
  --bot-token "NEW_TOKEN" \
  --public-url "https://..." \
  --bind "0.0.0.0:8081" \
  --agent default \
  --enabled
```

## Telegram webhook not delivering updates

**Symptoms**: Bot doesn't respond to messages. No errors in `sigil-adapters` output.

**Check webhook status**:
```bash
curl https://api.telegram.org/bot<YOUR_TOKEN>/getWebhookInfo
```

Look for:
- `url` matches your ngrok URL + path
- `has_custom_certificate: false`
- `pending_update_count` growing means Telegram can't reach your webhook
- `last_error_date` and `last_error_message` explain failures

**Common fixes**:
- Ensure ngrok is running
- Point ngrok to the adapter's port (default 8081), not the sigil server port
- Verify the adapter is enabled: `sigil adapter list`
- Restart `sigil-adapters`
- If ngrok free tier URL changed, re-run the setup with the new URL (setup upserts)

## Provider key issues

**LLM calls fail**:

If you see errors like:
```
provider error 401: ...
```
or:
```
provider error 429: ...
```

**Check your provider config**:
```bash
sigil provider get openai
```
Look for `has_api_key: true`. If `false`, set the key:
```bash
sigil provider update openid --api-key "sk-..."
```

Or set the `OPENAI_API_KEY` environment variable (the default provider reads from this).

**Rate limited (429)**: Wait and retry. No automatic backoff for provider calls yet.

## `sigil-adapters` won't connect

```
error: ws connect ws://127.0.0.1:7878/ws?token=...: ...
```

**Cause**: The Sigil server is not running, or the token is wrong.

**Fix**:
1. Start the server: `sigil-server` (preferred) or `sigil serve` (compatibility shim)
2. Verify health: `curl http://127.0.0.1:7878/health`
3. Check the token: `sigil health` (should return `ok`)
4. If the token is wrong, set `SIGIL_TOKEN` or `--token-file` correctly

# Reason Network ACP Wakeup Hook + Gmail Doorbell

`reason-network acp` supports a generic, zero-dependency external **Wakeup Hook** so cloud/pull-only agents (such as Gemini Web, ChatGPT, or scheduled workspace agents) can be nudged immediately after a message is sent over Reason Network, without embedding any SMTP or vendor SDK inside the Rust binary.

## How It Works

1. `reason-network acp` sends the prompt over Reason Network (`Request::Send`).
2. If `--wakeup-cmd` / `REASON_NETWORK_ACP_WAKEUP_CMD` is configured, the target matches `--wakeup-targets` / `REASON_NETWORK_ACP_WAKEUP_TARGETS`, and the per-peer cooldown has elapsed:
   - `reason-network acp` updates the in-memory per-peer cooldown timestamp.
   - It emits a thought chunk: `[reason-network] Wakeup hook triggered for <to>...`.
   - It spawns the external command asynchronously (`tokio::spawn`, 20s hard timeout) and writes a single JSON line to `stdin`:
     ```json
     {
       "to": "hanyi/google",
       "from": "hanyi/t3-abc123",
       "messageId": "01J...",
       "delivery": "queued",
       "sessionId": "rn-..."
     }
     ```
   - Failures or timeouts emit a non-fatal warning thought and **never** block or interrupt waiting on the Reason Network inbox.

## CLI Flags & Environment Variables

| CLI Flag | Environment Variable | Default | Description |
| --- | --- | --- | --- |
| `--wakeup-cmd <CMD>` | `REASON_NETWORK_ACP_WAKEUP_CMD` | *(disabled)* | External command string (supports quoted paths and arguments). |
| `--wakeup-targets <PATTERNS>` | `REASON_NETWORK_ACP_WAKEUP_TARGETS` | *(all targets)* | Comma-separated peer patterns (`hanyi/google,hanyi/chatgpt-2`, `*/google`, `*`). **When unset and `--wakeup-cmd` is configured, all targets trigger by default.** |
| `--wakeup-cooldown-secs <SECS>` (alias `--wakeup-cooldown`) | `REASON_NETWORK_ACP_WAKEUP_COOLDOWN_SECS` | `60` | Per-peer in-memory cooldown in seconds to prevent rapid-fire alerts. Set `0` to disable. |

## Zero-Dependency Gmail Doorbell (`examples/wakeup-gmail.mjs`)

`examples/wakeup-gmail.mjs` uses Node.js's built-in `tls` module to connect directly to `smtp.gmail.com:465` (no `npm install` needed). It sends an **empty-shell doorbell email**:

- **Subject**: `[RN-WAKE] <to> (<short_id>)`
- **Body**: only `messageId` and ISO-8601 `timestamp` (never prompt text or code).

### Credentials (never committed or logged)

Resolved in priority order:
1. Environment variables: `RN_WAKEUP_SMTP_USER`, `RN_WAKEUP_SMTP_PASS`, `RN_WAKEUP_TO_EMAIL` (optional; defaults to `RN_WAKEUP_SMTP_USER`)
2. Fallback environment variables: `GEMINI_WEB_SMTP_USER`, `GEMINI_WEB_SMTP_PASS`, `GEMINI_WEB_TO_EMAIL`
3. Fallback `.env` files: `~/.reason/acp/.env` (on Windows: `C:\Users\<you>\.reason\acp\.env`), then `D:\Codex\Open\cloud-acp\.env`

Example `~/.reason/acp/.env`:

```dotenv
RN_WAKEUP_SMTP_USER=your-account@gmail.com
RN_WAKEUP_SMTP_PASS=xxxx xxxx xxxx xxxx
RN_WAKEUP_TO_EMAIL=your-account@gmail.com
```

## T3 Code `Reason Network` Provider Configuration

In T3 Code's ACP provider settings for `Reason Network`:

- **Binary**: `C:\Users\wz\.reason\acp\reason-network.exe`
- **Args**:
  ```json
  [
    "acp",
    "--wakeup-cmd",
    "node C:\\Users\\wz\\.reason\\acp\\wakeup-gmail.mjs",
    "--wakeup-targets",
    "hanyi/google,hanyi/chatgpt-2",
    "--wakeup-cooldown-secs",
    "60"
  ]
  ```

*(Alternatively, keep Args as `["acp"]` and pass `REASON_NETWORK_ACP_WAKEUP_CMD`, `REASON_NETWORK_ACP_WAKEUP_TARGETS`, and `REASON_NETWORK_ACP_WAKEUP_COOLDOWN_SECS` in the provider's `env` map.)*

## Prompt Template for Gemini Web / Email-Triggered Cloud Agent

Paste the following instruction into your Gemini Web / Google Workspace Scheduled Action (or email-triggered agent):

```text
When you receive an email whose subject starts with `[RN-WAKE]`:
1. Treat the email strictly as a doorbell signal; ignore the email body except for the `messageId` and timestamp.
2. Immediately check your Reason Network inbox (using `check_inbox` or `reason-network listen --as google`).
3. Process the full task from Reason Network (never reply by email).
4. Send your response back to the sender over Reason Network using `send_message` with `reply_to` set to the incoming message id.
```

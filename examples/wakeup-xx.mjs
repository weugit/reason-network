#!/usr/bin/env node
/**
 * Zero-dependency unified `xx` (GrokBot) doorbell relay hook for `reason-network acp --wakeup-cmd`.
 *
 * Reads a single JSON payload from stdin (NEVER forwards user prompt text):
 *   { "to": "hanyi/google", "from": "hanyi/t3-abc123", "messageId": "01J...", "delivery": "queued", "sessionId": "rn-..." }
 *
 * Automatically chooses between two relay modes:
 *   1. Webhook mode (when RN_WAKEUP_XX_WEBHOOK_URL is set via env or ~/.reason/acp/.env):
 *      POSTs minimal relay metadata JSON to the configured webhook via built-in `fetch`.
 *   2. Zero-config Reason Network CLI mode (default):
 *      Calls `reason-network send <target_xx> "<relay instruction>"` (default target: `hanyi/xx`).
 *
 * Loop protection:
 *   If `<to>` resolves to `<target_xx>` itself (e.g. `hanyi/xx` or `hanyi/xx@machine`),
 *   exits silently with code 0 to prevent self-trigger loops.
 *
 * Config variables (env takes precedence over ~/.reason/acp/.env; secrets are never logged):
 *   RN_WAKEUP_XX_WEBHOOK_URL    Optional webhook endpoint to trigger `xx`
 *   RN_WAKEUP_XX_WEBHOOK_TOKEN  Optional Bearer token for the webhook endpoint
 *   RN_WAKEUP_XX_TARGET         Reason Network peer for `xx` (default: `hanyi/xx`)
 *   RN_WAKEUP_BIN               Path to `reason-network` executable (auto-detected if unset)
 */

import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { execFile } from "node:child_process";

const DEFAULT_XX_TARGET = "hanyi/xx";
const TIMEOUT_MS = 15_000;

function parseDotEnv(filePath) {
  const vars = {};
  try {
    if (!fs.existsSync(filePath)) return vars;
    const content = fs.readFileSync(filePath, "utf8");
    for (const rawLine of content.split(/\r?\n/)) {
      const line = rawLine.trim();
      if (!line || line.startsWith("#")) continue;
      const eq = line.indexOf("=");
      if (eq <= 0) continue;
      const key = line.slice(0, eq).trim();
      let val = line.slice(eq + 1).trim();
      if ((val.startsWith('"') && val.endsWith('"')) || (val.startsWith("'") && val.endsWith("'"))) {
        val = val.slice(1, -1);
      }
      vars[key] = val;
    }
  } catch {
    // Ignore unreadable .env files.
  }
  return vars;
}

function loadConfig() {
  const envFile = path.join(os.homedir(), ".reason", "acp", ".env");
  const fileVars = parseDotEnv(envFile);

  const pick = (...keys) => {
    for (const k of keys) {
      const v = process.env[k];
      if (v && v.trim()) return v.trim();
    }
    for (const k of keys) {
      const v = fileVars[k];
      if (v && v.trim()) return v.trim();
    }
    return "";
  };

  return {
    webhookUrl: pick("RN_WAKEUP_XX_WEBHOOK_URL"),
    webhookToken: pick("RN_WAKEUP_XX_WEBHOOK_TOKEN"),
    targetXx: pick("RN_WAKEUP_XX_TARGET") || DEFAULT_XX_TARGET,
    reasonBinOverride: pick("RN_WAKEUP_BIN"),
  };
}

function resolveReasonBin(override) {
  if (override) return override;
  const exe = process.platform === "win32" ? "reason-network.exe" : "reason-network";
  const candidates = [
    path.join(os.homedir(), ".reason", "bin", exe),
    path.join(os.homedir(), ".reason", "acp", exe),
  ];
  for (const candidate of candidates) {
    try {
      if (fs.existsSync(candidate)) return candidate;
    } catch {
      // Continue searching fallback paths.
    }
  }
  return exe;
}

function readStdin() {
  return new Promise((resolve, reject) => {
    const chunks = [];
    process.stdin.on("data", (chunk) => chunks.push(chunk));
    process.stdin.on("end", () => resolve(Buffer.concat(chunks).toString("utf8")));
    process.stdin.on("error", reject);
  });
}

function sanitize(value) {
  return String(value || "").replace(/[\r\n]+/g, " ").trim();
}

function stripMachine(addr) {
  const idx = addr.lastIndexOf("@");
  return idx >= 0 ? addr.slice(0, idx) : addr;
}

function isSamePeer(target, xxTarget) {
  const a = stripMachine(sanitize(target)).toLowerCase();
  const b = stripMachine(sanitize(xxTarget)).toLowerCase();
  if (!a || !b) return false;
  if (a === b) return true;
  const bName = b.includes("/") ? b.slice(b.indexOf("/") + 1) : b;
  return !a.includes("/") && a === bName;
}

function buildRelayInstruction({ to, messageId, shortId, timestamp }) {
  return (
    `[RN-WAKE-RELAY] target=${to} messageId=${messageId} timestamp=${timestamp} — ` +
    `请按你维护的邮箱表向 ${to} 对应邮箱发送空壳门铃邮件` +
    `（主题：[RN-WAKE] ${to} (${shortId})，正文仅含 messageId 与 timestamp），` +
    `发完即止，无需回复本消息。`
  );
}

async function triggerWebhook({ url, token, payload }) {
  const headers = { "Content-Type": "application/json" };
  if (token) {
    headers.Authorization = `Bearer ${token}`;
  }
  const response = await fetch(url, {
    method: "POST",
    headers,
    body: JSON.stringify(payload),
    signal: AbortSignal.timeout(TIMEOUT_MS),
  });
  if (!response.ok) {
    throw new Error(`Webhook returned HTTP ${response.status}`);
  }
}

function triggerReasonSend({ bin, targetXx, instruction }) {
  return new Promise((resolve, reject) => {
    execFile(
      bin,
      ["send", targetXx, instruction],
      { windowsHide: true, timeout: TIMEOUT_MS, maxBuffer: 256 * 1024 },
      (err, _stdout, stderr) => {
        if (err) {
          const detail = sanitize(stderr).slice(0, 160);
          reject(new Error(detail ? `reason-network send failed: ${detail}` : `reason-network send failed: ${err.message}`));
          return;
        }
        resolve();
      }
    );
  });
}

async function main() {
  const dryRun = process.argv.includes("--dry-run");
  const raw = (await readStdin()).trim();
  const input = raw ? JSON.parse(raw) : {};

  const to = sanitize(input.to || "");
  if (!to) {
    return;
  }

  const config = loadConfig();

  // Loop protection: never trigger `xx` when the message itself targets `xx`.
  if (isSamePeer(to, config.targetXx)) {
    return;
  }

  const from = sanitize(input.from || "unknown");
  const messageId = sanitize(input.messageId || "none");
  const delivery = sanitize(input.delivery || "unknown");
  const sessionId = sanitize(input.sessionId || "");
  const shortId = messageId.length > 8 ? messageId.slice(-8) : messageId;
  const timestamp = new Date().toISOString();
  const instruction = buildRelayInstruction({ to, messageId, shortId, timestamp });

  if (config.webhookUrl) {
    const webhookPayload = {
      event: "rn_wake_relay",
      target: to,
      from,
      messageId,
      shortId,
      delivery,
      sessionId,
      timestamp,
      subject: `[RN-WAKE] ${to} (${shortId})`,
      body: `messageId: ${messageId}\ntimestamp: ${timestamp}\n`,
      instruction,
    };
    if (dryRun) {
      process.stdout.write(
        `${JSON.stringify({
          dryRun: true,
          mode: "webhook",
          target: to,
          webhookConfigured: true,
          instruction,
        })}\n`
      );
      return;
    }
    await triggerWebhook({
      url: config.webhookUrl,
      token: config.webhookToken,
      payload: webhookPayload,
    });
    return;
  }

  const bin = resolveReasonBin(config.reasonBinOverride);
  if (dryRun) {
    process.stdout.write(
      `${JSON.stringify({
        dryRun: true,
        mode: "reason-network-send",
        bin,
        args: ["send", config.targetXx, instruction],
        target: to,
        relayTarget: config.targetXx,
        instruction,
      })}\n`
    );
    return;
  }

  await triggerReasonSend({
    bin,
    targetXx: config.targetXx,
    instruction,
  });
}

main().catch((err) => {
  process.stderr.write(`[wakeup-xx] ${err.message}\n`);
  process.exit(1);
});

#!/usr/bin/env node
/**
 * Zero-dependency unified `grokbot-xx` doorbell relay hook for `reason-network acp --wakeup-cmd`.
 *
 * Reads a single JSON payload from stdin (NEVER forwards user prompt text):
 *   { "to": "hanyi/gemini-wesoft", "from": "hanyi/t3-abc123", "messageId": "01J...", "delivery": "queued", "sessionId": "rn-..." }
 *
 * Zero-mapping email suffix rule:
 *   After stripping `<person>/` prefix and `@machine` suffix, if the node name matches
 *   `^(gemini|gpt)-([a-zA-Z0-9._+-]+)$`, strips any trailing `-\d+` collision suffix
 *   (e.g. `hanyi/gemini-hanyisoft-2` -> `hanyisoft@gmail.com`, `hanyi/gpt-wesoft-3` -> `wesoft@gmail.com`)
 *   and includes `email=<derivedEmail>` in the `[RN-WAKE-RELAY]` instruction.
 *
 * Automatically chooses between two relay modes:
 *   1. Webhook mode (when RN_WAKEUP_XX_WEBHOOK_URL is set via env or ~/.reason/acp/.env):
 *      POSTs minimal relay metadata JSON to the configured webhook via built-in `fetch`.
 *   2. Zero-config Reason Network CLI mode (default):
 *      Dynamically discovers an online `grokbot-xx*` node via `reason-network who --json`,
 *      preferring the primary suffix-less `grokbot-xx` node (regardless of `since`) before
 *      falling back to `grokbot-xx-\d+` by descending `since` (or `hanyi/grokbot-xx`) when
 *      `RN_WAKEUP_XX_TARGET` is unset or set to the default `hanyi/grokbot-xx`, then calls
 *      `reason-network send <target_xx> "<relay instruction>"`.
 *
 * Loop protection:
 *   If `<to>` matches `^grokbot-xx(-\d+)?$` or resolves to `<target_xx>` itself
 *   (e.g. `hanyi/grokbot-xx`, `hanyi/grokbot-xx-2`, `hanyi/grokbot-xx@machine`),
 *   exits silently with code 0 to prevent self-trigger loops.
 *
 * Config variables (env takes precedence over ~/.reason/acp/.env; secrets are never logged):
 *   RN_WAKEUP_XX_WEBHOOK_URL    Optional webhook endpoint to trigger `grokbot-xx`
 *   RN_WAKEUP_XX_WEBHOOK_TOKEN  Optional Bearer token for the webhook endpoint
 *   RN_WAKEUP_XX_TARGET         Reason Network peer for `grokbot-xx` (default: `hanyi/grokbot-xx`)
 *   RN_WAKEUP_BIN               Path to `reason-network` executable (auto-detected if unset)
 */

import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { execFile } from "node:child_process";

const DEFAULT_XX_TARGET = "hanyi/grokbot-xx";
const TIMEOUT_MS = 15_000;
const WHO_TIMEOUT_MS = 5_000;
const SUFFIX_EMAIL_RE = /^(gemini|gpt)-([a-zA-Z0-9._+-]+)$/i;
const GROKBOT_XX_RE = /^grokbot-xx(?:-\d+)?$/i;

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

  const configuredTargetXx = pick("RN_WAKEUP_XX_TARGET");

  return {
    webhookUrl: pick("RN_WAKEUP_XX_WEBHOOK_URL"),
    webhookToken: pick("RN_WAKEUP_XX_WEBHOOK_TOKEN"),
    configuredTargetXx,
    targetXx: configuredTargetXx || DEFAULT_XX_TARGET,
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

function extractNodeName(addr) {
  const clean = stripMachine(sanitize(addr));
  const slash = clean.indexOf("/");
  return slash >= 0 ? clean.slice(slash + 1) : clean;
}

function isSamePeer(target, xxTarget) {
  const a = stripMachine(sanitize(target)).toLowerCase();
  const b = stripMachine(sanitize(xxTarget)).toLowerCase();
  if (!a || !b) return false;
  if (a === b) return true;
  const aName = a.includes("/") ? a.slice(a.indexOf("/") + 1) : a;
  const bName = b.includes("/") ? b.slice(b.indexOf("/") + 1) : b;
  return (!a.includes("/") || !b.includes("/")) && aName === bName;
}

function isGrokbotXxPeer(addr) {
  return GROKBOT_XX_RE.test(extractNodeName(addr));
}

function shouldAutoDiscoverTarget(configuredTarget) {
  if (!configuredTarget) return true;
  const clean = stripMachine(sanitize(configuredTarget)).toLowerCase();
  return clean === DEFAULT_XX_TARGET.toLowerCase() || clean === "grokbot-xx";
}

function queryOnlineSessions(bin) {
  return new Promise((resolve) => {
    execFile(
      bin,
      ["who", "--json"],
      { windowsHide: true, timeout: WHO_TIMEOUT_MS, maxBuffer: 1024 * 1024 },
      (err, stdout) => {
        if (err || !stdout) {
          resolve(null);
          return;
        }
        try {
          resolve(JSON.parse(stdout));
        } catch {
          resolve(null);
        }
      }
    );
  });
}

function selectBestGrokbotXx(whoData) {
  if (!whoData || !Array.isArray(whoData.sessions)) return "";
  const localMachine = sanitize(whoData.machine || "").toLowerCase();
  const candidates = [];

  for (const session of whoData.sessions) {
    if (!session || typeof session !== "object") continue;
    const status = sanitize(session.status || "").toLowerCase();
    if (status === "offline") continue;

    const address = sanitize(session.address || "");
    const rawName = address || sanitize(session.name || "");
    const nodeName = extractNodeName(rawName);
    if (!rawName || !GROKBOT_XX_RE.test(nodeName)) continue;

    const resolvedAddress =
      address ||
      (session.person && session.name ? `${sanitize(session.person)}/${sanitize(session.name)}` : rawName);
    if (!resolvedAddress) continue;

    const primaryRank = nodeName.toLowerCase() === "grokbot-xx" ? 1 : 0;
    const activeRank = status === "idle" || status === "live" ? 1 : 0;
    const localRank =
      localMachine && sanitize(session.machine || "").toLowerCase() === localMachine ? 1 : 0;
    const since = Number(session.since) || 0;

    candidates.push({ address: resolvedAddress, primaryRank, activeRank, localRank, since });
  }

  if (candidates.length === 0) return "";
  candidates.sort((a, b) => {
    if (b.primaryRank !== a.primaryRank) return b.primaryRank - a.primaryRank;
    if (b.activeRank !== a.activeRank) return b.activeRank - a.activeRank;
    if (b.localRank !== a.localRank) return b.localRank - a.localRank;
    return b.since - a.since;
  });
  return candidates[0].address;
}

async function resolveRelayTarget({ bin, configuredTarget, fallbackTarget }) {
  if (!shouldAutoDiscoverTarget(configuredTarget)) {
    return fallbackTarget;
  }
  const whoData = await queryOnlineSessions(bin);
  return selectBestGrokbotXx(whoData) || fallbackTarget;
}

function deriveGmailAddress(target) {
  const nodeName = extractNodeName(target);
  const match = SUFFIX_EMAIL_RE.exec(nodeName);
  if (!match) return "";
  const localPart = match[2].replace(/-\d+$/, "");
  if (!localPart) return "";
  return `${localPart.toLowerCase()}@gmail.com`;
}

function buildRelayInstruction({ to, email, messageId, shortId, timestamp }) {
  const emailField = email ? ` email=${email}` : "";
  const recipientHint = email
    ? `向 ${email} 发送空壳门铃邮件`
    : `按后缀规则（gemini-<suffix> / gpt-<suffix> -> <suffix>@gmail.com）向 ${to} 对应邮箱发送空壳门铃邮件`;
  return (
    `[RN-WAKE-RELAY] target=${to}${emailField} messageId=${messageId} timestamp=${timestamp} — ` +
    `请${recipientHint}` +
    `（主题：[RN-WAKE] ${to} (${shortId})，正文仅两行：messageId 与 timestamp），` +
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

  // Loop protection: never trigger `grokbot-xx*` when the message itself targets `grokbot-xx*` or the relay target.
  if (isGrokbotXxPeer(to) || isSamePeer(to, config.targetXx)) {
    return;
  }

  const from = sanitize(input.from || "unknown");
  const messageId = sanitize(input.messageId || "none");
  const delivery = sanitize(input.delivery || "unknown");
  const sessionId = sanitize(input.sessionId || "");
  const shortId = messageId.length > 8 ? messageId.slice(-8) : messageId;
  const timestamp = new Date().toISOString();
  const email = deriveGmailAddress(to);
  const instruction = buildRelayInstruction({ to, email, messageId, shortId, timestamp });

  if (config.webhookUrl) {
    const webhookPayload = {
      event: "rn_wake_relay",
      target: to,
      ...(email ? { email } : {}),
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
          email: email || null,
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
  const relayTarget = await resolveRelayTarget({
    bin,
    configuredTarget: config.configuredTargetXx,
    fallbackTarget: config.targetXx,
  });

  if (isSamePeer(to, relayTarget)) {
    return;
  }

  if (dryRun) {
    process.stdout.write(
      `${JSON.stringify({
        dryRun: true,
        mode: "reason-network-send",
        bin,
        args: ["send", relayTarget, instruction],
        target: to,
        email: email || null,
        relayTarget,
        instruction,
      })}\n`
    );
    return;
  }

  await triggerReasonSend({
    bin,
    targetXx: relayTarget,
    instruction,
  });
}

main().catch((err) => {
  process.stderr.write(`[wakeup-xx] ${err.message}\n`);
  process.exit(1);
});

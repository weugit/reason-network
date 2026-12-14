#!/usr/bin/env node
/**
 * Zero-dependency local bridge exposing Reason cloud-hosted assistants (e.g. `Chief of Staff`)
 * as online Reason Network sessions so teammates and ACP hosts (such as T3 Code's Reason Network
 * dropdown) can message them directly with UTF-8 support and `--reply-to` threading.
 *
 * How it works:
 *   1. Discovers cloud assistants via `reason reasons --json`.
 *   2. Normalizes each assistant name into a Reason Network session slug
 *      (e.g. `Chief of Staff` -> `chief-of-staff`).
 *   3. Runs a supervised `reason-network listen --as <slug> --wait <secs>` loop per assistant
 *      with exponential backoff on errors and a clear `doing` status line.
 *   4. On incoming messages, marks `doing` as busy, invokes
 *      `reason reasons ask "<Original Name>" "<message>" --json --non-interactive --no-color`,
 *      extracts the reply text (or a sanitized readable error on failure/timeout), and sends it
 *      back to `from` via `reason-network send <from> --from <slug> --reply-to <id> -` over UTF-8 stdin.
 *
 * Environment overrides (optional; defaults work out of the box):
 *   RN_CLOUD_BRIDGE_REASON_BIN       Path to `reason` executable
 *   RN_CLOUD_BRIDGE_NETWORK_BIN      Path to `reason-network` executable
 *   RN_CLOUD_BRIDGE_LISTEN_WAIT_SECS Seconds per `listen` call (default: 300)
 *   RN_CLOUD_BRIDGE_ASK_TIMEOUT_MS   Timeout for `reason reasons ask` in ms (default: 240000)
 *   RN_CLOUD_BRIDGE_ASK_QUEUE        Set to `1` to pass `--queue` to `reason reasons ask`
 *   RN_CLOUD_BRIDGE_REFRESH_SECS     Re-discover assistants interval in seconds (default: 300, 0 disables)
 *   RN_CLOUD_BRIDGE_ONLY             Optional comma-separated assistant names/slugs to bridge
 *   RN_CLOUD_BRIDGE_LOG_FILE         Log file path (default: ~/.reason/acp/reason-cloud-bridge.log)
 *   RN_CLOUD_BRIDGE_PID_FILE         PID lock file path (default: ~/.reason/acp/reason-cloud-bridge.pid)
 */

import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { spawn } from "node:child_process";

const ACP_DIR = path.join(os.homedir(), ".reason", "acp");
const DEFAULT_LOG_FILE = path.join(ACP_DIR, "reason-cloud-bridge.log");
const DEFAULT_PID_FILE = path.join(ACP_DIR, "reason-cloud-bridge.pid");

const LISTEN_WAIT_SECS = clampInt(process.env.RN_CLOUD_BRIDGE_LISTEN_WAIT_SECS, 300, 15, 600);
const ASK_TIMEOUT_MS = clampInt(process.env.RN_CLOUD_BRIDGE_ASK_TIMEOUT_MS, 240_000, 10_000, 600_000);
const DISCOVER_TIMEOUT_MS = 30_000;
const SEND_TIMEOUT_MS = 30_000;
const HOOK_TIMEOUT_MS = 10_000;
const REFRESH_SECS = clampInt(process.env.RN_CLOUD_BRIDGE_REFRESH_SECS, 300, 0, 86_400);
const ASK_QUEUE = /^(1|true|yes)$/i.test(String(process.env.RN_CLOUD_BRIDGE_ASK_QUEUE || "").trim());

const MAX_LOG_BYTES = 5 * 1024 * 1024;
const MAX_CLI_ARG_CHARS = process.platform === "win32" ? 24_000 : 100_000;
const MAX_REPLY_BYTES = 60 * 1024;

const LOG_FILE = (process.env.RN_CLOUD_BRIDGE_LOG_FILE || "").trim() || DEFAULT_LOG_FILE;
const PID_FILE = (process.env.RN_CLOUD_BRIDGE_PID_FILE || "").trim() || DEFAULT_PID_FILE;

const AGENT_ENV_EXACT = new Set([
  "REASON_NETWORK_AGENT",
  "TINCAN_AGENT",
  "REASON_NETWORK_SESSION",
  "TINCAN_SESSION",
  "CLAUDECODE",
  "CLAUDE_CODE_SESSION_ID",
  "CODEX_THREAD_ID",
  "CODEX_SESSION_ID",
  "GROK_SESSION_ID",
  "GROK_WORKSPACE_ROOT",
  "GEMINI_CLI",
  "CURSOR_AGENT",
  "OPENCODE",
  "COPILOT_CLI",
  "COPILOT_AGENT_SESSION_ID",
  "AI_AGENT",
]);

const activeChildren = new Set();
const workers = new Map();
let shuttingDown = false;
let pidLockOwned = false;

function clampInt(raw, fallback, min, max) {
  const n = Number.parseInt(String(raw ?? ""), 10);
  if (!Number.isFinite(n)) return fallback;
  return Math.min(max, Math.max(min, n));
}

function redactSecrets(text) {
  let s = String(text ?? "");
  s = s.replace(/\bBearer\s+[A-Za-z0-9._~+/=-]{8,}/gi, "Bearer [REDACTED]");
  s = s.replace(/\beyJ[A-Za-z0-9_-]{10,}\.[A-Za-z0-9_-]{10,}\.[A-Za-z0-9_-]{10,}\b/g, "[REDACTED_JWT]");
  s = s.replace(/\brn1-[A-Za-z0-9_-]{8,}\b/g, "rn1-[REDACTED]");
  s = s.replace(/\b(?:sk|rk|pk|api|tok)[-_][A-Za-z0-9_-]{12,}\b/gi, "[REDACTED_KEY]");
  s = s.replace(
    /((?:token|secret|password|passwd|api[_-]?key|authorization|cookie)\s*[:=]\s*["']?)[^\s"',;}{]{6,}/gi,
    "$1[REDACTED]"
  );
  return s;
}

function oneLine(text, maxLen = 200) {
  const clean = redactSecrets(text).replace(/[\r\n\t]+/g, " ").replace(/\s+/g, " ").trim();
  if (clean.length <= maxLen) return clean;
  return `${clean.slice(0, Math.max(0, maxLen - 1))}…`;
}

function ensureParentDir(filePath) {
  fs.mkdirSync(path.dirname(filePath), { recursive: true });
}

function rotateLogIfNeeded() {
  try {
    if (!fs.existsSync(LOG_FILE)) return;
    const stat = fs.statSync(LOG_FILE);
    if (stat.size >= MAX_LOG_BYTES) {
      const backup = `${LOG_FILE}.1`;
      try {
        fs.unlinkSync(backup);
      } catch {
        // Ignore if backup does not exist.
      }
      fs.renameSync(LOG_FILE, backup);
    }
  } catch {
    // Never fail bridge startup because of log rotation.
  }
}

function log(level, message) {
  const ts = new Date().toISOString();
  const safe = redactSecrets(message).replace(/\r?\n/g, "\\n");
  const line = `${ts} [${level}] [pid=${process.pid}] ${safe}\n`;
  try {
    ensureParentDir(LOG_FILE);
    fs.appendFileSync(LOG_FILE, line, "utf8");
  } catch {
    // Ignore log write failure.
  }
  if (process.stdout.isTTY || process.argv.includes("--console")) {
    process.stdout.write(line);
  }
}

function isPidAlive(pid) {
  if (!Number.isInteger(pid) || pid <= 0) return false;
  try {
    process.kill(pid, 0);
    return true;
  } catch (err) {
    return err && err.code === "EPERM";
  }
}

function acquirePidLock() {
  ensureParentDir(PID_FILE);
  for (let attempt = 0; attempt < 2; attempt += 1) {
    try {
      fs.writeFileSync(PID_FILE, `${process.pid}\n`, { encoding: "utf8", flag: "wx" });
      pidLockOwned = true;
      return true;
    } catch (err) {
      if (!err || err.code !== "EEXIST") {
        throw err;
      }
      let existingPid = 0;
      try {
        existingPid = Number.parseInt(fs.readFileSync(PID_FILE, "utf8").trim(), 10);
      } catch {
        existingPid = 0;
      }
      if (existingPid > 0 && existingPid !== process.pid && isPidAlive(existingPid)) {
        log("INFO", `Another reason-cloud-bridge instance is already running (PID ${existingPid}); exiting.`);
        return false;
      }
      try {
        fs.unlinkSync(PID_FILE);
      } catch {
        // Retry once if another process raced removal.
      }
    }
  }
  throw new Error(`Could not acquire PID lock at ${PID_FILE}`);
}

function releasePidLock() {
  if (!pidLockOwned) return;
  try {
    if (fs.existsSync(PID_FILE)) {
      const content = Number.parseInt(fs.readFileSync(PID_FILE, "utf8").trim(), 10);
      if (content === process.pid) {
        fs.unlinkSync(PID_FILE);
      }
    }
  } catch {
    // Best-effort cleanup.
  } finally {
    pidLockOwned = false;
  }
}

function resolveNetworkBin() {
  const override = (process.env.RN_CLOUD_BRIDGE_NETWORK_BIN || process.env.RN_WAKEUP_BIN || "").trim();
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
      // Keep searching.
    }
  }
  return exe;
}

function resolveReasonBin() {
  const override = (process.env.RN_CLOUD_BRIDGE_REASON_BIN || "").trim();
  if (override) return override;
  const exe = process.platform === "win32" ? "reason.exe" : "reason";
  const candidates =
    process.platform === "win32"
      ? [
          path.join(process.env.LOCALAPPDATA || path.join(os.homedir(), "AppData", "Local"), "Reason", "bin", exe),
          path.join(os.homedir(), ".reason", "bin", exe),
        ]
      : [
          path.join(os.homedir(), ".local", "bin", exe),
          path.join(os.homedir(), ".reason", "bin", exe),
          "/usr/local/bin/reason",
        ];
  for (const candidate of candidates) {
    try {
      if (fs.existsSync(candidate)) return candidate;
    } catch {
      // Keep searching.
    }
  }
  return exe;
}

function cleanEnv() {
  const env = {};
  for (const [k, v] of Object.entries(process.env)) {
    if (v === undefined) continue;
    const upper = k.toUpperCase();
    if (AGENT_ENV_EXACT.has(upper) || upper.startsWith("CODEX_SANDBOX")) continue;
    env[k] = v;
  }
  env.NO_COLOR = "1";
  return env;
}

function killProcessTree(child) {
  if (!child || child.exitCode !== null || child.killed) return;
  try {
    if (process.platform === "win32" && child.pid) {
      const killer = spawn("taskkill", ["/PID", String(child.pid), "/T", "/F"], {
        windowsHide: true,
        stdio: "ignore",
      });
      killer.on("error", () => {
        try {
          child.kill("SIGKILL");
        } catch {
          // Ignore.
        }
      });
    } else {
      child.kill("SIGTERM");
      setTimeout(() => {
        if (child.exitCode === null) {
          try {
            child.kill("SIGKILL");
          } catch {
            // Ignore.
          }
        }
      }, 2_000).unref();
    }
  } catch {
    // Ignore termination errors.
  }
}

function runProcess(bin, args, options = {}) {
  const {
    cwd = os.homedir(),
    timeoutMs = 0,
    stdinText = null,
    onSpawn = null,
  } = options;

  return new Promise((resolve, reject) => {
    const child = spawn(bin, args, {
      cwd,
      env: cleanEnv(),
      windowsHide: true,
      shell: false,
      stdio: [stdinText !== null ? "pipe" : "ignore", "pipe", "pipe"],
    });

    activeChildren.add(child);
    if (typeof onSpawn === "function") {
      try {
        onSpawn(child);
      } catch {
        // Ignore hook errors.
      }
    }

    const stdoutChunks = [];
    const stderrChunks = [];
    let timedOut = false;
    let settled = false;

    let timer = null;
    if (timeoutMs > 0) {
      timer = setTimeout(() => {
        timedOut = true;
        killProcessTree(child);
      }, timeoutMs);
      timer.unref();
    }

    const cleanup = () => {
      if (timer) clearTimeout(timer);
      activeChildren.delete(child);
    };

    child.stdout.on("data", (chunk) => stdoutChunks.push(chunk));
    child.stderr.on("data", (chunk) => stderrChunks.push(chunk));

    child.on("error", (err) => {
      if (settled) return;
      settled = true;
      cleanup();
      reject(err);
    });

    child.on("close", (code, signal) => {
      if (settled) return;
      settled = true;
      cleanup();
      resolve({
        code: code ?? -1,
        signal: signal || null,
        timedOut,
        stdout: Buffer.concat(stdoutChunks).toString("utf8"),
        stderr: Buffer.concat(stderrChunks).toString("utf8"),
      });
    });

    if (stdinText !== null && child.stdin) {
      child.stdin.on("error", () => {
        // Ignore EPIPE if child closed early.
      });
      child.stdin.end(Buffer.from(String(stdinText), "utf8"));
    }
  });
}

function sleep(ms) {
  return new Promise((resolve) => {
    const t = setTimeout(resolve, ms);
    t.unref();
  });
}

function slugifyAssistantName(name, fallbackId = "") {
  const normalized = String(name || "")
    .normalize("NFKD")
    .replace(/[\u0300-\u036f]/g, "")
    .toLowerCase()
    .replace(/[^a-z0-9]+/g, "-")
    .replace(/^-+|-+$/g, "")
    .slice(0, 40)
    .replace(/-+$/g, "");
  if (normalized) return normalized;
  const idPart = String(fallbackId || "")
    .toLowerCase()
    .replace(/[^a-z0-9]+/g, "")
    .slice(0, 8);
  return idPart ? `reason-${idPart}` : "reason-assistant";
}

function decodeXmlAttr(value) {
  return String(value || "")
    .replace(/&quot;/g, '"')
    .replace(/&lt;/g, "<")
    .replace(/&gt;/g, ">")
    .replace(/&amp;/g, "&");
}

function parseAttributes(attrText) {
  const attrs = {};
  const re = /([a-zA-Z0-9_-]+)="([^"]*)"/g;
  let m;
  while ((m = re.exec(attrText)) !== null) {
    attrs[m[1]] = decodeXmlAttr(m[2]);
  }
  return attrs;
}

function parseListenMessages(stdout) {
  const messages = [];
  const re = /<reason-message\s+([^>]+)>([\s\S]*?)<\/reason-message>/g;
  let m;
  while ((m = re.exec(stdout)) !== null) {
    const attrs = parseAttributes(m[1]);
    const body = m[2].replace(/^\r?\n/, "").replace(/\r?\n$/, "").trim();
    messages.push({
      id: attrs.id || "",
      from: attrs.from || "",
      agent: attrs.agent || "",
      repo: attrs.repo || "",
      via: attrs.via || "",
      replyTo: attrs.reply_to || "",
      body,
    });
  }
  return messages;
}

function stripMachine(addr) {
  const s = String(addr || "").trim();
  const idx = s.lastIndexOf("@");
  return idx >= 0 ? s.slice(0, idx) : s;
}

function extractSessionName(addr) {
  const clean = stripMachine(addr);
  const slash = clean.indexOf("/");
  return slash >= 0 ? clean.slice(slash + 1) : clean;
}

function isSelfSender(fromAddr, slug) {
  return extractSessionName(fromAddr).toLowerCase() === String(slug || "").toLowerCase();
}

function truncateUtf8Bytes(text, maxBytes) {
  const buf = Buffer.from(String(text || ""), "utf8");
  if (buf.length <= maxBytes) return String(text || "");
  const suffix = "\n\n[Reply truncated to fit Reason Network 64 KiB message limit.]";
  const suffixBytes = Buffer.byteLength(suffix, "utf8");
  let end = Math.max(0, maxBytes - suffixBytes);
  // Avoid splitting a multi-byte UTF-8 character.
  while (end > 0 && (buf[end] & 0xc0) === 0x80) {
    end -= 1;
  }
  return buf.subarray(0, end).toString("utf8") + suffix;
}

function extractTextFromValue(value, depth = 0) {
  if (depth > 8 || value === null || value === undefined) return "";
  if (typeof value === "string") return value.trim();
  if (Array.isArray(value)) {
    // Check if this is an array of content blocks [{ type: "text", text: "..." }]
    const textBlocks = value
      .filter((item) => item && typeof item === "object" && (item.type === "text" || item.type === "output_text"))
      .map((item) => (typeof item.text === "string" ? item.text : typeof item.content === "string" ? item.content : ""))
      .filter(Boolean);
    if (textBlocks.length > 0) return textBlocks.join("\n").trim();

    // Check if this is an array of chat messages [{ role: "assistant", content: ... }]
    for (let i = value.length - 1; i >= 0; i -= 1) {
      const item = value[i];
      if (item && typeof item === "object" && /^(assistant|model|reason)$/i.test(String(item.role || ""))) {
        const extracted = extractTextFromValue(item.content ?? item.text ?? item.message ?? item, depth + 1);
        if (extracted) return extracted;
      }
    }

    // Fallback: join string elements or take last non-empty element
    const parts = value.map((item) => extractTextFromValue(item, depth + 1)).filter(Boolean);
    return parts.join("\n").trim();
  }
  if (typeof value === "object") {
    const preferredKeys = [
      "reply",
      "response",
      "answer",
      "final_reply",
      "finalReply",
      "output_text",
      "outputText",
      "assistant_reply",
      "assistantReply",
      "assistant_message",
      "assistantMessage",
      "output",
      "text",
      "content",
      "message",
      "result",
      "messages",
      "data",
    ];
    for (const key of preferredKeys) {
      if (Object.prototype.hasOwnProperty.call(value, key) && value[key] !== null && value[key] !== undefined) {
        const extracted = extractTextFromValue(value[key], depth + 1);
        if (extracted) return extracted;
      }
    }
  }
  return "";
}

function extractErrorFromValue(value) {
  if (!value || typeof value !== "object") return "";
  if (typeof value.error === "string" && value.error.trim()) return value.error.trim();
  if (value.error && typeof value.error === "object") {
    if (typeof value.error.message === "string" && value.error.message.trim()) return value.error.message.trim();
    if (typeof value.error.code === "string" && value.error.code.trim()) return value.error.code.trim();
  }
  if (typeof value.message === "string" && value.ok === false && value.message.trim()) return value.message.trim();
  return "";
}

function parseAskOutput(stdout) {
  const raw = String(stdout || "").trim();
  if (!raw) return { text: "", error: "", parsed: false };

  // 1. Try single JSON document.
  try {
    const obj = JSON.parse(raw);
    const err = extractErrorFromValue(obj);
    const text = extractTextFromValue(obj);
    return { text, error: err, parsed: true };
  } catch {
    // Try NDJSON / JSONL stream below.
  }

  // 2. Try newline-delimited JSON objects.
  const lines = raw.split(/\r?\n/).map((l) => l.trim()).filter(Boolean);
  const jsonObjects = [];
  for (const line of lines) {
    if (!line.startsWith("{") && !line.startsWith("[")) continue;
    try {
      jsonObjects.push(JSON.parse(line));
    } catch {
      // Ignore non-JSON lines mixed into output.
    }
  }
  if (jsonObjects.length > 0) {
    // Prefer explicit final reply/result objects from the tail.
    for (let i = jsonObjects.length - 1; i >= 0; i -= 1) {
      const obj = jsonObjects[i];
      const err = extractErrorFromValue(obj);
      if (err) return { text: "", error: err, parsed: true };
      const text = extractTextFromValue(obj);
      if (text) return { text, error: "", parsed: true };
    }
    // Check delta streaming events if present.
    const deltas = jsonObjects
      .map((obj) => (obj && typeof obj === "object" && typeof obj.delta === "string" ? obj.delta : ""))
      .filter(Boolean);
    if (deltas.length > 0) {
      return { text: deltas.join("").trim(), error: "", parsed: true };
    }
    return { text: "", error: "", parsed: true };
  }

  // 3. Fallback: plain text stdout.
  return { text: raw, error: "", parsed: false };
}

async function discoverAssistants(reasonBin) {
  const res = await runProcess(reasonBin, ["reasons", "--json", "--non-interactive", "--no-color"], {
    timeoutMs: DISCOVER_TIMEOUT_MS,
  });
  if (res.timedOut) {
    throw new Error(`reason reasons --json timed out after ${DISCOVER_TIMEOUT_MS}ms`);
  }
  if (res.code !== 0) {
    const detail = oneLine(res.stderr || res.stdout || `exit code ${res.code}`);
    throw new Error(`reason reasons --json failed (code=${res.code}): ${detail}`);
  }
  const parsed = JSON.parse(res.stdout.trim() || "{}");
  const rawItems = Array.isArray(parsed)
    ? parsed
    : Array.isArray(parsed.items)
      ? parsed.items
      : Array.isArray(parsed.reasons)
        ? parsed.reasons
        : [];

  const filterRaw = (process.env.RN_CLOUD_BRIDGE_ONLY || "").trim();
  const filterSet = filterRaw
    ? new Set(
        filterRaw
          .split(",")
          .map((s) => s.trim().toLowerCase())
          .filter(Boolean)
      )
    : null;

  const usedSlugs = new Set();
  const assistants = [];
  for (const item of rawItems) {
    if (!item || typeof item !== "object") continue;
    const name = String(item.name || "").trim();
    const id = String(item.id || "").trim();
    if (!name && !id) continue;
    const displayName = name || id;
    const baseSlug = slugifyAssistantName(displayName, id);

    if (filterSet) {
      const matched =
        filterSet.has(displayName.toLowerCase()) ||
        filterSet.has(baseSlug.toLowerCase()) ||
        (id && filterSet.has(id.toLowerCase()));
      if (!matched) continue;
    }

    let slug = baseSlug;
    let suffix = 2;
    while (usedSlugs.has(slug)) {
      const tail = `-${suffix}`;
      slug = `${baseSlug.slice(0, Math.max(1, 40 - tail.length))}${tail}`;
      suffix += 1;
    }
    usedSlugs.add(slug);

    assistants.push({
      id,
      name: displayName,
      slug,
      main: Boolean(item.main),
      sessionId: String(item.session_id || "").trim(),
    });
  }
  return assistants;
}

async function isSessionOnline(networkBin, slug) {
  try {
    const res = await runProcess(networkBin, ["who", "--json"], { timeoutMs: HOOK_TIMEOUT_MS });
    if (res.code !== 0) return false;
    const dir = JSON.parse(res.stdout || "{}");
    const sessions = Array.isArray(dir.sessions) ? dir.sessions : [];
    return sessions.some(
      (s) => s && typeof s === "object" && String(s.name || "").toLowerCase() === slug.toLowerCase() && s.status !== "offline"
    );
  } catch {
    return false;
  }
}

async function setDoing(networkBin, slug, doingText) {
  try {
    const res = await runProcess(
      networkBin,
      ["hook", "cli", "doing", "--session", slug, "--doing", oneLine(doingText, 180)],
      { timeoutMs: HOOK_TIMEOUT_MS }
    );
    if (res.code !== 0) {
      log("WARN", `[${slug}] failed to update doing (code=${res.code}): ${oneLine(res.stderr || res.stdout)}`);
    }
  } catch (err) {
    log("WARN", `[${slug}] failed to update doing: ${oneLine(err.message)}`);
  }
}

async function sendReply(networkBin, { fromSlug, toAddr, replyToId, body }) {
  const safeBody = truncateUtf8Bytes(body, MAX_REPLY_BYTES);
  const args = ["send", toAddr, "--from", fromSlug];
  if (replyToId) {
    args.push("--reply-to", replyToId);
  }
  args.push("-");

  const res = await runProcess(networkBin, args, {
    timeoutMs: SEND_TIMEOUT_MS,
    stdinText: safeBody,
  });
  if (res.timedOut) {
    throw new Error(`reason-network send timed out after ${SEND_TIMEOUT_MS}ms`);
  }
  if (res.code !== 0) {
    throw new Error(`reason-network send failed (code=${res.code}): ${oneLine(res.stderr || res.stdout)}`);
  }
  return res.stdout.trim();
}

async function askCloudAssistant(reasonBin, assistant, promptText) {
  let cleanPrompt = String(promptText || "").trim();
  if (cleanPrompt.length > MAX_CLI_ARG_CHARS) {
    cleanPrompt = `${cleanPrompt.slice(0, MAX_CLI_ARG_CHARS)}\n\n[Message truncated to fit CLI argument length limit.]`;
  }
  const args = ["reasons", "ask", assistant.name, cleanPrompt, "--json", "--non-interactive", "--no-color"];
  if (ASK_QUEUE) {
    args.splice(4, 0, "--queue");
  }

  const startedAt = Date.now();
  const res = await runProcess(reasonBin, args, { timeoutMs: ASK_TIMEOUT_MS });
  const elapsedMs = Date.now() - startedAt;

  if (res.timedOut) {
    return {
      ok: false,
      elapsedMs,
      reply: `[Reason Cloud Bridge] Request to "${assistant.name}" timed out after ${Math.round(ASK_TIMEOUT_MS / 1000)}s.`,
    };
  }

  const parsed = parseAskOutput(res.stdout);
  if (res.code !== 0) {
    const errDetail = oneLine(parsed.error || res.stderr || res.stdout || `exit code ${res.code}`, 300);
    return {
      ok: false,
      elapsedMs,
      reply: `[Reason Cloud Bridge] "${assistant.name}" returned an error (exit ${res.code}): ${errDetail}`,
    };
  }

  if (parsed.error && !parsed.text) {
    return {
      ok: false,
      elapsedMs,
      reply: `[Reason Cloud Bridge] "${assistant.name}" returned an error: ${oneLine(parsed.error, 300)}`,
    };
  }

  if (!parsed.text) {
    return {
      ok: true,
      elapsedMs,
      reply: `[Reason Cloud Bridge] "${assistant.name}" completed the request with no text reply.`,
    };
  }

  return {
    ok: true,
    elapsedMs,
    reply: parsed.text,
  };
}

function defaultDoing(assistant) {
  return `Reason cloud assistant (${assistant.name})`;
}

async function handleIncomingMessage(ctx, assistant, msg) {
  const { reasonBin, networkBin } = ctx;
  const slug = assistant.slug;

  if (!msg.from) {
    log("WARN", `[${slug}] ignoring message without sender (id=${msg.id || "none"})`);
    return;
  }
  if (isSelfSender(msg.from, slug)) {
    log("WARN", `[${slug}] ignoring self-sent message (id=${msg.id || "none"})`);
    return;
  }

  const bodyBytes = Buffer.byteLength(msg.body || "", "utf8");
  log("INFO", `[${slug}] received message id=${msg.id || "none"} from=${msg.from} bytes=${bodyBytes}`);

  await setDoing(networkBin, slug, `Handling message from ${msg.from}`);

  let askResult;
  if (!msg.body) {
    askResult = {
      ok: false,
      elapsedMs: 0,
      reply: `[Reason Cloud Bridge] Received an empty message for "${assistant.name}".`,
    };
  } else {
    try {
      askResult = await askCloudAssistant(reasonBin, assistant, msg.body);
    } catch (err) {
      askResult = {
        ok: false,
        elapsedMs: 0,
        reply: `[Reason Cloud Bridge] Failed to invoke "${assistant.name}": ${oneLine(err.message, 240)}`,
      };
    }
  }

  try {
    const receipt = await sendReply(networkBin, {
      fromSlug: slug,
      toAddr: msg.from,
      replyToId: msg.id,
      body: askResult.reply,
    });
    const replyBytes = Buffer.byteLength(askResult.reply || "", "utf8");
    log(
      askResult.ok ? "INFO" : "WARN",
      `[${slug}] replied to=${msg.from} reply_to=${msg.id || "none"} ok=${askResult.ok} elapsedMs=${askResult.elapsedMs} replyBytes=${replyBytes} receipt="${oneLine(receipt, 120)}"`
    );
  } catch (err) {
    log("ERROR", `[${slug}] failed to send reply to=${msg.from} reply_to=${msg.id || "none"}: ${oneLine(err.message)}`);
  } finally {
    await setDoing(networkBin, slug, defaultDoing(assistant));
  }
}

function startAssistantWorker(ctx, assistant) {
  const { networkBin } = ctx;
  const slug = assistant.slug;
  if (workers.has(slug)) return;

  const state = {
    assistant,
    stopped: false,
    doingApplied: false,
    currentListenChild: null,
  };
  workers.set(slug, state);

  const runLoop = async () => {
    let backoffMs = 1_000;
    log("INFO", `[${slug}] worker starting for cloud assistant "${assistant.name}" (id=${assistant.id || "unknown"})`);

    while (!shuttingDown && !state.stopped) {
      let doingTimer = null;
      try {
        const res = await runProcess(
          networkBin,
          ["listen", "--as", slug, "--wait", String(LISTEN_WAIT_SECS)],
          {
            onSpawn: (child) => {
              state.currentListenChild = child;
              if (!state.doingApplied) {
                doingTimer = setTimeout(async () => {
                  if (shuttingDown || state.stopped || child.exitCode !== null) return;
                  const online = await isSessionOnline(networkBin, slug);
                  if (online && !shuttingDown && !state.stopped) {
                    await setDoing(networkBin, slug, defaultDoing(assistant));
                    state.doingApplied = true;
                    log("INFO", `[${slug}] online and listening (doing="${defaultDoing(assistant)}")`);
                  }
                }, 600);
                doingTimer.unref();
              }
            },
          }
        );
        state.currentListenChild = null;
        if (doingTimer) clearTimeout(doingTimer);

        if (shuttingDown || state.stopped) break;

        if (res.code !== 0) {
          state.doingApplied = false;
          const detail = oneLine(res.stderr || res.stdout || `exit code ${res.code}`);
          log("WARN", `[${slug}] listen exited with code=${res.code} (${detail}); retrying in ${backoffMs}ms`);
          await sleep(backoffMs);
          backoffMs = Math.min(30_000, backoffMs * 2);
          continue;
        }

        backoffMs = 1_000;
        const messages = parseListenMessages(res.stdout);
        if (messages.length === 0) {
          // Normal timeout renewal (`No messages in Ns...`); ensure `doing` is still populated.
          if (!state.doingApplied) {
            await setDoing(networkBin, slug, defaultDoing(assistant));
            state.doingApplied = true;
          }
          continue;
        }

        for (const msg of messages) {
          if (shuttingDown || state.stopped) break;
          await handleIncomingMessage(ctx, assistant, msg);
        }
      } catch (err) {
        state.currentListenChild = null;
        if (doingTimer) clearTimeout(doingTimer);
        if (shuttingDown || state.stopped) break;
        state.doingApplied = false;
        log("ERROR", `[${slug}] listen loop error: ${oneLine(err.message)}; retrying in ${backoffMs}ms`);
        await sleep(backoffMs);
        backoffMs = Math.min(30_000, backoffMs * 2);
      }
    }

    log("INFO", `[${slug}] worker stopped`);
  };

  runLoop().catch((err) => {
    log("ERROR", `[${slug}] fatal worker error: ${oneLine(err.message)}`);
  });
}

async function discoverAndStartWorkers(ctx) {
  const assistants = await discoverAssistants(ctx.reasonBin);
  if (assistants.length === 0) {
    log("WARN", "No Reason cloud assistants discovered via `reason reasons --json`.");
    return 0;
  }
  for (const assistant of assistants) {
    if (!workers.has(assistant.slug)) {
      startAssistantWorker(ctx, assistant);
    }
  }
  return assistants.length;
}

function shutdown(signalName) {
  if (shuttingDown) return;
  shuttingDown = true;
  log("INFO", `Received ${signalName}; shutting down ${workers.size} worker(s)...`);
  for (const state of workers.values()) {
    state.stopped = true;
    if (state.currentListenChild) {
      killProcessTree(state.currentListenChild);
    }
  }
  for (const child of activeChildren) {
    killProcessTree(child);
  }
  releasePidLock();
  process.exit(0);
}

process.on("SIGINT", () => shutdown("SIGINT"));
process.on("SIGTERM", () => shutdown("SIGTERM"));
process.on("SIGHUP", () => shutdown("SIGHUP"));
process.on("exit", () => releasePidLock());
process.on("uncaughtException", (err) => {
  log("ERROR", `Uncaught exception: ${oneLine(err && err.stack ? err.stack : String(err), 500)}`);
});
process.on("unhandledRejection", (reason) => {
  log("ERROR", `Unhandled rejection: ${oneLine(reason && reason.stack ? reason.stack : String(reason), 500)}`);
});

async function main() {
  rotateLogIfNeeded();
  if (!acquirePidLock()) {
    process.exit(0);
  }

  const ctx = {
    reasonBin: resolveReasonBin(),
    networkBin: resolveNetworkBin(),
  };

  log(
    "INFO",
    `Starting reason-cloud-bridge (reasonBin="${ctx.reasonBin}", networkBin="${ctx.networkBin}", listenWait=${LISTEN_WAIT_SECS}s, askTimeout=${ASK_TIMEOUT_MS}ms, refresh=${REFRESH_SECS}s)`
  );

  // Initial discovery with retry backoff so transient network/CLI issues never silently kill the daemon.
  let retryMs = 2_000;
  while (!shuttingDown) {
    try {
      const count = await discoverAndStartWorkers(ctx);
      if (count > 0) {
        log("INFO", `Discovery succeeded: managing ${workers.size} assistant worker(s) [${[...workers.keys()].join(", ")}]`);
        break;
      }
      log("WARN", `No assistants available yet; retrying discovery in ${retryMs}ms`);
    } catch (err) {
      log("ERROR", `Discovery failed: ${oneLine(err.message)}; retrying in ${retryMs}ms`);
    }
    await sleep(retryMs);
    retryMs = Math.min(30_000, retryMs * 2);
  }

  if (REFRESH_SECS > 0 && !shuttingDown) {
    const interval = setInterval(async () => {
      if (shuttingDown) return;
      try {
        await discoverAndStartWorkers(ctx);
      } catch (err) {
        log("WARN", `Periodic discovery refresh failed: ${oneLine(err.message)}`);
      }
    }, REFRESH_SECS * 1000);
    // Keep event loop alive even if all workers are temporarily sleeping.
    interval.ref();
  }
}

main().catch((err) => {
  log("ERROR", `Bridge startup failed: ${oneLine(err && err.stack ? err.stack : String(err), 500)}`);
  releasePidLock();
  process.exit(1);
});

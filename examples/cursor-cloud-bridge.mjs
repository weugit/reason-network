#!/usr/bin/env node
/**
 * Zero-dependency local bridge exposing Cursor Cloud Agents REST API v1 (`api.cursor.com`)
 * as an online Reason Network session so teammates and ACP hosts (such as T3 Code's Reason
 * Network dropdown) can launch and continue Cursor Cloud Agents with UTF-8 support,
 * T3 Code handoff envelope unwrapping, per-peer session continuity, and `--reply-to` threading.
 *
 * How it works:
 *   1. Loads `CURSOR_API_KEY` by priority:
 *      (1) `CURSOR_API_KEY` environment variable;
 *      (2) `CURSOR_API_KEY_FILE` environment variable (auto-decrypts `.dpapi` via Windows DPAPI, else plaintext);
 *      (3) Default Windows DPAPI encrypted file `~/.config/cursor/api-key.dpapi` (preferred, zero plaintext on disk);
 *      (4) Legacy fallbacks `~/.config/cursor/api-key.txt` or `~/.cloud-acp/credentials.json`.
 *      Registers the secret (and its Basic auth token) for redaction so it is never logged or echoed.
 *   2. Runs a supervised `reason-network listen --as <name> --wait <secs>` loop with exponential
 *      backoff, clean child environment, `cwd = ~`, PID lock, and descriptive `doing` status.
 *   3. On an incoming Reason Network message:
 *      - Unwraps T3 Code XML / 35KB handoff envelopes to extract the real user message and
 *        condense recent thread context.
 *      - Handles control commands (`/new`, `/archive`, `/status`, `/repo`, `/branch`, `/models`, `/model`, `/help`)
 *        and inline directives (`repo:`, `branch:`, `model:`).
 *      - Supports lazy on-demand key setup: starts online even before a key is configured, and on
 *        the first real prompt or `/models` request opens the Cursor Cloud Agents dashboard + a
 *        Windows native topmost masked input dialog that encrypts directly via Windows DPAPI
 *        (`CurrentUser`) to `~/.config/cursor/api-key.dpapi` and seamlessly continues the request.
 *      - Launches a new Cursor Cloud Agent (`POST /v1/agents`) or continues the active peer agent
 *        (`POST /v1/agents/{id}/followup`), polls until completion (`GET /v1/agents/{id}`), fetches
 *        the assistant reply (`GET /v1/agents/{id}/conversation`) and artifact links
 *        (`GET /v1/agents/{id}/artifacts`), and sends it back with PR/branch/artifact links via
 *        `reason-network send <from> --from <name> --reply-to <id> -`.
 *
 * CLI flags:
 *   --dry-run             Run offline self-tests (config, T3 envelope unwrap, directives, commands, repo parsing, DPAPI round-trip)
 *   --health              Perform a read-only `GET /v1/models` connectivity check (never prints credentials)
 *   --key-status          Check local credential availability and source without network calls (never prints credentials)
 *   --set-key-file <path> Read API key from `<path>`, encrypt with Windows DPAPI (CurrentUser), and save to `~/.config/cursor/api-key.dpapi`
 *   --set-key-stdin       Read API key from stdin, encrypt with Windows DPAPI (CurrentUser), and save to `~/.config/cursor/api-key.dpapi`
 *   --console             Mirror log lines to stdout even when non-TTY
 *
 * Environment overrides (optional; defaults work out of the box):
 *   CURSOR_API_KEY                   Cursor Cloud API key (or use ~/.config/cursor/api-key.dpapi)
 *   CURSOR_API_KEY_FILE              Explicit path to private API key file (`.dpapi` auto-decrypted via Windows DPAPI)
 *   CURSOR_CLOUD_BASE_URL            API base URL (default: https://api.cursor.com)
 *   CURSOR_CLOUD_DEFAULT_REPO        Default GitHub repo (default: weugit/reason-network)
 *   CURSOR_CLOUD_DEFAULT_BRANCH      Default source branch/ref (default: main)
 *   CURSOR_CLOUD_DEFAULT_MODEL       Default model ID (default: auto)
 *   CURSOR_CLOUD_AUTO_PR             Set to `true` to auto-create PRs (default: false)
 *   CURSOR_CLOUD_POLL_INTERVAL_MS    Poll interval in ms (default: 8000)
 *   CURSOR_CLOUD_TIMEOUT_MS          Max wait per turn in ms (default: 1800000 = 30m)
 *   RN_CURSOR_NAME                   Reason Network session slug (default: cursor-cloud)
 *   RN_CURSOR_DOING                  Optional fixed `doing` status text override (default: dynamic based on key status)
 *   RN_CURSOR_SETUP_TIMEOUT_MS       Timeout in ms for interactive first-use key dialog (default: 180000 = 3m)
 *   RN_CURSOR_NETWORK_BIN            Path to `reason-network` executable
 *   RN_CURSOR_LISTEN_WAIT_SECS       Seconds per `listen` call (default: 300)
 *   RN_CURSOR_UNWRAP_T3_ENVELOPE     Unwrap T3 Code XML/handoff envelopes (default: 1)
 *   RN_CURSOR_MAX_HANDOFF_CHARS      Max condensed T3 handoff chars appended (default: 3000)
 *   RN_CURSOR_LOG_FILE               Log file path (default: ~/.reason/acp/cursor-cloud-bridge.log)
 *   RN_CURSOR_PID_FILE               PID lock file path (default: ~/.reason/acp/cursor-cloud-bridge.pid)
 *   RN_CURSOR_STATE_FILE             Session state file path (default: ~/.reason/acp/cursor-cloud-sessions.json)
 *   RN_CURSOR_MODELS_CACHE           Models cache file path (default: ~/.reason/acp/cursor-cloud-models.json)
 */

import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { spawn } from "node:child_process";

const ACP_DIR = path.join(os.homedir(), ".reason", "acp");
const DEFAULT_DPAPI_KEY_FILE = path.join(os.homedir(), ".config", "cursor", "api-key.dpapi");
const DEFAULT_LEGACY_KEY_FILE = path.join(os.homedir(), ".config", "cursor", "api-key.txt");
const CLOUD_ACP_CREDS_FILE = path.join(os.homedir(), ".cloud-acp", "credentials.json");
const DPAPI_ENTROPY = "reason-network-cursor-cloud-v1";
const DPAPI_TIMEOUT_MS = 15_000;
const DEFAULT_LOG_FILE = path.join(ACP_DIR, "cursor-cloud-bridge.log");
const DEFAULT_PID_FILE = path.join(ACP_DIR, "cursor-cloud-bridge.pid");
const DEFAULT_STATE_FILE = path.join(ACP_DIR, "cursor-cloud-sessions.json");
const DEFAULT_MODELS_CACHE_FILE = path.join(ACP_DIR, "cursor-cloud-models.json");

const DEFAULT_BASE_URL = "https://api.cursor.com";
const CURSOR_DASHBOARD_URL = "https://cursor.com/dashboard?tab=cloud-agents";
const DEFAULT_NODE_NAME = "cursor-cloud";
const DEFAULT_DOING_TEXT = "Cursor Cloud Agent · api.cursor.com";
const DEFAULT_DOING_TEXT_NO_KEY = "Cursor Cloud Agent · 首次使用配置 Key";
const DEFAULT_REPO_RAW = "weugit/reason-network";
const DEFAULT_BRANCH = "main";
const DEFAULT_MODEL = "auto";
const USER_AGENT = "cursor-cloud-bridge/0.1.0";

const NODE_NAME = sanitizeNodeName(process.env.RN_CURSOR_NAME || DEFAULT_NODE_NAME);
const CUSTOM_DOING_OVERRIDE = String(process.env.RN_CURSOR_DOING || "").trim();
const DOING_TEXT = CUSTOM_DOING_OVERRIDE || DEFAULT_DOING_TEXT;
const BASE_URL = String(process.env.CURSOR_CLOUD_BASE_URL || DEFAULT_BASE_URL).trim().replace(/\/+$/, "");
const AUTO_CREATE_PR = /^(1|true|yes)$/i.test(String(process.env.CURSOR_CLOUD_AUTO_PR || "false").trim());

const LISTEN_WAIT_SECS = clampInt(process.env.RN_CURSOR_LISTEN_WAIT_SECS, 300, 15, 600);
const POLL_INTERVAL_MS = clampInt(process.env.CURSOR_CLOUD_POLL_INTERVAL_MS, 8_000, 2_000, 60_000);
const TURN_TIMEOUT_MS = clampInt(process.env.CURSOR_CLOUD_TIMEOUT_MS, 1_800_000, 15_000, 3_600_000);
const KEY_SETUP_TIMEOUT_MS = clampInt(process.env.RN_CURSOR_SETUP_TIMEOUT_MS, 180_000, 15_000, 600_000);
const HTTP_TIMEOUT_MS = 30_000;
const SEND_TIMEOUT_MS = 30_000;
const HOOK_TIMEOUT_MS = 10_000;

const UNWRAP_T3_ENVELOPE = !/^(0|false|no)$/i.test(String(process.env.RN_CURSOR_UNWRAP_T3_ENVELOPE ?? "1").trim());
const MAX_HANDOFF_CHARS = clampInt(process.env.RN_CURSOR_MAX_HANDOFF_CHARS, 3_000, 0, 20_000);

const MAX_LOG_BYTES = 5 * 1024 * 1024;
const MAX_REPLY_BYTES = 60 * 1024; // Safe headroom under Reason Network 64 KiB message limit
const MAX_SESSIONS = 500;

const LOG_FILE = (process.env.RN_CURSOR_LOG_FILE || "").trim() || DEFAULT_LOG_FILE;
const PID_FILE = (process.env.RN_CURSOR_PID_FILE || "").trim() || DEFAULT_PID_FILE;
const STATE_FILE = (process.env.RN_CURSOR_STATE_FILE || "").trim() || DEFAULT_STATE_FILE;
const MODELS_CACHE_FILE = (process.env.RN_CURSOR_MODELS_CACHE || "").trim() || DEFAULT_MODELS_CACHE_FILE;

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
  "CURSOR_API_KEY",
  "OPENCODE",
  "COPILOT_CLI",
  "COPILOT_AGENT_SESSION_ID",
  "AI_AGENT",
]);

const TERMINAL_SUCCESS_STATUSES = new Set(["FINISHED", "COMPLETED", "IDLE", "AWAITING_FOLLOWUP"]);
const TERMINAL_FAILURE_STATUSES = new Set(["FAILED", "ERROR", "CANCELLED", "EXPIRED"]);

const activeChildren = new Set();
const runtimeSecrets = new Set();
const peerSessions = new Map();
const dpapiKeyCache = new Map();

const DPAPI_PROTECT_PS = [
  "$ErrorActionPreference = 'Stop'",
  "Add-Type -AssemblyName System.Security",
  "$ms = New-Object System.IO.MemoryStream",
  "[Console]::OpenStandardInput().CopyTo($ms)",
  "$plain = $ms.ToArray()",
  "if ($plain.Length -eq 0) { throw 'Empty secret input' }",
  `$entropy = [System.Text.Encoding]::UTF8.GetBytes('${DPAPI_ENTROPY}')`,
  "$protected = [System.Security.Cryptography.ProtectedData]::Protect($plain, $entropy, [System.Security.Cryptography.DataProtectionScope]::CurrentUser)",
  "[Array]::Clear($plain, 0, $plain.Length)",
  "$b64 = [Convert]::ToBase64String($protected)",
  "$out = [System.Text.Encoding]::ASCII.GetBytes($b64)",
  "$stdout = [Console]::OpenStandardOutput()",
  "$stdout.Write($out, 0, $out.Length)",
  "$stdout.Flush()",
].join("; ");

const DPAPI_UNPROTECT_PS = [
  "$ErrorActionPreference = 'Stop'",
  "Add-Type -AssemblyName System.Security",
  "$ms = New-Object System.IO.MemoryStream",
  "[Console]::OpenStandardInput().CopyTo($ms)",
  "$b64 = [System.Text.Encoding]::ASCII.GetString($ms.ToArray()).Trim()",
  "if (-not $b64) { throw 'Empty DPAPI payload' }",
  "$protected = [Convert]::FromBase64String($b64)",
  `$entropy = [System.Text.Encoding]::UTF8.GetBytes('${DPAPI_ENTROPY}')`,
  "$plain = [System.Security.Cryptography.ProtectedData]::Unprotect($protected, $entropy, [System.Security.Cryptography.DataProtectionScope]::CurrentUser)",
  "$stdout = [Console]::OpenStandardOutput()",
  "$stdout.Write($plain, 0, $plain.Length)",
  "$stdout.Flush()",
  "[Array]::Clear($plain, 0, $plain.Length)",
].join("; ");

let shuttingDown = false;
let pidLockOwned = false;
let currentListenChild = null;
let activeTurnAbort = null;
let activeKeySetupPromise = null;

function resolveIdleDoingText(hasKey, customOverride = CUSTOM_DOING_OVERRIDE) {
  const override = String(customOverride || "").trim();
  if (override) return override;
  return hasKey ? DEFAULT_DOING_TEXT : DEFAULT_DOING_TEXT_NO_KEY;
}

async function getCurrentIdleDoingText(loadKeyFn = loadCursorApiKey) {
  if (CUSTOM_DOING_OVERRIDE) return CUSTOM_DOING_OVERRIDE;
  const keyInfo = await loadKeyFn();
  return resolveIdleDoingText(Boolean(keyInfo && keyInfo.apiKey));
}

function clampInt(raw, fallback, min, max) {
  const n = Number.parseInt(String(raw ?? ""), 10);
  if (!Number.isFinite(n)) return fallback;
  return Math.min(max, Math.max(min, n));
}

function sanitizeNodeName(raw) {
  const slug = String(raw || "")
    .normalize("NFKD")
    .replace(/[\u0300-\u036f]/g, "")
    .toLowerCase()
    .replace(/[^a-z0-9-]+/g, "-")
    .replace(/^-+|-+$/g, "")
    .slice(0, 44)
    .replace(/-+$/g, "");
  return slug || DEFAULT_NODE_NAME;
}

function registerSecret(secret) {
  const s = String(secret || "").trim();
  if (s.length >= 8) {
    runtimeSecrets.add(s);
    const basicToken = Buffer.from(`${s}:`, "utf8").toString("base64");
    if (basicToken.length >= 8) {
      runtimeSecrets.add(basicToken);
    }
  }
}

function redactSecrets(text) {
  let s = String(text ?? "");
  for (const secret of runtimeSecrets) {
    if (secret && s.includes(secret)) {
      s = s.split(secret).join("[REDACTED_SECRET]");
    }
  }
  s = s.replace(/\bBasic\s+[A-Za-z0-9+/=]{8,}/gi, "Basic [REDACTED]");
  s = s.replace(/\bBearer\s+[A-Za-z0-9._~+/=-]{8,}/gi, "Bearer [REDACTED]");
  s = s.replace(/\beyJ[A-Za-z0-9_-]{10,}\.[A-Za-z0-9_-]{10,}\.[A-Za-z0-9_-]{10,}\b/g, "[REDACTED_JWT]");
  s = s.replace(/\brn1-[A-Za-z0-9_-]{8,}\b/g, "rn1-[REDACTED]");
  s = s.replace(/\bkey_[A-Za-z0-9_-]{12,}\b/g, "key_[REDACTED]");
  s = s.replace(/\b(?:sk|rk|pk|api|tok|whsec|crsr)[-_][A-Za-z0-9_-]{12,}\b/gi, "[REDACTED_KEY]");
  s = s.replace(
    /((?:token|secret|password|passwd|api[_-]?key|x-api-key|authorization|cookie)\s*[:=]\s*["']?)[^\s"',;}{]{6,}/gi,
    "$1[REDACTED]"
  );
  return s;
}

function oneLine(text, maxLen = 220) {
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
    return Boolean(err && err.code === "EPERM");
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
        log("INFO", `Another cursor-cloud-bridge instance is already running (PID ${existingPid}); exiting.`);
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
  const override = (process.env.RN_CURSOR_NETWORK_BIN || process.env.RN_WAKEUP_BIN || "").trim();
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

function isDpapiPath(filePath) {
  return /\.dpapi$/i.test(String(filePath || "").trim());
}

function resolvePowerShellBin() {
  const sysRoot = process.env.SystemRoot || process.env.WINDIR || "C:\\Windows";
  const fullPath = path.join(sysRoot, "System32", "WindowsPowerShell", "v1.0", "powershell.exe");
  try {
    if (fs.existsSync(fullPath)) return fullPath;
  } catch {
    // Fallback to PATH lookup.
  }
  return "powershell.exe";
}

function parseKeyFileContent(rawContent) {
  const lines = String(rawContent || "")
    .replace(/^\uFEFF/, "")
    .split(/\r?\n/)
    .map((line) => line.trim())
    .filter((line) => line && !line.startsWith("#"));
  if (lines.length === 0) return "";
  for (const line of lines) {
    const eqMatch = line.match(/^(?:export\s+)?CURSOR_API_KEY\s*=\s*(.+)$/i);
    if (eqMatch) {
      return eqMatch[1].trim().replace(/^["']|["']$/g, "").trim();
    }
  }
  return lines[0].replace(/^["']|["']$/g, "").trim();
}

function parsePlaintextKeyFile(filePath) {
  const raw = fs.readFileSync(filePath, "utf8");
  if (/\.json$/i.test(filePath)) {
    try {
      const parsed = JSON.parse(raw);
      if (parsed && typeof parsed === "object" && typeof parsed.CURSOR_API_KEY === "string") {
        return parsed.CURSOR_API_KEY.trim();
      }
    } catch {
      // Fall through to generic line parser.
    }
  }
  return parseKeyFileContent(raw);
}

async function dpapiProtectToBase64(plaintext) {
  if (process.platform !== "win32") {
    throw new Error("Windows DPAPI encryption is only supported on Windows (win32).");
  }
  const secret = String(plaintext || "").replace(/^\uFEFF/, "").trim();
  if (!secret) {
    throw new Error("API key is empty.");
  }
  registerSecret(secret);

  const res = await runProcess(
    resolvePowerShellBin(),
    ["-NoProfile", "-NonInteractive", "-NoLogo", "-ExecutionPolicy", "Bypass", "-Command", DPAPI_PROTECT_PS],
    {
      timeoutMs: DPAPI_TIMEOUT_MS,
      stdinText: secret,
    }
  );
  if (res.timedOut) {
    throw new Error(`Windows DPAPI encryption timed out after ${DPAPI_TIMEOUT_MS}ms.`);
  }
  if (res.code !== 0) {
    throw new Error(`Windows DPAPI encryption failed (code=${res.code}): ${oneLine(res.stderr || res.stdout, 200)}`);
  }

  const b64 = String(res.stdout || "").replace(/\s+/g, "");
  if (!b64 || !/^[A-Za-z0-9+/]+={0,2}$/.test(b64)) {
    throw new Error("Windows DPAPI encryption returned invalid Base64 output.");
  }
  if (b64.includes(secret)) {
    throw new Error("DPAPI safety check failed: ciphertext unexpectedly contained plaintext.");
  }
  return b64;
}

async function dpapiUnprotectFromBase64(base64Payload) {
  if (process.platform !== "win32") {
    throw new Error("Windows DPAPI decryption is only supported on Windows (win32).");
  }
  const cleanB64 = String(base64Payload || "")
    .replace(/^\uFEFF/, "")
    .replace(/\s+/g, "");
  if (!cleanB64 || !/^[A-Za-z0-9+/]+={0,2}$/.test(cleanB64)) {
    throw new Error("Invalid Base64 content in DPAPI credential file.");
  }

  const res = await runProcess(
    resolvePowerShellBin(),
    ["-NoProfile", "-NonInteractive", "-NoLogo", "-ExecutionPolicy", "Bypass", "-Command", DPAPI_UNPROTECT_PS],
    {
      timeoutMs: DPAPI_TIMEOUT_MS,
      stdinText: cleanB64,
    }
  );
  if (res.timedOut) {
    throw new Error(`Windows DPAPI decryption timed out after ${DPAPI_TIMEOUT_MS}ms.`);
  }
  if (res.code !== 0) {
    throw new Error(`Windows DPAPI decryption failed (code=${res.code}): ${oneLine(res.stderr || res.stdout, 200)}`);
  }

  const plain = String(res.stdout || "").replace(/^\uFEFF/, "").trim();
  if (plain) {
    registerSecret(plain);
  }
  return plain;
}

async function writeDpapiKeyFile(filePath, rawKeyContent) {
  const key = parseKeyFileContent(rawKeyContent);
  if (!key) {
    throw new Error("API key is empty.");
  }
  registerSecret(key);

  const b64 = await dpapiProtectToBase64(key);
  ensureParentDir(filePath);

  const tmpPath = `${filePath}.${process.pid}.${Date.now()}.tmp`;
  const payload = `${b64}\n`;
  try {
    fs.writeFileSync(tmpPath, payload, { encoding: "utf8", mode: 0o600 });
    fs.renameSync(tmpPath, filePath);
  } catch (err) {
    try {
      if (fs.existsSync(tmpPath)) fs.unlinkSync(tmpPath);
    } catch {
      // Ignore cleanup failure.
    }
    throw err;
  }

  dpapiKeyCache.delete(path.resolve(filePath));

  const onDisk = fs.readFileSync(filePath, "utf8");
  const plainB64 = Buffer.from(key, "utf8").toString("base64");
  if (onDisk.includes(key) || (plainB64.length >= 12 && onDisk.includes(plainB64))) {
    try {
      fs.unlinkSync(filePath);
    } catch {
      // Best-effort removal.
    }
    throw new Error("DPAPI disk verification failed: credential file contained plaintext material.");
  }

  return {
    filePath,
    bytes: Buffer.byteLength(payload, "utf8"),
  };
}

async function readDpapiKeyFile(filePath, options = {}) {
  const { bypassCache = false } = options;
  const resolved = path.resolve(filePath);
  const stat = fs.statSync(resolved);
  const cached = dpapiKeyCache.get(resolved);
  if (!bypassCache && cached && cached.mtimeMs === stat.mtimeMs && cached.size === stat.size && cached.apiKey) {
    registerSecret(cached.apiKey);
    return cached.apiKey;
  }

  const raw = fs.readFileSync(resolved, "utf8");
  const decrypted = await dpapiUnprotectFromBase64(raw);
  const key = parseKeyFileContent(decrypted);
  if (key) {
    registerSecret(key);
    dpapiKeyCache.set(resolved, { mtimeMs: stat.mtimeMs, size: stat.size, apiKey: key });
  }
  return key;
}

async function loadCursorApiKey(options = {}) {
  let lastError = "";

  // 1. Environment variable CURSOR_API_KEY
  const envVal = String(process.env.CURSOR_API_KEY || "").trim();
  if (envVal) {
    registerSecret(envVal);
    return { apiKey: envVal, source: "env:CURSOR_API_KEY", error: "" };
  }

  // 2. Environment variable CURSOR_API_KEY_FILE (.dpapi auto-decrypted, else plaintext)
  const explicitFile = String(process.env.CURSOR_API_KEY_FILE || "").trim();
  if (explicitFile) {
    try {
      if (fs.existsSync(explicitFile)) {
        const key = isDpapiPath(explicitFile)
          ? await readDpapiKeyFile(explicitFile, options)
          : parsePlaintextKeyFile(explicitFile);
        if (key) {
          registerSecret(key);
          return {
            apiKey: key,
            source: `${isDpapiPath(explicitFile) ? "dpapi" : "file"}:${explicitFile}`,
            error: "",
          };
        }
      }
    } catch (err) {
      lastError = oneLine(err.message, 180);
    }
  }

  // 3. Default DPAPI encrypted credential file (preferred, zero plaintext on disk)
  if (!explicitFile || path.resolve(explicitFile) !== path.resolve(DEFAULT_DPAPI_KEY_FILE)) {
    try {
      if (fs.existsSync(DEFAULT_DPAPI_KEY_FILE)) {
        const key = await readDpapiKeyFile(DEFAULT_DPAPI_KEY_FILE, options);
        if (key) {
          registerSecret(key);
          return { apiKey: key, source: `dpapi:${DEFAULT_DPAPI_KEY_FILE}`, error: "" };
        }
      }
    } catch (err) {
      lastError = oneLine(err.message, 180);
    }
  }

  // 4. Legacy fallbacks: ~/.config/cursor/api-key.txt and ~/.cloud-acp/credentials.json
  if (!explicitFile || path.resolve(explicitFile) !== path.resolve(DEFAULT_LEGACY_KEY_FILE)) {
    try {
      if (fs.existsSync(DEFAULT_LEGACY_KEY_FILE)) {
        const key = parsePlaintextKeyFile(DEFAULT_LEGACY_KEY_FILE);
        if (key) {
          registerSecret(key);
          return { apiKey: key, source: `file:${DEFAULT_LEGACY_KEY_FILE}`, error: "" };
        }
      }
    } catch {
      // Ignore unreadable legacy file and continue.
    }
  }

  try {
    if (fs.existsSync(CLOUD_ACP_CREDS_FILE)) {
      const parsed = JSON.parse(fs.readFileSync(CLOUD_ACP_CREDS_FILE, "utf8"));
      const key = typeof parsed?.CURSOR_API_KEY === "string" ? parsed.CURSOR_API_KEY.trim() : "";
      if (key) {
        registerSecret(key);
        return { apiKey: key, source: `file:${CLOUD_ACP_CREDS_FILE}`, error: "" };
      }
    }
  } catch {
    // Ignore missing or invalid cloud-acp credentials file.
  }

  return { apiKey: "", source: "missing", error: lastError };
}

function psSingleQuote(value) {
  return `'${String(value ?? "").replace(/'/g, "''")}'`;
}

function buildInteractiveKeySetupPsScript({
  targetPath = DEFAULT_DPAPI_KEY_FILE,
  dashboardUrl = CURSOR_DASHBOARD_URL,
  entropy = DPAPI_ENTROPY,
  timeoutMs = KEY_SETUP_TIMEOUT_MS,
} = {}) {
  const safeTimeoutMs = clampInt(timeoutMs, KEY_SETUP_TIMEOUT_MS, 5_000, 600_000);
  const timeoutSecs = Math.max(1, Math.round(safeTimeoutMs / 1000));
  return [
    "$ErrorActionPreference = 'Stop'",
    "Add-Type -AssemblyName System.Windows.Forms",
    "Add-Type -AssemblyName System.Drawing",
    "Add-Type -AssemblyName System.Security",
    "[System.Windows.Forms.Application]::EnableVisualStyles()",
    `$targetPath = ${psSingleQuote(targetPath)}`,
    `$dashboardUrl = ${psSingleQuote(dashboardUrl)}`,
    `$entropyText = ${psSingleQuote(entropy)}`,
    `$timeoutMs = ${safeTimeoutMs}`,
    "try { Start-Process $dashboardUrl | Out-Null } catch {}",
    "$script:saved = $false",
    "$script:timedOut = $false",
    "$form = New-Object System.Windows.Forms.Form",
    "$form.Text = 'Cursor Cloud API Key 配置'",
    "$form.Size = New-Object System.Drawing.Size(540, 275)",
    "$form.StartPosition = [System.Windows.Forms.FormStartPosition]::CenterScreen",
    "$form.FormBorderStyle = [System.Windows.Forms.FormBorderStyle]::FixedDialog",
    "$form.MaximizeBox = $false",
    "$form.MinimizeBox = $false",
    "$form.TopMost = $true",
    "$form.ShowInTaskbar = $true",
    "$form.Font = New-Object System.Drawing.Font('Microsoft YaHei UI', 9.5)",
    "$intro = New-Object System.Windows.Forms.Label",
    "$intro.Location = New-Object System.Drawing.Point(20, 16)",
    "$intro.Size = New-Object System.Drawing.Size(490, 48)",
    "$intro.Text = '首次使用 Cursor Cloud，已为您在浏览器打开 Cursor 控制台。请在页面创建或复制 API Key 后粘贴到下方（通过 Windows DPAPI 加密保存，不落明文）：'",
    "$form.Controls.Add($intro)",
    "$link = New-Object System.Windows.Forms.LinkLabel",
    "$link.Location = New-Object System.Drawing.Point(20, 66)",
    "$link.Size = New-Object System.Drawing.Size(490, 22)",
    "$link.Text = $dashboardUrl",
    "$link.Add_LinkClicked({ try { Start-Process $dashboardUrl | Out-Null } catch {} })",
    "$form.Controls.Add($link)",
    "$promptLabel = New-Object System.Windows.Forms.Label",
    "$promptLabel.Location = New-Object System.Drawing.Point(20, 96)",
    "$promptLabel.Size = New-Object System.Drawing.Size(490, 20)",
    "$promptLabel.Text = 'Cursor Cloud API Key（掩码输入）：'",
    "$form.Controls.Add($promptLabel)",
    "$textBox = New-Object System.Windows.Forms.TextBox",
    "$textBox.Location = New-Object System.Drawing.Point(20, 120)",
    "$textBox.Size = New-Object System.Drawing.Size(485, 26)",
    "$textBox.UseSystemPasswordChar = $true",
    "$form.Controls.Add($textBox)",
    "$errLabel = New-Object System.Windows.Forms.Label",
    "$errLabel.Location = New-Object System.Drawing.Point(20, 152)",
    "$errLabel.Size = New-Object System.Drawing.Size(485, 28)",
    "$errLabel.ForeColor = [System.Drawing.Color]::Firebrick",
    `$errLabel.Text = '弹窗将在 ${timeoutSecs} 秒后自动超时关闭。'`,
    "$form.Controls.Add($errLabel)",
    "$okBtn = New-Object System.Windows.Forms.Button",
    "$okBtn.Text = '确定'",
    "$okBtn.Location = New-Object System.Drawing.Point(325, 190)",
    "$okBtn.Size = New-Object System.Drawing.Size(85, 32)",
    "$form.Controls.Add($okBtn)",
    "$cancelBtn = New-Object System.Windows.Forms.Button",
    "$cancelBtn.Text = '取消'",
    "$cancelBtn.Location = New-Object System.Drawing.Point(420, 190)",
    "$cancelBtn.Size = New-Object System.Drawing.Size(85, 32)",
    "$cancelBtn.DialogResult = [System.Windows.Forms.DialogResult]::Cancel",
    "$form.Controls.Add($cancelBtn)",
    "$form.AcceptButton = $okBtn",
    "$form.CancelButton = $cancelBtn",
    "$timer = New-Object System.Windows.Forms.Timer",
    "$timer.Interval = $timeoutMs",
    "$timer.Add_Tick({",
    "  $timer.Stop()",
    "  $script:timedOut = $true",
    "  $form.DialogResult = [System.Windows.Forms.DialogResult]::Abort",
    "  $form.Close()",
    "})",
    "$okBtn.Add_Click({",
    "  $raw = ($textBox.Text + '').Trim()",
    "  $raw = $raw -replace '^(?:export\\s+)?CURSOR_API_KEY\\s*=\\s*', ''",
    "  $raw = $raw.Trim().Trim([char]34, [char]39).Trim()",
    "  if ([string]::IsNullOrWhiteSpace($raw)) {",
    "    $errLabel.Text = '请输入有效的 Cursor Cloud API Key。'",
    "    $textBox.Focus()",
    "    return",
    "  }",
    "  $okBtn.Enabled = $false",
    "  $cancelBtn.Enabled = $false",
    "  $plainBytes = $null",
    "  $tmpPath = $null",
    "  try {",
    "    $plainBytes = [System.Text.Encoding]::UTF8.GetBytes($raw)",
    "    $entropyBytes = [System.Text.Encoding]::UTF8.GetBytes($entropyText)",
    "    $protected = [System.Security.Cryptography.ProtectedData]::Protect($plainBytes, $entropyBytes, [System.Security.Cryptography.DataProtectionScope]::CurrentUser)",
    "    [Array]::Clear($plainBytes, 0, $plainBytes.Length)",
    "    $b64 = [Convert]::ToBase64String($protected)",
    "    if ([string]::IsNullOrWhiteSpace($b64) -or $b64.Contains($raw)) {",
    "      throw 'DPAPI ciphertext verification failed.'",
    "    }",
    "    $parentDir = [System.IO.Path]::GetDirectoryName($targetPath)",
    "    if (-not [string]::IsNullOrWhiteSpace($parentDir)) {",
    "      [void][System.IO.Directory]::CreateDirectory($parentDir)",
    "    }",
    "    $tmpPath = '{0}.{1}.{2}.tmp' -f $targetPath, $PID, ([DateTime]::UtcNow.Ticks)",
    "    $utf8NoBom = New-Object System.Text.UTF8Encoding($false)",
    "    [System.IO.File]::WriteAllText($tmpPath, ($b64 + \"`n\"), $utf8NoBom)",
    "    if (Test-Path -LiteralPath $targetPath) {",
    "      [System.IO.File]::Replace($tmpPath, $targetPath, $null)",
    "    } else {",
    "      [System.IO.File]::Move($tmpPath, $targetPath)",
    "    }",
    "    $tmpPath = $null",
    "    $textBox.Text = ''",
    "    $raw = $null",
    "    $script:saved = $true",
    "    $form.DialogResult = [System.Windows.Forms.DialogResult]::OK",
    "    $form.Close()",
    "  } catch {",
    "    if ($null -ne $plainBytes) { [Array]::Clear($plainBytes, 0, $plainBytes.Length) }",
    "    if ($tmpPath -and (Test-Path -LiteralPath $tmpPath)) { Remove-Item -LiteralPath $tmpPath -Force -ErrorAction SilentlyContinue }",
    "    $okBtn.Enabled = $true",
    "    $cancelBtn.Enabled = $true",
    "    $errLabel.Text = '加密保存失败，请重试。'",
    "    $textBox.Focus()",
    "  }",
    "})",
    "$form.Add_Shown({",
    "  $form.WindowState = [System.Windows.Forms.FormWindowState]::Normal",
    "  $form.Activate()",
    "  $form.BringToFront()",
    "  $textBox.Focus()",
    "  $timer.Start()",
    "})",
    "[void]$form.ShowDialog()",
    "$timer.Stop()",
    "$timer.Dispose()",
    "$form.Dispose()",
    "if ($script:saved) {",
    "  [Console]::Out.WriteLine('SAVED')",
    "  exit 0",
    "} elseif ($script:timedOut) {",
    "  [Console]::Out.WriteLine('TIMEOUT')",
    "  exit 3",
    "} else {",
    "  [Console]::Out.WriteLine('CANCELLED')",
    "  exit 2",
    "}",
  ].join("\n");
}

async function promptInteractiveKeySetup({
  targetPath = DEFAULT_DPAPI_KEY_FILE,
  dashboardUrl = CURSOR_DASHBOARD_URL,
  timeoutMs = KEY_SETUP_TIMEOUT_MS,
} = {}) {
  if (process.platform !== "win32") {
    return {
      status: "error",
      error: "Interactive Windows DPAPI setup dialog is only supported on Windows (win32).",
    };
  }
  const psScript = buildInteractiveKeySetupPsScript({
    targetPath,
    dashboardUrl,
    entropy: DPAPI_ENTROPY,
    timeoutMs,
  });
  const encodedCommand = Buffer.from(psScript, "utf16le").toString("base64");
  const res = await runProcess(
    resolvePowerShellBin(),
    ["-NoProfile", "-STA", "-WindowStyle", "Hidden", "-ExecutionPolicy", "Bypass", "-EncodedCommand", encodedCommand],
    {
      timeoutMs: timeoutMs + 10_000,
    }
  );
  if (res.timedOut) {
    return { status: "timeout", error: "" };
  }
  const marker = String(res.stdout || "").trim().toUpperCase();
  if (res.code === 0 && marker.includes("SAVED")) {
    return { status: "saved", error: "" };
  }
  if (res.code === 3 || marker.includes("TIMEOUT")) {
    return { status: "timeout", error: "" };
  }
  if (res.code === 2 || marker.includes("CANCELLED")) {
    return { status: "cancelled", error: "" };
  }
  return {
    status: "error",
    error: oneLine(res.stderr || res.stdout || `setup dialog exited with code ${res.code}`, 200),
  };
}

async function ensureCursorApiKey({
  onStatusUpdate = null,
  setupPromptFn = null,
  loadKeyFn = loadCursorApiKey,
  setupTimeoutMs = KEY_SETUP_TIMEOUT_MS,
  refreshModelsOnSave = false,
  fetchModelsFn = fetchAvailableModels,
  modelsCacheFile = MODELS_CACHE_FILE,
} = {}) {
  const existing = await loadKeyFn({ bypassCache: true });
  if (existing && existing.apiKey) {
    return {
      ok: true,
      keyInfo: existing,
      status: "present",
      freshlyConfigured: false,
      message: "",
    };
  }

  if (!activeKeySetupPromise) {
    activeKeySetupPromise = (async () => {
      try {
        if (typeof onStatusUpdate === "function") {
          await onStatusUpdate("Cursor Cloud · 等待首次配置 Key");
        }
        log("INFO", `[${NODE_NAME}] no Cursor API key configured; launching interactive Windows DPAPI setup dialog.`);
        const runner = typeof setupPromptFn === "function" ? setupPromptFn : promptInteractiveKeySetup;
        const promptResult = await runner({
          targetPath: DEFAULT_DPAPI_KEY_FILE,
          dashboardUrl: CURSOR_DASHBOARD_URL,
          timeoutMs: setupTimeoutMs,
        });

        if (promptResult && promptResult.status === "saved") {
          dpapiKeyCache.delete(path.resolve(DEFAULT_DPAPI_KEY_FILE));
          const reloaded = await loadKeyFn({ bypassCache: true });
          if (reloaded && reloaded.apiKey) {
            log("INFO", `[${NODE_NAME}] Cursor API key saved and hot-reloaded (${reloaded.source}); continuing request.`);
            if (refreshModelsOnSave) {
              await refreshModelsCache({
                apiKey: reloaded.apiKey,
                fetchModelsFn,
                cacheFile: modelsCacheFile,
                reason: "key-setup",
              });
            }
            return {
              ok: true,
              keyInfo: reloaded,
              status: "saved",
              freshlyConfigured: true,
              message: "",
            };
          }
          return {
            ok: false,
            keyInfo: reloaded || existing,
            status: "error",
            freshlyConfigured: false,
            message: `[Cursor Cloud Bridge] 已保存 DPAPI 密钥文件但热加载失败（${reloaded?.error || "key missing"}）。请重试或检查 \`${DEFAULT_DPAPI_KEY_FILE}\`。`,
          };
        }

        if (promptResult && promptResult.status === "timeout") {
          const secs = Math.max(1, Math.round(setupTimeoutMs / 1000));
          log("INFO", `[${NODE_NAME}] interactive Cursor API key setup timed out after ${secs}s.`);
          return {
            ok: false,
            keyInfo: existing,
            status: "timeout",
            freshlyConfigured: false,
            message: `配置弹窗超时（${secs}s），已取消 Cursor API Key 配置，下次发消息会再次引导。`,
          };
        }

        if (promptResult && promptResult.status === "cancelled") {
          log("INFO", `[${NODE_NAME}] user cancelled interactive Cursor API key setup.`);
          return {
            ok: false,
            keyInfo: existing,
            status: "cancelled",
            freshlyConfigured: false,
            message: "已取消 Cursor API Key 配置，下次发消息会再次引导。",
          };
        }

        return {
          ok: false,
          keyInfo: existing,
          status: "error",
          freshlyConfigured: false,
          message: `[Cursor Cloud Bridge] Cursor API Key 弹窗配置失败：${oneLine(promptResult?.error || "unknown error", 200)}。可运行 \`start-cursor-cloud-bridge.ps1 -Setup\` 或 \`--set-key-stdin\` 手动配置。`,
        };
      } finally {
        activeKeySetupPromise = null;
      }
    })();
  } else {
    log("INFO", `[${NODE_NAME}] interactive Cursor API key setup already in progress; waiting on single-flight lock.`);
  }

  return activeKeySetupPromise;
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
  const { cwd = os.homedir(), timeoutMs = 0, stdinText = null, onSpawn = null } = options;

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

function sleep(ms, signal = null) {
  return new Promise((resolve) => {
    if (signal && signal.aborted) {
      resolve();
      return;
    }
    const t = setTimeout(() => {
      if (signal) signal.removeEventListener("abort", onAbort);
      resolve();
    }, ms);
    const onAbort = () => {
      clearTimeout(t);
      resolve();
    };
    if (signal) {
      signal.addEventListener("abort", onAbort, { once: true });
    }
  });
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

function peerSessionKey(fromAddr) {
  const clean = stripMachine(fromAddr).trim().toLowerCase();
  return clean || "default";
}

function truncateUtf8Bytes(text, maxBytes) {
  const buf = Buffer.from(String(text || ""), "utf8");
  if (buf.length <= maxBytes) return String(text || "");
  const suffix = "\n\n[Reply truncated to fit Reason Network 64 KiB message limit.]";
  const suffixBytes = Buffer.byteLength(suffix, "utf8");
  let end = Math.max(0, maxBytes - suffixBytes);
  while (end > 0 && (buf[end] & 0xc0) === 0x80) {
    end -= 1;
  }
  return buf.subarray(0, end).toString("utf8") + suffix;
}

function condenseT3Handoff(handoffText, maxChars) {
  if (!maxChars || maxChars <= 0) return "";
  const raw = String(handoffText || "").trim();
  if (!raw) return "";

  const blockRe = /^\[Historical\s+(user|assistant);\s*([a-zA-Z0-9_-]+);[^\]]*\]\s*$/gim;
  const matches = [...raw.matchAll(blockRe)];
  const turns = [];

  if (matches.length > 0) {
    for (let i = 0; i < matches.length; i += 1) {
      const m = matches[i];
      const role = String(m[1] || "").toLowerCase();
      const kind = String(m[2] || "").toLowerCase();
      if (kind && kind !== "user_message" && kind !== "assistant_message" && kind !== "message") {
        continue;
      }
      const start = (m.index ?? 0) + m[0].length;
      const end = i + 1 < matches.length ? (matches[i + 1].index ?? raw.length) : raw.length;
      const content = raw
        .slice(start, end)
        .replace(/^\s+|\s+$/g, "")
        .replace(/\r\n/g, "\n");
      if (!content) continue;
      if (
        content ===
        "[User attached one or more files without additional text. Respond using the conversation context and the attached files.]"
      ) {
        continue;
      }
      const label = role === "user" ? "User" : "Assistant";
      const clipped = content.length > 800 ? `${content.slice(0, 799)}…` : content;
      turns.push(`${label}: ${clipped}`);
    }
  }

  if (turns.length > 0) {
    const kept = [];
    let used = 0;
    for (let i = turns.length - 1; i >= 0; i -= 1) {
      const entry = turns[i];
      const extra = entry.length + (kept.length > 0 ? 2 : 0);
      if (kept.length > 0 && used + extra > maxChars) break;
      if (kept.length === 0 && entry.length > maxChars) {
        kept.unshift(`${entry.slice(0, Math.max(0, maxChars - 1))}…`);
        break;
      }
      kept.unshift(entry);
      used += extra;
    }
    return kept.join("\n\n");
  }

  const cleaned = raw
    .replace(/^Context handoff[^\n]*\n?/im, "")
    .replace(/^Provider context handoff\.[^\n]*\n?/im, "")
    .replace(/^Source item range:[^\n]*\n?/im, "")
    .replace(/^Recover an omitted item[^\n]*\n?/im, "")
    .replace(/^Selected \d+ intact items;[^\n]*\n?/im, "")
    .trim();
  if (!cleaned) return "";
  if (cleaned.length <= maxChars) return cleaned;
  return `…${cleaned.slice(-Math.max(0, maxChars - 1))}`;
}

function normalizeIncomingPrompt(rawBody) {
  const original = String(rawBody || "").trim();
  if (!original || !UNWRAP_T3_ENVELOPE) {
    return {
      text: original,
      userMessage: original,
      handoffContext: "",
      unwrapped: false,
      originalLen: original.length,
    };
  }

  const hasT3Wrapper =
    /<t3_code_instructions>[\s\S]*?<\/t3_code_instructions>/i.test(original) ||
    /<runtime_info>[\s\S]*?<\/runtime_info>/i.test(original) ||
    /<workspace_folders>[\s\S]*?<\/workspace_folders>/i.test(original) ||
    /<pull_request_linking>[\s\S]*?<\/pull_request_linking>/i.test(original);

  if (!hasT3Wrapper) {
    return {
      text: original,
      userMessage: original,
      handoffContext: "",
      unwrapped: false,
      originalLen: original.length,
    };
  }

  const exactUserReqMatches = [...original.matchAll(/<user_request>([\s\S]*?)<\/user_request>/g)];
  const userReqMatches =
    exactUserReqMatches.length > 0
      ? exactUserReqMatches
      : [...original.matchAll(/<user_request>([\s\S]*?)<\/user_request>/gi)];
  if (userReqMatches.length === 0) {
    return {
      text: original,
      userMessage: original,
      handoffContext: "",
      unwrapped: false,
      originalLen: original.length,
    };
  }

  let inner = String(userReqMatches[userReqMatches.length - 1][1] || "").trim();
  const nestedOpenIdx = inner.search(/<user_request>/i);
  if (nestedOpenIdx >= 0) {
    inner = inner.slice(nestedOpenIdx + "<user_request>".length).trim();
  }
  if (!inner) {
    return {
      text: original,
      userMessage: original,
      handoffContext: "",
      unwrapped: false,
      originalLen: original.length,
    };
  }

  // Preserve a leading `model: <id>` directive if a bridge/caller prepended it before the T3 wrapper.
  let outerModelLine = "";
  const leadingModelMatch = original.match(/^\s*(model\s*[:：=]\s*(?:"[^"]+"|'[^']+'|[^\s,;]+))\s*\r?\n(?=<)/i);
  if (leadingModelMatch) {
    outerModelLine = leadingModelMatch[1].trim();
  }
  const applyOuterModel = (msg) => {
    if (!outerModelLine) return msg;
    const trimmedMsg = String(msg || "").trim();
    if (!trimmedMsg || trimmedMsg.startsWith("/")) return msg;
    if (/^\s*model\s*[:：=]/im.test(trimmedMsg)) return msg;
    return `${outerModelLine}\n${trimmedMsg}`;
  };

  const looksLikeHandoff = /^(?:Context handoff\b|Provider context handoff\.|Recovered context\b)/i.test(inner);
  if (looksLikeHandoff) {
    const markerRe = /\r?\nUser message:\r?\n/gi;
    const markers = [...inner.matchAll(markerRe)];
    if (markers.length > 0) {
      const lastMarker = markers[markers.length - 1];
      const splitIdx = lastMarker.index ?? 0;
      const handoffPart = inner.slice(0, splitIdx).trim();
      const userMsg = applyOuterModel(inner.slice(splitIdx + lastMarker[0].length).trim());
      if (userMsg) {
        const condensed = condenseT3Handoff(handoffPart, MAX_HANDOFF_CHARS);
        const combined = condensed ? `${userMsg}\n\n---\n[Recent thread context]\n${condensed}` : userMsg;
        return {
          text: combined,
          userMessage: userMsg,
          handoffContext: condensed,
          unwrapped: true,
          originalLen: original.length,
        };
      }
    }
  }

  const finalInner = applyOuterModel(inner);
  return {
    text: finalInner,
    userMessage: finalInner,
    handoffContext: "",
    unwrapped: true,
    originalLen: original.length,
  };
}

function normalizeRepo(raw) {
  const input = String(raw || "")
    .trim()
    .replace(/^["'`<]+|["'`>]+$/g, "")
    .replace(/[.,;]+$/, "")
    .trim();

  if (!input) {
    return { valid: false, ownerRepo: "", repoUrl: "", error: "Repository is empty." };
  }

  // `owner/repo` shorthand
  const shortMatch = input.match(/^([A-Za-z0-9_.-]+)\/([A-Za-z0-9_.-]+?)(?:\.git)?\/?$/);
  if (shortMatch) {
    const ownerRepo = `${shortMatch[1]}/${shortMatch[2]}`;
    return {
      valid: true,
      ownerRepo,
      repoUrl: `https://github.com/${ownerRepo}`,
      error: "",
    };
  }

  // SSH URL: `git@github.com:owner/repo(.git)`
  const sshMatch = input.match(/^git@github\.com:([A-Za-z0-9_.-]+)\/([A-Za-z0-9_.-]+?)(?:\.git)?\/?$/i);
  if (sshMatch) {
    const ownerRepo = `${sshMatch[1]}/${sshMatch[2]}`;
    return {
      valid: true,
      ownerRepo,
      repoUrl: `https://github.com/${ownerRepo}`,
      error: "",
    };
  }

  // `github.com/owner/repo` without scheme
  const bareGhMatch = input.match(/^(?:www\.)?github\.com\/([A-Za-z0-9_.-]+)\/([A-Za-z0-9_.-]+?)(?:\.git)?(?:\/.*)?$/i);
  if (bareGhMatch) {
    const ownerRepo = `${bareGhMatch[1]}/${bareGhMatch[2]}`;
    return {
      valid: true,
      ownerRepo,
      repoUrl: `https://github.com/${ownerRepo}`,
      error: "",
    };
  }

  // Full HTTPS / HTTP URL
  if (/^https?:\/\//i.test(input)) {
    try {
      const parsed = new URL(input);
      const host = parsed.hostname.toLowerCase();
      const parts = parsed.pathname
        .replace(/^\/+|\/+$/g, "")
        .split("/")
        .filter(Boolean);
      if (parts.length < 2) {
        return { valid: false, ownerRepo: "", repoUrl: "", error: `Invalid repository URL: ${input}` };
      }
      const owner = parts[0];
      const repo = parts[1].replace(/\.git$/i, "");
      if (host === "github.com" || host === "www.github.com") {
        const ownerRepo = `${owner}/${repo}`;
        return {
          valid: true,
          ownerRepo,
          repoUrl: `https://github.com/${ownerRepo}`,
          error: "",
        };
      }
      const cleanUrl = `${parsed.protocol}//${parsed.host}/${owner}/${repo}`;
      return {
        valid: true,
        ownerRepo: `${owner}/${repo}`,
        repoUrl: cleanUrl,
        error: "",
      };
    } catch {
      return { valid: false, ownerRepo: "", repoUrl: "", error: `Malformed repository URL: ${input}` };
    }
  }

  return {
    valid: false,
    ownerRepo: "",
    repoUrl: "",
    error: `Invalid repository "${input}". Expected "owner/repo" or a full GitHub URL.`,
  };
}

function getDefaultConfig() {
  const rawRepo = String(process.env.CURSOR_CLOUD_DEFAULT_REPO || DEFAULT_REPO_RAW).trim() || DEFAULT_REPO_RAW;
  const parsedRepo = normalizeRepo(rawRepo);
  const fallbackRepo = parsedRepo.valid ? parsedRepo : normalizeRepo(DEFAULT_REPO_RAW);
  const branch = String(process.env.CURSOR_CLOUD_DEFAULT_BRANCH || DEFAULT_BRANCH).trim() || DEFAULT_BRANCH;
  const model = String(process.env.CURSOR_CLOUD_DEFAULT_MODEL || DEFAULT_MODEL).trim() || DEFAULT_MODEL;
  return {
    repo: fallbackRepo.ownerRepo,
    repoUrl: fallbackRepo.repoUrl,
    branch,
    model,
  };
}

function parseControlCommand(userMessage) {
  const trimmed = String(userMessage || "").trim();
  if (!trimmed.startsWith("/")) return null;
  const m = trimmed.match(/^\/([a-zA-Z0-9_-]+)(?:\s+([\s\S]*))?$/);
  if (!m) return null;
  const cmd = m[1].toLowerCase();
  const rest = String(m[2] || "").trim();
  const known = new Set(["new", "reset", "archive", "status", "repo", "branch", "model", "models", "help"]);
  if (!known.has(cmd)) return null;
  return { cmd, rest };
}

function parseMessageDirectives(userMessage) {
  const lines = String(userMessage || "").replace(/\r\n/g, "\n").split("\n");
  const directives = { repoRaw: "", branch: "", model: "" };
  const remainingLines = [];
  let inCodeFence = false;

  const directiveTokenRe =
    /^(repo|repository|branch|ref|model)\s*[:：=]\s*(?:"([^"]+)"|'([^']+)'|([^\s,;]+))(?:\s*[,;]?\s*|$)/i;

  // Pass 1: Extract standalone directive lines outside fenced code blocks.
  for (const line of lines) {
    const trimmed = line.trim();
    if (/^```/.test(trimmed)) {
      inCodeFence = !inCodeFence;
      remainingLines.push(line);
      continue;
    }
    if (!inCodeFence && trimmed) {
      let cursor = trimmed;
      const matchedPairs = [];
      while (cursor.length > 0) {
        const m = cursor.match(directiveTokenRe);
        if (!m) break;
        matchedPairs.push({
          key: m[1].toLowerCase(),
          value: (m[2] || m[3] || m[4] || "").trim(),
        });
        cursor = cursor.slice(m[0].length).trim();
      }
      if (matchedPairs.length > 0 && cursor.length === 0) {
        for (const pair of matchedPairs) {
          if (pair.key === "repo" || pair.key === "repository") directives.repoRaw = pair.value;
          else if (pair.key === "branch" || pair.key === "ref") directives.branch = pair.value;
          else if (pair.key === "model") directives.model = pair.value;
        }
        continue;
      }
    }
    remainingLines.push(line);
  }

  // Pass 2: Also support leading inline directives before the prompt text, e.g.:
  // `repo: weugit/reason-network branch: main model: grok-4.7 Fix the build`
  let promptText = remainingLines.join("\n").trim();
  while (promptText.length > 0) {
    const m = promptText.match(directiveTokenRe);
    if (!m) break;
    const key = m[1].toLowerCase();
    const val = (m[2] || m[3] || m[4] || "").trim();
    if (key === "repo" || key === "repository") directives.repoRaw = val;
    else if (key === "branch" || key === "ref") directives.branch = val;
    else if (key === "model") directives.model = val;
    promptText = promptText.slice(m[0].length).trimStart();
  }

  let repoInfo = null;
  if (directives.repoRaw) {
    repoInfo = normalizeRepo(directives.repoRaw);
  }

  return {
    repoRaw: directives.repoRaw,
    repoInfo,
    branch: directives.branch,
    model: directives.model,
    promptText: promptText.trim(),
  };
}

function loadSessionsFromDisk() {
  try {
    if (!fs.existsSync(STATE_FILE)) return;
    const raw = JSON.parse(fs.readFileSync(STATE_FILE, "utf8"));
    if (!raw || typeof raw !== "object") return;
    const entries = Array.isArray(raw.sessions) ? raw.sessions : Object.entries(raw);
    const defaults = getDefaultConfig();
    for (const item of entries) {
      let key = "";
      let val = null;
      if (Array.isArray(item) && item.length === 2) {
        key = String(item[0] || "").trim();
        val = item[1];
      } else if (item && typeof item === "object" && item.key) {
        key = String(item.key || "").trim();
        val = item;
      }
      if (!key || !val || typeof val !== "object") continue;
      const normRepo = normalizeRepo(val.repo || val.repoUrl || defaults.repo);
      peerSessions.set(key, {
        repo: normRepo.valid ? normRepo.ownerRepo : defaults.repo,
        repoUrl: normRepo.valid ? normRepo.repoUrl : defaults.repoUrl,
        branch: String(val.branch || defaults.branch).trim() || defaults.branch,
        model: String(val.model || defaults.model).trim() || defaults.model,
        agentId: String(val.agentId || "").trim(),
        agentUrl: String(val.agentUrl || "").trim(),
        agentRepo: String(val.agentRepo || "").trim(),
        agentBranch: String(val.agentBranch || "").trim(),
        remoteBranch: String(val.remoteBranch || "").trim(),
        prUrl: String(val.prUrl || "").trim(),
        lastStatus: String(val.lastStatus || "").trim(),
        updatedAt: String(val.updatedAt || new Date().toISOString()),
      });
    }
  } catch (err) {
    log("WARN", `Failed to load persisted sessions from ${STATE_FILE}: ${oneLine(err.message)}`);
  }
}

function saveSessionsToDisk() {
  try {
    ensureParentDir(STATE_FILE);
    while (peerSessions.size > MAX_SESSIONS) {
      const oldest = peerSessions.keys().next().value;
      if (oldest) peerSessions.delete(oldest);
      else break;
    }
    const payload = {
      version: 1,
      updatedAt: new Date().toISOString(),
      sessions: [...peerSessions.entries()].map(([key, s]) => ({
        key,
        repo: s.repo,
        repoUrl: s.repoUrl,
        branch: s.branch,
        model: s.model,
        agentId: s.agentId,
        agentUrl: s.agentUrl,
        agentRepo: s.agentRepo,
        agentBranch: s.agentBranch,
        remoteBranch: s.remoteBranch,
        prUrl: s.prUrl,
        lastStatus: s.lastStatus,
        updatedAt: s.updatedAt,
      })),
    };
    const tmp = `${STATE_FILE}.${process.pid}.tmp`;
    fs.writeFileSync(tmp, JSON.stringify(payload, null, 2) + "\n", "utf8");
    fs.renameSync(tmp, STATE_FILE);
  } catch (err) {
    log("WARN", `Failed to persist sessions to ${STATE_FILE}: ${oneLine(err.message)}`);
  }
}

function getOrCreateSession(key, persistMap = peerSessions) {
  let session = persistMap.get(key);
  if (!session) {
    const defaults = getDefaultConfig();
    session = {
      repo: defaults.repo,
      repoUrl: defaults.repoUrl,
      branch: defaults.branch,
      model: defaults.model,
      agentId: "",
      agentUrl: "",
      agentRepo: "",
      agentBranch: "",
      remoteBranch: "",
      prUrl: "",
      lastStatus: "",
      updatedAt: new Date().toISOString(),
    };
    persistMap.set(key, session);
  }
  return session;
}

function clearSessionAgent(session) {
  session.agentId = "";
  session.agentUrl = "";
  session.agentRepo = "";
  session.agentBranch = "";
  session.remoteBranch = "";
  session.prUrl = "";
  session.lastStatus = "";
  session.updatedAt = new Date().toISOString();
}

function buildAuthHeaders(apiKey) {
  const basic = Buffer.from(`${apiKey}:`, "utf8").toString("base64");
  return {
    Authorization: `Basic ${basic}`,
    "Content-Type": "application/json",
    "User-Agent": USER_AGENT,
  };
}

async function cursorApiFetch(apiKey, apiPath, options = {}) {
  const { method = "GET", body = null, timeoutMs = HTTP_TIMEOUT_MS, signal = null } = options;
  const controller = new AbortController();
  const timer = setTimeout(() => controller.abort(new Error(`HTTP timeout after ${timeoutMs}ms`)), timeoutMs);
  timer.unref();

  const onExternalAbort = () => controller.abort(signal.reason || new Error("Aborted"));
  if (signal) {
    if (signal.aborted) {
      clearTimeout(timer);
      throw new Error("Request aborted.");
    }
    signal.addEventListener("abort", onExternalAbort, { once: true });
  }

  try {
    const res = await fetch(`${BASE_URL}${apiPath}`, {
      method,
      redirect: "manual",
      headers: buildAuthHeaders(apiKey),
      body: body !== null ? JSON.stringify(body) : undefined,
      signal: controller.signal,
    });

    if (res.status >= 300 && res.status < 400) {
      throw new Error(`Cursor Cloud API refused redirect (HTTP ${res.status}); never forwarding credentials.`);
    }

    const rawText = await res.text();
    let json = null;
    if (rawText) {
      try {
        json = JSON.parse(rawText);
      } catch {
        json = null;
      }
    }
    return { ok: res.ok, status: res.status, rawText, json };
  } finally {
    clearTimeout(timer);
    if (signal) signal.removeEventListener("abort", onExternalAbort);
  }
}

async function fetchAvailableModels(apiKey) {
  const res = await cursorApiFetch(apiKey, "/v1/models", { method: "GET", timeoutMs: 10_000 });
  if (!res.ok) {
    throw new Error(`GET /v1/models failed (HTTP ${res.status}): ${oneLine(res.rawText, 200)}`);
  }
  const list = Array.isArray(res.json?.models)
    ? res.json.models
    : Array.isArray(res.json?.data)
      ? res.json.data
      : Array.isArray(res.json)
        ? res.json
        : [];
  const seen = new Set();
  const modelEntries = [];
  for (const item of list) {
    const id = typeof item === "string" ? item.trim() : String(item?.id || item?.name || "").trim();
    if (!id || seen.has(id)) continue;
    seen.add(id);
    const name = typeof item === "object" && item && typeof item.name === "string" ? item.name.trim() : "";
    const description =
      typeof item === "object" && item && typeof item.description === "string" ? item.description.trim() : "";
    modelEntries.push({
      id,
      name: name && name !== id ? name : "",
      description,
    });
  }
  const models = modelEntries.map((entry) => entry.id);
  return { status: res.status, models, modelEntries };
}

function normalizeModelsForCache({ models = [], modelEntries = null } = {}) {
  const seen = new Set();
  const rest = [];
  let autoEntry = {
    id: DEFAULT_MODEL,
    name: "Auto",
    description: "Let Cursor Cloud automatically select the best model",
  };

  const ingest = (item) => {
    const id = typeof item === "string" ? item.trim() : String(item?.id || item?.value || item?.name || "").trim();
    if (!id) return;
    const rawName = typeof item === "object" && item && typeof item.name === "string" ? item.name.trim() : "";
    const rawDesc =
      typeof item === "object" && item && typeof item.description === "string" ? item.description.trim() : "";

    if (id.toLowerCase() === DEFAULT_MODEL) {
      if (rawName && rawName.toLowerCase() !== DEFAULT_MODEL) autoEntry.name = rawName;
      if (rawDesc) autoEntry.description = rawDesc;
      return;
    }
    if (seen.has(id)) return;
    seen.add(id);
    rest.push({
      id,
      name: rawName && rawName !== id ? rawName : id,
      description: rawDesc,
    });
  };

  if (Array.isArray(modelEntries) && modelEntries.length > 0) {
    for (const entry of modelEntries) ingest(entry);
  }
  if (Array.isArray(models) && models.length > 0) {
    for (const id of models) ingest(id);
  }

  const normalizedEntries = [autoEntry, ...rest];
  return {
    models: normalizedEntries.map((entry) => entry.id),
    modelEntries: normalizedEntries,
  };
}

function writeModelsCacheFile({ models = [], modelEntries = null, cacheFile = MODELS_CACHE_FILE, baseUrl = BASE_URL } = {}) {
  const targetPath = String(cacheFile || "").trim();
  if (!targetPath) {
    return { ok: false, cacheFile: "", count: 0, models: [], error: "Models cache path is empty." };
  }
  const normalized = normalizeModelsForCache({ models, modelEntries });
  const payload = {
    version: 1,
    updatedAt: new Date().toISOString(),
    source: `${baseUrl}/v1/models`,
    models: normalized.modelEntries,
  };
  let tmpPath = "";
  try {
    ensureParentDir(targetPath);
    tmpPath = `${targetPath}.${process.pid}.${Date.now()}.tmp`;
    fs.writeFileSync(tmpPath, JSON.stringify(payload, null, 2) + "\n", "utf8");
    fs.renameSync(tmpPath, targetPath);
    tmpPath = "";
    return {
      ok: true,
      cacheFile: targetPath,
      count: normalized.modelEntries.length,
      models: normalized.models,
      error: "",
    };
  } catch (err) {
    if (tmpPath) {
      try {
        if (fs.existsSync(tmpPath)) fs.unlinkSync(tmpPath);
      } catch {
        // Ignore cleanup failure.
      }
    }
    const errMsg = oneLine(err.message, 180);
    log("WARN", `[${NODE_NAME}] failed to write models cache (${targetPath}): ${errMsg}`);
    return {
      ok: false,
      cacheFile: targetPath,
      count: 0,
      models: normalized.models,
      error: errMsg,
    };
  }
}

async function refreshModelsCache({
  apiKey,
  fetchModelsFn = fetchAvailableModels,
  cacheFile = MODELS_CACHE_FILE,
  baseUrl = BASE_URL,
  reason = "refresh",
} = {}) {
  const key = String(apiKey || "").trim();
  if (!key) {
    return { ok: false, skipped: true, count: 0, models: [], cacheFile, error: "" };
  }
  try {
    const fetched = await fetchModelsFn(key);
    const written = writeModelsCacheFile({
      models: fetched.models || [],
      modelEntries: fetched.modelEntries || null,
      cacheFile,
      baseUrl,
    });
    if (written.ok) {
      log("INFO", `[${NODE_NAME}] updated models cache (${reason}, count=${written.count}) -> ${written.cacheFile}`);
    }
    return { ...written, skipped: false };
  } catch (err) {
    const errMsg = oneLine(err.message, 180);
    log("WARN", `[${NODE_NAME}] failed to refresh models cache (${reason}): ${errMsg}`);
    return { ok: false, skipped: false, count: 0, models: [], cacheFile, error: errMsg };
  }
}

function formatModelsReply({
  models = [],
  modelEntries = null,
  sessionModel = DEFAULT_MODEL,
  defaultModel = getDefaultConfig().model,
  baseUrl = BASE_URL,
}) {
  const normalizedEntries = [];
  const seen = new Set();
  const pushEntry = (entry) => {
    const id = typeof entry === "string" ? entry.trim() : String(entry?.id || "").trim();
    if (!id || seen.has(id)) return;
    seen.add(id);
    normalizedEntries.push({
      id,
      name: typeof entry === "object" && entry && typeof entry.name === "string" ? entry.name.trim() : "",
      description:
        typeof entry === "object" && entry && typeof entry.description === "string" ? entry.description.trim() : "",
    });
  };

  pushEntry({ id: "auto", name: "Cursor Cloud Auto" });
  if (Array.isArray(modelEntries) && modelEntries.length > 0) {
    for (const entry of modelEntries) pushEntry(entry);
  } else {
    for (const id of models) pushEntry(id);
  }

  const lines = [
    `**Cursor Cloud 可用模型** (\`${baseUrl}/v1/models\`)`,
    `- **当前会话模型**: \`${sessionModel}\``,
    `- **默认模型**: \`${defaultModel}\``,
    "",
  ];

  if (normalizedEntries.length === 0) {
    lines.push("- *(未返回可用模型)*");
  } else {
    for (const entry of normalizedEntries) {
      const tags = [];
      if (entry.id === sessionModel) tags.push("当前会话");
      if (entry.id === defaultModel) tags.push("默认");
      const namePart = entry.name && entry.name !== entry.id ? ` (${entry.name})` : "";
      const tagPart = tags.length > 0 ? ` — **${tags.join(" · ")}**` : "";
      lines.push(`- \`${entry.id}\`${namePart}${tagPart}`);
    }
  }

  if (sessionModel && !seen.has(sessionModel)) {
    lines.push(`- \`${sessionModel}\` — **当前会话** *(未出现在当前 API 列表中)*`);
  }

  lines.push("", "使用 `/model <name>` 切换当前会话模型，或在消息前加 `model: <name>`。");
  return lines.join("\n");
}

async function archiveCloudAgent(apiKey, agentId) {
  const res = await cursorApiFetch(apiKey, `/v1/agents/${encodeURIComponent(agentId)}/archive`, {
    method: "POST",
    timeoutMs: 12_000,
  });
  if (!res.ok) {
    throw new Error(`POST /v1/agents/${agentId}/archive failed (HTTP ${res.status}): ${oneLine(res.rawText, 200)}`);
  }
  return res.json || { ok: true };
}

async function fetchAgentState(apiKey, agentId, signal = null) {
  const res = await cursorApiFetch(apiKey, `/v1/agents/${encodeURIComponent(agentId)}`, {
    method: "GET",
    timeoutMs: 15_000,
    signal,
  });
  if (!res.ok) {
    const err = new Error(`GET /v1/agents/${agentId} failed (HTTP ${res.status}): ${oneLine(res.rawText, 220)}`);
    err.httpStatus = res.status;
    throw err;
  }
  return res.json && typeof res.json === "object" ? res.json : {};
}

async function fetchConversationReply(apiKey, agentId, signal = null) {
  try {
    const res = await cursorApiFetch(apiKey, `/v1/agents/${encodeURIComponent(agentId)}/conversation`, {
      method: "GET",
      timeoutMs: 20_000,
      signal,
    });
    if (!res.ok || !res.json) return "";
    const messages = Array.isArray(res.json.messages) ? res.json.messages : [];
    const assistantMsgs = messages.filter(
      (m) => m && typeof m === "object" && (m.type === "assistant_message" || m.role === "assistant")
    );
    const last = assistantMsgs[assistantMsgs.length - 1];
    if (!last) return "";
    if (typeof last.text === "string" && last.text.trim()) return last.text.trim();
    if (typeof last.content === "string" && last.content.trim()) return last.content.trim();
    return "";
  } catch {
    return "";
  }
}

function extractAgentLinks(stateObj, fallbackAgentId = "") {
  const target = stateObj && typeof stateObj.target === "object" && stateObj.target ? stateObj.target : {};
  const agentId = String(stateObj?.id || stateObj?.agentId || fallbackAgentId || "").trim();
  const remoteBranch = String(target.branchName || stateObj?.branchName || "").trim();
  const agentUrl = String(
    target.url || stateObj?.url || (agentId ? `https://cursor.com/agents?selectedBcId=${encodeURIComponent(agentId)}` : "")
  ).trim();
  const prUrl = String(
    target.prUrl ||
      target.pullRequestUrl ||
      stateObj?.prUrl ||
      stateObj?.pullRequestUrl ||
      stateObj?.pullRequest?.url ||
      ""
  ).trim();
  return { agentId, remoteBranch, agentUrl, prUrl };
}

function buildBranchWebUrl(repoUrl, branchName) {
  if (!repoUrl || !branchName) return "";
  if (/^https?:\/\/(?:www\.)?github\.com\/[^/]+\/[^/]+$/i.test(repoUrl)) {
    const encoded = branchName
      .split("/")
      .map((seg) => encodeURIComponent(seg))
      .join("/");
    return `${repoUrl}/tree/${encoded}`;
  }
  return "";
}

const MAX_ARTIFACT_LINKS = 20;

function isHttpUrl(raw) {
  const s = String(raw || "").trim();
  if (!/^https?:\/\//i.test(s)) return false;
  try {
    const parsed = new URL(s);
    return parsed.protocol === "http:" || parsed.protocol === "https:";
  } catch {
    return false;
  }
}

function classifyArtifactKind(url, label = "", rawType = "", defaultKind = "artifact") {
  const hint = `${String(rawType || "")} ${String(defaultKind || "")}`.toLowerCase();
  if (/(?:video|record|screencast|replay|mp4|webm|mov)/.test(hint)) return "recording";
  if (/(?:image|screenshot|snapshot|screen|photo|png|jpg|jpeg|webp)/.test(hint)) return "screenshot";

  let pathProbe = String(label || "").toLowerCase();
  if (!pathProbe && url) {
    try {
      pathProbe = new URL(url).pathname.toLowerCase();
    } catch {
      pathProbe = String(url).toLowerCase();
    }
  }
  if (/\.(?:mp4|webm|mov|mkv|avi|m4v|gif)(?:$|\?)/i.test(pathProbe)) return "recording";
  if (/\.(?:png|jpe?g|webp|bmp|svg)(?:$|\?)/i.test(pathProbe)) return "screenshot";
  if (defaultKind === "recording" || defaultKind === "screenshot") return defaultKind;
  return "artifact";
}

function deriveArtifactLabel(url, explicitLabel = "") {
  const clean = String(explicitLabel || "").trim();
  if (clean) return oneLine(clean, 100);
  try {
    const parsed = new URL(url);
    const segments = parsed.pathname.split("/").filter(Boolean);
    if (segments.length > 0) {
      return oneLine(decodeURIComponent(segments[segments.length - 1]), 100);
    }
  } catch {
    // Ignore malformed URL path decoding.
  }
  return "";
}

function extractArtifactLinks(sourceObj, defaultKind = "artifact") {
  const collected = [];
  const byUrl = new Map();

  const addArtifact = (rawUrl, explicitLabel = "", rawType = "", kindHint = defaultKind) => {
    const url = String(rawUrl || "").trim();
    if (!isHttpUrl(url)) return;
    const label = deriveArtifactLabel(url, explicitLabel);
    const kind = classifyArtifactKind(url, label, rawType, kindHint);
    const existing = byUrl.get(url);
    if (existing) {
      if (!existing.label && label) existing.label = label;
      if (existing.kind === "artifact" && kind !== "artifact") existing.kind = kind;
      return;
    }
    if (collected.length >= MAX_ARTIFACT_LINKS) return;
    const entry = { url, label, kind };
    byUrl.set(url, entry);
    collected.push(entry);
  };

  const visitItem = (item, kindHint) => {
    if (!item) return;
    if (typeof item === "string") {
      addArtifact(item, "", "", kindHint);
      return;
    }
    if (typeof item !== "object" || Array.isArray(item)) return;
    const url =
      item.url ||
      item.downloadUrl ||
      item.download_url ||
      item.presignedUrl ||
      item.presigned_url ||
      item.signedUrl ||
      item.signed_url ||
      item.recordingUrl ||
      item.recording_url ||
      item.videoUrl ||
      item.video_url ||
      item.screenshotUrl ||
      item.screenshot_url ||
      item.imageUrl ||
      item.image_url ||
      item.href ||
      item.src ||
      "";
    const label =
      item.name ||
      item.filename ||
      item.fileName ||
      item.title ||
      item.label ||
      item.path ||
      item.id ||
      "";
    const rawType =
      item.type ||
      item.kind ||
      item.category ||
      item.mimeType ||
      item.mime_type ||
      item.contentType ||
      item.content_type ||
      "";
    if (url) {
      addArtifact(url, label, rawType, kindHint);
    }
  };

  const visitContainer = (node, kindHint = defaultKind, depth = 0) => {
    if (!node || depth > 3) return;
    if (Array.isArray(node)) {
      for (const item of node) visitItem(item, kindHint);
      return;
    }
    if (typeof node !== "object") return;

    const listFields = [
      ["artifacts", "artifact"],
      ["recordings", "recording"],
      ["videos", "recording"],
      ["screenshots", "screenshot"],
      ["images", "screenshot"],
      ["media", "artifact"],
      ["items", kindHint],
      ["data", kindHint],
    ];
    for (const [field, fieldKind] of listFields) {
      if (Array.isArray(node[field])) {
        for (const item of node[field]) visitItem(item, fieldKind);
      } else if (node[field] && typeof node[field] === "object") {
        visitItem(node[field], fieldKind);
      }
    }

    const singularFields = [
      ["recordingUrl", "recording"],
      ["recording_url", "recording"],
      ["videoUrl", "recording"],
      ["video_url", "recording"],
      ["screenshotUrl", "screenshot"],
      ["screenshot_url", "screenshot"],
      ["artifactUrl", "artifact"],
      ["artifact_url", "artifact"],
    ];
    for (const [field, fieldKind] of singularFields) {
      if (typeof node[field] === "string") {
        addArtifact(node[field], "", fieldKind, fieldKind);
      }
    }

    if (node.recording && typeof node.recording === "object") {
      visitItem(node.recording, "recording");
    }
    if (node.screenshot && typeof node.screenshot === "object") {
      visitItem(node.screenshot, "screenshot");
    }
    if (node.target && typeof node.target === "object") {
      visitContainer(node.target, kindHint, depth + 1);
    }
    if (node.result && typeof node.result === "object") {
      visitContainer(node.result, kindHint, depth + 1);
    }
  };

  visitContainer(sourceObj, defaultKind, 0);
  return collected;
}

function mergeArtifactLinks(...lists) {
  const merged = [];
  const byUrl = new Map();
  for (const list of lists) {
    if (!Array.isArray(list)) continue;
    for (const item of list) {
      if (!item || !isHttpUrl(item.url)) continue;
      const existing = byUrl.get(item.url);
      if (existing) {
        if (!existing.label && item.label) existing.label = item.label;
        if (existing.kind === "artifact" && item.kind && item.kind !== "artifact") existing.kind = item.kind;
        continue;
      }
      if (merged.length >= MAX_ARTIFACT_LINKS) break;
      const copy = {
        url: item.url,
        label: String(item.label || "").trim(),
        kind: item.kind || "artifact",
      };
      byUrl.set(copy.url, copy);
      merged.push(copy);
    }
  }
  return merged;
}

async function fetchAgentArtifactsBestEffort(apiKey, agentId, signal = null) {
  try {
    const res = await cursorApiFetch(apiKey, `/v1/agents/${encodeURIComponent(agentId)}/artifacts`, {
      method: "GET",
      timeoutMs: 10_000,
      signal,
    });
    if (!res.ok || !res.json) return [];
    return extractArtifactLinks(res.json, "artifact");
  } catch {
    return [];
  }
}

function formatArtifactBullet(artifact) {
  const kindTag =
    artifact.kind === "recording"
      ? "[Recording]"
      : artifact.kind === "screenshot"
        ? "[Screenshot]"
        : "[Artifact]";
  const labelPart = artifact.label ? ` \`${artifact.label}\`` : "";
  return `  - ${kindTag}${labelPart} (${artifact.url})`;
}

function formatAgentFooter({ agentId, agentUrl, repo, repoUrl, branch, model, remoteBranch, prUrl, artifacts = [], note }) {
  const lines = ["", "---"];
  if (note) lines.push(`- **Note**: ${note}`);
  if (agentId) {
    lines.push(`- **Cursor Cloud Agent**: \`${agentId}\`${agentUrl ? ` (${agentUrl})` : ""}`);
  }
  lines.push(`- **Repository**: \`${repo}\` (base: \`${branch}\`, model: \`${model}\`)`);
  if (remoteBranch) {
    const branchWeb = buildBranchWebUrl(repoUrl, remoteBranch);
    lines.push(`- **Branch**: \`${remoteBranch}\`${branchWeb ? ` (${branchWeb})` : ""}`);
  }
  if (prUrl) {
    lines.push(`- **Pull Request**: ${prUrl}`);
  }
  const cleanArtifacts = mergeArtifactLinks(artifacts);
  if (cleanArtifacts.length > 0) {
    lines.push(`- **Artifacts (${cleanArtifacts.length})**:`);
    for (const art of cleanArtifacts) {
      lines.push(formatArtifactBullet(art));
    }
  }
  return lines.join("\n");
}

async function runCursorCloudTurn({ apiKey, session, promptText, onStatusUpdate, signal }) {
  const startedAt = Date.now();
  let agentId = session.agentId;
  let launchedFresh = false;
  let note = "";

  // If an existing agent is bound to a different repo or explicitly changed base branch, start fresh.
  if (agentId && ((session.agentRepo && session.agentRepo !== session.repo) || (session.agentBranch && session.agentBranch !== session.branch))) {
    note = `Previous agent \`${agentId}\` targeted \`${session.agentRepo || "?"}@${session.agentBranch || "?"}\`; launched a new agent for \`${session.repo}@${session.branch}\`.`;
    clearSessionAgent(session);
    agentId = "";
  }

  if (!agentId) {
    launchedFresh = true;
    const createPayload = {
      prompt: { text: promptText },
      source: {
        repository: session.repoUrl,
        ref: session.branch,
      },
      target: {
        autoCreatePr: AUTO_CREATE_PR,
      },
    };
    if (session.model && session.model !== "auto") {
      createPayload.model = session.model;
    }

    if (typeof onStatusUpdate === "function") {
      await onStatusUpdate(`Cursor Cloud · creating agent (${session.repo})`);
    }
    const createRes = await cursorApiFetch(apiKey, "/v1/agents", {
      method: "POST",
      body: createPayload,
      timeoutMs: HTTP_TIMEOUT_MS,
      signal,
    });
    if (!createRes.ok) {
      throw new Error(`POST /v1/agents failed (HTTP ${createRes.status}): ${oneLine(createRes.rawText, 300)}`);
    }
    const created = createRes.json && typeof createRes.json === "object" ? createRes.json : {};
    const links = extractAgentLinks(created);
    if (!links.agentId) {
      throw new Error(`Cursor Cloud API did not return an agent id: ${oneLine(createRes.rawText, 240)}`);
    }
    agentId = links.agentId;
    session.agentId = agentId;
    session.agentRepo = session.repo;
    session.agentBranch = session.branch;
    session.agentUrl = links.agentUrl;
    session.remoteBranch = links.remoteBranch;
    session.prUrl = links.prUrl;
    session.lastStatus = String(created.status || "CREATING").toUpperCase();
    session.updatedAt = new Date().toISOString();
    saveSessionsToDisk();
    log("INFO", `[${NODE_NAME}] created Cursor Cloud agent id=${agentId} repo=${session.repo} ref=${session.branch} model=${session.model}`);
  } else {
    if (typeof onStatusUpdate === "function") {
      await onStatusUpdate(`Cursor Cloud · follow-up (${agentId.slice(0, 12)})`);
    }
    const followRes = await cursorApiFetch(apiKey, `/v1/agents/${encodeURIComponent(agentId)}/followup`, {
      method: "POST",
      body: { prompt: { text: promptText } },
      timeoutMs: HTTP_TIMEOUT_MS,
      signal,
    });
    if (!followRes.ok) {
      if (followRes.status === 404 || followRes.status === 410) {
        clearSessionAgent(session);
        saveSessionsToDisk();
        throw new Error(
          `Active agent \`${agentId}\` is no longer available (HTTP ${followRes.status}). Session has been reset—please resend your message or use /new.`
        );
      }
      throw new Error(
        `POST /v1/agents/${agentId}/followup failed (HTTP ${followRes.status}): ${oneLine(followRes.rawText, 300)}`
      );
    }
    session.lastStatus = "RUNNING";
    session.updatedAt = new Date().toISOString();
    saveSessionsToDisk();
    log("INFO", `[${NODE_NAME}] sent follow-up to Cursor Cloud agent id=${agentId}`);
  }

  // Poll until terminal status or timeout.
  const deadline = Date.now() + TURN_TIMEOUT_MS;
  let finalState = {};
  let completed = false;
  let tick = 0;

  // Brief initial pause on follow-up so status transitions out of previous FINISHED/IDLE state.
  if (!launchedFresh) {
    await sleep(Math.min(2_500, POLL_INTERVAL_MS), signal);
  }

  while (Date.now() < deadline) {
    if (shuttingDown || (signal && signal.aborted)) {
      throw new Error(`Turn cancelled while waiting for Cursor Cloud agent \`${agentId}\`.`);
    }

    finalState = await fetchAgentState(apiKey, agentId, signal);
    const status = String(finalState.status || "").toUpperCase();
    const links = extractAgentLinks(finalState, agentId);
    if (links.agentUrl) session.agentUrl = links.agentUrl;
    if (links.remoteBranch) session.remoteBranch = links.remoteBranch;
    if (links.prUrl) session.prUrl = links.prUrl;
    if (status) session.lastStatus = status;
    session.updatedAt = new Date().toISOString();

    if (TERMINAL_SUCCESS_STATUSES.has(status)) {
      completed = true;
      break;
    }
    if (TERMINAL_FAILURE_STATUSES.has(status)) {
      saveSessionsToDisk();
      const errDetail = oneLine(finalState.error || finalState.summary || JSON.stringify(finalState), 280);
      throw new Error(`Cursor Cloud agent \`${agentId}\` ended with status ${status}: ${errDetail}`);
    }

    tick += 1;
    if (tick === 1 || tick % 3 === 0) {
      if (typeof onStatusUpdate === "function") {
        await onStatusUpdate(`Cursor Cloud · ${status || "RUNNING"} (${session.repo})`);
      }
    }
    await sleep(POLL_INTERVAL_MS, signal);
  }

  saveSessionsToDisk();

  if (!completed) {
    throw new Error(
      `Cursor Cloud agent \`${agentId}\` timed out after ${Math.round(TURN_TIMEOUT_MS / 1000)}s (last status: ${session.lastStatus || "UNKNOWN"}). Use /status to check progress or /archive to close it.`
    );
  }

  const [conversationText, apiArtifacts] = await Promise.all([
    fetchConversationReply(apiKey, agentId, signal),
    fetchAgentArtifactsBestEffort(apiKey, agentId, signal),
  ]);
  const artifacts = mergeArtifactLinks(extractArtifactLinks(finalState), apiArtifacts);
  const bodyText =
    conversationText ||
    String(finalState.summary || "").trim() ||
    `Cursor Cloud agent \`${agentId}\` finished (${session.lastStatus || "FINISHED"}).`;

  const footer = formatAgentFooter({
    agentId,
    agentUrl: session.agentUrl,
    repo: session.repo,
    repoUrl: session.repoUrl,
    branch: session.branch,
    model: session.model,
    remoteBranch: session.remoteBranch,
    prUrl: session.prUrl,
    artifacts,
    note,
  });

  return {
    ok: true,
    elapsedMs: Date.now() - startedAt,
    reply: `${bodyText}${footer}`,
  };
}

function formatHelpText() {
  return [
    `**Cursor Cloud Bridge (\`${NODE_NAME}\`)**`,
    "",
    "**Control commands:**",
    "- `/status` — Show active repo, branch, model, agent ID, and API key status",
    "- `/models` — List available models from `GET /v1/models` and highlight current/default model",
    "- `/model <name>` — Set model for this session (`auto`, `grok-4.7`, `claude-sonnet-4.6`, etc.); omit argument to list models",
    "- `/new [prompt]` — Detach active agent and start a fresh Cloud Agent (optionally running `prompt` right away)",
    "- `/archive` — Archive the current Cloud Agent on Cursor Cloud to stop idle credit usage",
    "- `/repo <owner/repo | GitHub URL> [branch]` — Set default repository (and optional base branch) for this conversation",
    "- `/branch <ref>` — Set base branch/ref for new Cloud Agents",
    "- `/help` — Show this help",
    "",
    "**Inline directives (prefix any message):**",
    "- `repo: owner/name` (or full GitHub URL)",
    "- `branch: main`",
    "- `model: auto`",
    "",
    "**First-use API Key setup:**",
    "- If no API key is configured yet, sending your first task or `/models` automatically opens Cursor Dashboard and a Windows DPAPI masked input dialog, saves to `~/.config/cursor/api-key.dpapi`, and continues your message seamlessly.",
  ].join("\n");
}

async function handleControlCommand({
  cmd,
  rest,
  session,
  keyInfo,
  dryRun = false,
  onStatusUpdate = null,
  setupPromptFn = null,
  loadKeyFn = loadCursorApiKey,
  fetchModelsFn = fetchAvailableModels,
  setupTimeoutMs = KEY_SETUP_TIMEOUT_MS,
  modelsCacheFile = null,
}) {
  if (cmd === "help") {
    return { ok: true, reply: formatHelpText(), handled: true, continuePrompt: "" };
  }

  if (cmd === "status") {
    let liveStatus = session.lastStatus || "none";
    if (!dryRun && session.agentId && keyInfo.apiKey) {
      try {
        const live = await fetchAgentState(keyInfo.apiKey, session.agentId);
        const st = String(live.status || "").toUpperCase();
        const links = extractAgentLinks(live, session.agentId);
        if (st) {
          session.lastStatus = st;
          liveStatus = st;
        }
        if (links.agentUrl) session.agentUrl = links.agentUrl;
        if (links.remoteBranch) session.remoteBranch = links.remoteBranch;
        if (links.prUrl) session.prUrl = links.prUrl;
        session.updatedAt = new Date().toISOString();
        if (!dryRun) saveSessionsToDisk();
      } catch (err) {
        liveStatus = `${session.lastStatus || "unknown"} (live check failed: ${oneLine(err.message, 100)})`;
      }
    }

    const lines = [
      `**Cursor Cloud Status (\`${NODE_NAME}\`)**`,
      `- **Repository**: \`${session.repo}\` (${session.repoUrl})`,
      `- **Base Branch**: \`${session.branch}\``,
      `- **Model**: \`${session.model}\``,
      `- **Active Agent**: ${session.agentId ? `\`${session.agentId}\` (${liveStatus})` : "none (next prompt will create a new agent)"}`,
    ];
    if (session.agentUrl) lines.push(`- **Agent URL**: ${session.agentUrl}`);
    if (session.remoteBranch) {
      const branchWeb = buildBranchWebUrl(session.repoUrl, session.remoteBranch);
      lines.push(`- **Remote Branch**: \`${session.remoteBranch}\`${branchWeb ? ` (${branchWeb})` : ""}`);
    }
    if (session.prUrl) lines.push(`- **Pull Request**: ${session.prUrl}`);
    lines.push(
      `- **API Key**: ${
        keyInfo.apiKey
          ? `configured (${keyInfo.source})`
          : `未配置（首次发送任务或 /models 将自动弹窗引导配置，保存至 ${DEFAULT_DPAPI_KEY_FILE}）`
      }`
    );
    return { ok: true, reply: lines.join("\n"), handled: true, continuePrompt: "" };
  }

  if (cmd === "new" || cmd === "reset") {
    const prevId = session.agentId;
    clearSessionAgent(session);
    if (!dryRun) saveSessionsToDisk();
    if (rest) {
      return { ok: true, reply: "", handled: false, continuePrompt: rest };
    }
    const prevNote = prevId ? ` (detached previous agent \`${prevId}\`)` : "";
    return {
      ok: true,
      reply: `Started a fresh Cursor Cloud session${prevNote}. Next message will launch a new agent on \`${session.repo}@${session.branch}\` (model: \`${session.model}\`).`,
      handled: true,
      continuePrompt: "",
    };
  }

  if (cmd === "archive") {
    if (!session.agentId) {
      return {
        ok: true,
        reply: "No active Cursor Cloud agent is bound to this conversation.",
        handled: true,
        continuePrompt: "",
      };
    }
    const targetId = session.agentId;
    if (dryRun) {
      clearSessionAgent(session);
      return {
        ok: true,
        reply: `[dry-run] Would archive Cursor Cloud agent \`${targetId}\` and reset session.`,
        handled: true,
        continuePrompt: "",
      };
    }
    let activeKeyInfo = keyInfo;
    if (!activeKeyInfo.apiKey) {
      const ensured = await ensureCursorApiKey({
        onStatusUpdate,
        setupPromptFn,
        loadKeyFn,
        setupTimeoutMs,
        refreshModelsOnSave: !dryRun || Boolean(modelsCacheFile),
        fetchModelsFn,
        modelsCacheFile: modelsCacheFile || MODELS_CACHE_FILE,
      });
      if (!ensured.ok) {
        return {
          ok: false,
          reply: ensured.message,
          handled: true,
          continuePrompt: "",
        };
      }
      activeKeyInfo = ensured.keyInfo;
    }
    try {
      await archiveCloudAgent(activeKeyInfo.apiKey, targetId);
      clearSessionAgent(session);
      saveSessionsToDisk();
      log("INFO", `[${NODE_NAME}] archived Cursor Cloud agent id=${targetId}`);
      return {
        ok: true,
        reply: `Archived Cursor Cloud agent \`${targetId}\` and cleared active session binding.`,
        handled: true,
        continuePrompt: "",
      };
    } catch (err) {
      return {
        ok: false,
        reply: `Failed to archive Cursor Cloud agent \`${targetId}\`: ${oneLine(err.message, 240)}`,
        handled: true,
        continuePrompt: "",
      };
    }
  }

  if (cmd === "repo") {
    if (!rest) {
      return {
        ok: true,
        reply: `Current repository: \`${session.repo}\` (branch: \`${session.branch}\`). Usage: \`/repo owner/name [branch]\``,
        handled: true,
        continuePrompt: "",
      };
    }
    const tokens = rest.split(/\s+/).filter(Boolean);
    const parsed = normalizeRepo(tokens[0]);
    if (!parsed.valid) {
      return { ok: false, reply: parsed.error, handled: true, continuePrompt: "" };
    }
    const repoChanged = session.repo !== parsed.ownerRepo;
    session.repo = parsed.ownerRepo;
    session.repoUrl = parsed.repoUrl;
    let branchChanged = false;
    if (tokens[1]) {
      branchChanged = session.branch !== tokens[1];
      session.branch = tokens[1];
    }
    let detachedNote = "";
    if ((repoChanged || branchChanged) && session.agentId) {
      detachedNote = ` Detached previous agent \`${session.agentId}\` so the next prompt starts on the new target.`;
      clearSessionAgent(session);
    }
    session.updatedAt = new Date().toISOString();
    if (!dryRun) saveSessionsToDisk();
    return {
      ok: true,
      reply: `Repository set to \`${session.repo}\` (base branch: \`${session.branch}\`).${detachedNote}`,
      handled: true,
      continuePrompt: "",
    };
  }

  if (cmd === "branch") {
    if (!rest) {
      return {
        ok: true,
        reply: `Current base branch: \`${session.branch}\`. Usage: \`/branch <ref>\``,
        handled: true,
        continuePrompt: "",
      };
    }
    const nextBranch = rest.split(/\s+/)[0].trim();
    const changed = session.branch !== nextBranch;
    session.branch = nextBranch;
    let detachedNote = "";
    if (changed && session.agentId) {
      detachedNote = ` Detached previous agent \`${session.agentId}\`.`;
      clearSessionAgent(session);
    }
    session.updatedAt = new Date().toISOString();
    if (!dryRun) saveSessionsToDisk();
    return {
      ok: true,
      reply: `Base branch set to \`${session.branch}\`.${detachedNote}`,
      handled: true,
      continuePrompt: "",
    };
  }

  if (cmd === "model" || cmd === "models") {
    if (!rest || cmd === "models") {
      const defaults = getDefaultConfig();
      if (dryRun && typeof setupPromptFn !== "function" && fetchModelsFn === fetchAvailableModels) {
        return {
          ok: true,
          reply: formatModelsReply({
            models: [],
            sessionModel: session.model,
            defaultModel: defaults.model,
            baseUrl: BASE_URL,
          }),
          handled: true,
          continuePrompt: "",
        };
      }
      let activeKeyInfo = keyInfo;
      if (!activeKeyInfo.apiKey) {
        const ensured = await ensureCursorApiKey({
          onStatusUpdate,
          setupPromptFn,
          loadKeyFn,
          setupTimeoutMs,
          refreshModelsOnSave: false,
        });
        if (!ensured.ok) {
          return {
            ok: false,
            reply: ensured.message,
            handled: true,
            continuePrompt: "",
          };
        }
        activeKeyInfo = ensured.keyInfo;
      }
      try {
        const fetched = await fetchModelsFn(activeKeyInfo.apiKey);
        const cacheTarget = modelsCacheFile || (!dryRun ? MODELS_CACHE_FILE : "");
        if (cacheTarget) {
          const written = writeModelsCacheFile({
            models: fetched.models || [],
            modelEntries: fetched.modelEntries || null,
            cacheFile: cacheTarget,
            baseUrl: BASE_URL,
          });
          if (written.ok && !dryRun) {
            log("INFO", `[${NODE_NAME}] updated models cache (/models, count=${written.count}) -> ${written.cacheFile}`);
          }
        }
        return {
          ok: true,
          reply: formatModelsReply({
            models: fetched.models || [],
            modelEntries: fetched.modelEntries || null,
            sessionModel: session.model,
            defaultModel: defaults.model,
            baseUrl: BASE_URL,
          }),
          handled: true,
          continuePrompt: "",
        };
      } catch (err) {
        return {
          ok: false,
          reply: `当前会话模型: \`${session.model}\`（拉取 \`GET /v1/models\` 失败：${oneLine(err.message, 180)}）。可使用 \`/model <name>\` 手动指定模型。`,
          handled: true,
          continuePrompt: "",
        };
      }
    }
    const nextModel = rest.split(/\s+/)[0].trim();
    session.model = nextModel;
    session.updatedAt = new Date().toISOString();
    if (!dryRun) saveSessionsToDisk();
    return {
      ok: true,
      reply: `Model set to \`${session.model}\` (applies to new Cloud Agents).`,
      handled: true,
      continuePrompt: "",
    };
  }

  return { ok: false, reply: `Unknown command: /${cmd}`, handled: true, continuePrompt: "" };
}

async function isSessionOnline(networkBin, slug) {
  try {
    const res = await runProcess(networkBin, ["who", "--json"], { timeoutMs: HOOK_TIMEOUT_MS });
    if (res.code !== 0) return false;
    const dir = JSON.parse(res.stdout || "{}");
    const sessions = Array.isArray(dir.sessions) ? dir.sessions : [];
    return sessions.some(
      (s) =>
        s &&
        typeof s === "object" &&
        String(s.name || "").toLowerCase() === slug.toLowerCase() &&
        s.status !== "offline"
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

async function sendReasonReply(networkBin, { fromSlug, toAddr, replyToId, body }) {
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

async function processUserMessage({
  fromAddr,
  rawBody,
  dryRun = false,
  onStatusUpdate = null,
  sessionMap = peerSessions,
  loadKeyFn = loadCursorApiKey,
  setupPromptFn = null,
  fetchModelsFn = fetchAvailableModels,
  runTurnFn = runCursorCloudTurn,
  setupTimeoutMs = KEY_SETUP_TIMEOUT_MS,
  modelsCacheFile = null,
}) {
  const startedAt = Date.now();
  const normalized = normalizeIncomingPrompt(rawBody);
  const key = peerSessionKey(fromAddr);
  const session = getOrCreateSession(key, sessionMap);
  let keyInfo = await loadKeyFn();

  if (!normalized.userMessage) {
    return {
      ok: false,
      elapsedMs: Date.now() - startedAt,
      reply: `[Cursor Cloud Bridge] Received an empty message. Send a task or \`/help\`.`,
      normalized,
      session,
    };
  }

  let effectiveUserMsg = normalized.userMessage;
  const cmdParsed = parseControlCommand(effectiveUserMsg);
  if (cmdParsed) {
    const cmdRes = await handleControlCommand({
      cmd: cmdParsed.cmd,
      rest: cmdParsed.rest,
      session,
      keyInfo,
      dryRun,
      onStatusUpdate,
      setupPromptFn,
      loadKeyFn,
      fetchModelsFn,
      setupTimeoutMs,
      modelsCacheFile,
    });
    if (cmdRes.handled) {
      return {
        ok: cmdRes.ok,
        elapsedMs: Date.now() - startedAt,
        reply: cmdRes.reply,
        normalized,
        session,
      };
    }
    // `/new <prompt>` continues below with `continuePrompt`
    effectiveUserMsg = cmdRes.continuePrompt;
  }

  const directives = parseMessageDirectives(effectiveUserMsg);
  if (directives.repoInfo) {
    if (!directives.repoInfo.valid) {
      return {
        ok: false,
        elapsedMs: Date.now() - startedAt,
        reply: `[Cursor Cloud Bridge] ${directives.repoInfo.error}`,
        normalized,
        session,
      };
    }
    session.repo = directives.repoInfo.ownerRepo;
    session.repoUrl = directives.repoInfo.repoUrl;
  }
  if (directives.branch) {
    session.branch = directives.branch;
  }
  if (directives.model) {
    session.model = directives.model;
  }

  if (!directives.promptText) {
    if (!dryRun) saveSessionsToDisk();
    return {
      ok: true,
      elapsedMs: Date.now() - startedAt,
      reply: `Updated target settings: \`${session.repo}@${session.branch}\` (model: \`${session.model}\`). Include a prompt to run a Cursor Cloud Agent.`,
      normalized,
      session,
    };
  }

  const finalPrompt = normalized.handoffContext
    ? `${directives.promptText}\n\n---\n[Recent thread context]\n${normalized.handoffContext}`
    : directives.promptText;

  if (dryRun && typeof setupPromptFn !== "function" && runTurnFn === runCursorCloudTurn) {
    return {
      ok: true,
      elapsedMs: Date.now() - startedAt,
      reply: `[dry-run] Would ${session.agentId ? `follow-up agent \`${session.agentId}\`` : "launch new Cursor Cloud agent"} on \`${session.repo}@${session.branch}\` (model: \`${session.model}\`), promptChars=${finalPrompt.length}`,
      normalized,
      directives,
      finalPrompt,
      session,
    };
  }

  if (!keyInfo.apiKey) {
    const ensured = await ensureCursorApiKey({
      onStatusUpdate,
      setupPromptFn,
      loadKeyFn,
      setupTimeoutMs,
      refreshModelsOnSave: !dryRun || Boolean(modelsCacheFile),
      fetchModelsFn,
      modelsCacheFile: modelsCacheFile || MODELS_CACHE_FILE,
    });
    if (!ensured.ok) {
      return {
        ok: false,
        elapsedMs: Date.now() - startedAt,
        reply: ensured.message,
        normalized,
        directives,
        finalPrompt,
        session,
      };
    }
    keyInfo = ensured.keyInfo;
  }

  if (dryRun && runTurnFn === runCursorCloudTurn) {
    return {
      ok: true,
      elapsedMs: Date.now() - startedAt,
      reply: `[dry-run] Would ${session.agentId ? `follow-up agent \`${session.agentId}\`` : "launch new Cursor Cloud agent"} on \`${session.repo}@${session.branch}\` (model: \`${session.model}\`), promptChars=${finalPrompt.length}`,
      normalized,
      directives,
      finalPrompt,
      session,
    };
  }

  const abortController = new AbortController();
  activeTurnAbort = abortController;
  try {
    const turnResult = await runTurnFn({
      apiKey: keyInfo.apiKey,
      session,
      promptText: finalPrompt,
      onStatusUpdate,
      signal: abortController.signal,
    });
    return {
      ...turnResult,
      normalized,
      directives,
      finalPrompt,
      session,
    };
  } catch (err) {
    return {
      ok: false,
      elapsedMs: Date.now() - startedAt,
      reply: `[Cursor Cloud Bridge] ${oneLine(err.message, 400)}`,
      normalized,
      directives,
      finalPrompt,
      session,
    };
  } finally {
    if (activeTurnAbort === abortController) {
      activeTurnAbort = null;
    }
  }
}

async function handleIncomingMessage(networkBin, msg) {
  if (!msg.from) {
    log("WARN", `[${NODE_NAME}] ignoring message without sender (id=${msg.id || "none"})`);
    return;
  }
  if (isSelfSender(msg.from, NODE_NAME)) {
    log("WARN", `[${NODE_NAME}] ignoring self-sent message (id=${msg.id || "none"})`);
    return;
  }

  const bodyBytes = Buffer.byteLength(msg.body || "", "utf8");
  log("INFO", `[${NODE_NAME}] received message id=${msg.id || "none"} from=${msg.from} bytes=${bodyBytes}`);

  await setDoing(networkBin, NODE_NAME, `Handling message from ${msg.from}`);

  let result;
  try {
    result = await processUserMessage({
      fromAddr: msg.from,
      rawBody: msg.body,
      dryRun: false,
      onStatusUpdate: (statusText) => setDoing(networkBin, NODE_NAME, statusText),
    });
    if (result.normalized?.unwrapped) {
      log(
        "INFO",
        `[${NODE_NAME}] unwrapped T3 Code envelope (${result.normalized.originalLen} -> ${result.normalized.userMessage.length} user chars)`
      );
    }
  } catch (err) {
    result = {
      ok: false,
      elapsedMs: 0,
      reply: `[Cursor Cloud Bridge] Unexpected error: ${oneLine(err.message, 300)}`,
    };
  }

  try {
    const receipt = await sendReasonReply(networkBin, {
      fromSlug: NODE_NAME,
      toAddr: msg.from,
      replyToId: msg.id,
      body: result.reply,
    });
    const replyBytes = Buffer.byteLength(result.reply || "", "utf8");
    log(
      result.ok ? "INFO" : "WARN",
      `[${NODE_NAME}] replied to=${msg.from} reply_to=${msg.id || "none"} ok=${result.ok} elapsedMs=${result.elapsedMs} replyBytes=${replyBytes} receipt="${oneLine(receipt, 120)}"`
    );
  } catch (err) {
    log("ERROR", `[${NODE_NAME}] failed to send reply to=${msg.from} reply_to=${msg.id || "none"}: ${oneLine(err.message)}`);
  } finally {
    const idleDoing = await getCurrentIdleDoingText();
    await setDoing(networkBin, NODE_NAME, idleDoing);
  }
}

async function runListenLoop(networkBin) {
  let backoffMs = 1_000;
  let doingApplied = false;

  const initialDoing = await getCurrentIdleDoingText();
  log("INFO", `[${NODE_NAME}] worker starting (doing="${initialDoing}")`);

  while (!shuttingDown) {
    let doingTimer = null;
    try {
      const res = await runProcess(
        networkBin,
        ["listen", "--as", NODE_NAME, "--wait", String(LISTEN_WAIT_SECS)],
        {
          onSpawn: (child) => {
            currentListenChild = child;
            if (!doingApplied) {
              doingTimer = setTimeout(async () => {
                if (shuttingDown || child.exitCode !== null) return;
                const online = await isSessionOnline(networkBin, NODE_NAME);
                if (online && !shuttingDown) {
                  const idleDoing = await getCurrentIdleDoingText();
                  await setDoing(networkBin, NODE_NAME, idleDoing);
                  doingApplied = true;
                  log("INFO", `[${NODE_NAME}] online and listening (doing="${idleDoing}")`);
                }
              }, 600);
              doingTimer.unref();
            }
          },
        }
      );
      currentListenChild = null;
      if (doingTimer) clearTimeout(doingTimer);

      if (shuttingDown) break;

      if (res.code !== 0) {
        doingApplied = false;
        const detail = oneLine(res.stderr || res.stdout || `exit code ${res.code}`);
        log("WARN", `[${NODE_NAME}] listen exited with code=${res.code} (${detail}); retrying in ${backoffMs}ms`);
        await sleep(backoffMs);
        backoffMs = Math.min(30_000, backoffMs * 2);
        continue;
      }

      backoffMs = 1_000;
      const messages = parseListenMessages(res.stdout);
      if (messages.length === 0) {
        if (!doingApplied) {
          const idleDoing = await getCurrentIdleDoingText();
          await setDoing(networkBin, NODE_NAME, idleDoing);
          doingApplied = true;
        }
        continue;
      }

      for (const msg of messages) {
        if (shuttingDown) break;
        await handleIncomingMessage(networkBin, msg);
      }
    } catch (err) {
      currentListenChild = null;
      if (doingTimer) clearTimeout(doingTimer);
      if (shuttingDown) break;
      doingApplied = false;
      log("ERROR", `[${NODE_NAME}] listen loop error: ${oneLine(err.message)}; retrying in ${backoffMs}ms`);
      await sleep(backoffMs);
      backoffMs = Math.min(30_000, backoffMs * 2);
    }
  }

  log("INFO", `[${NODE_NAME}] worker stopped`);
}

async function runDryRunSelfTest() {
  const checks = [];
  const assert = (name, cond, detail = "") => {
    checks.push({ name, ok: Boolean(cond), detail });
    const tag = cond ? "PASS" : "FAIL";
    process.stdout.write(`[${tag}] ${name}${detail ? ` — ${detail}` : ""}\n`);
  };

  const defaults = getDefaultConfig();
  const keyInfo = await loadCursorApiKey();
  const networkBin = resolveNetworkBin();
  const currentDoing = resolveIdleDoingText(Boolean(keyInfo.apiKey));

  process.stdout.write("=== cursor-cloud-bridge --dry-run ===\n");
  process.stdout.write(
    `Config: node=${NODE_NAME}, doing="${currentDoing}", baseUrl=${BASE_URL}, defaultRepo=${defaults.repo}, defaultBranch=${defaults.branch}, defaultModel=${defaults.model}, networkBin=${networkBin}, apiKey=${keyInfo.apiKey ? `present (${keyInfo.source})` : `missing (expected env CURSOR_API_KEY or ${DEFAULT_DPAPI_KEY_FILE})`}\n`
  );

  // 1. Repo normalization checks
  const r1 = normalizeRepo("weugit/reason-network");
  assert("repo normalize owner/name", r1.valid && r1.ownerRepo === "weugit/reason-network" && r1.repoUrl === "https://github.com/weugit/reason-network");

  const r2 = normalizeRepo("https://github.com/weugit/cloud-acp.git");
  assert("repo normalize https .git URL", r2.valid && r2.ownerRepo === "weugit/cloud-acp" && r2.repoUrl === "https://github.com/weugit/cloud-acp");

  const r3 = normalizeRepo("git@github.com:weugit/reason-network.git");
  assert("repo normalize ssh URL", r3.valid && r3.ownerRepo === "weugit/reason-network" && r3.repoUrl === "https://github.com/weugit/reason-network");

  const r4 = normalizeRepo("not-a-valid-repo");
  assert("repo reject invalid format", !r4.valid);

  // 2. Plain message + inline directives + code fence safety
  const testSessions = new Map();
  const m1 = await processUserMessage({
    fromAddr: "wz/test-peer@PC",
    rawBody: "repo: https://github.com/weugit/cloud-acp\nbranch: feat/bridge\nmodel: claude-sonnet-4.6\nPlease add unit tests for parser.",
    dryRun: true,
    sessionMap: testSessions,
  });
  assert(
    "inline directives multiline",
    m1.ok &&
      m1.session.repo === "weugit/cloud-acp" &&
      m1.session.branch === "feat/bridge" &&
      m1.session.model === "claude-sonnet-4.6" &&
      m1.directives.promptText === "Please add unit tests for parser.",
    `repo=${m1.session.repo} branch=${m1.session.branch} model=${m1.session.model}`
  );

  const mCode = parseMessageDirectives("Fix type bug\n```ts\nrepo: fake/ignored\nmodel: ignored\n```");
  assert(
    "ignore directives inside code fences",
    !mCode.repoRaw && !mCode.model && mCode.promptText.includes("repo: fake/ignored")
  );

  // 3. 35KB T3 Code handoff envelope unwrapping (both normal prompt and slash command)
  const fillerHistory = Array.from({ length: 60 }, (_, idx) => {
    const role = idx % 2 === 0 ? "user" : "assistant";
    const kind = idx % 3 === 0 ? "command_execution" : role === "user" ? "user_message" : "assistant_message";
    return `[Historical ${role}; ${kind}; id=item_${idx}]\nTurn ${idx}: ${"x".repeat(520)}`;
  }).join("\n\n");
  const t3EnvelopePrompt = [
    "<USER_REQUEST>",
    "<t3_code_instructions>Rules...</t3_code_instructions>",
    "<runtime_info>Windows</runtime_info>",
    "<user_request>",
    "Context handoff from previous thread.",
    fillerHistory,
    "User message:",
    "repo: weugit/reason-network model: grok-4.7 Summarize cursor-cloud-bridge design.",
    "</user_request>",
    "</USER_REQUEST>",
  ].join("\n");
  assert("synthetic T3 envelope > 35KB", t3EnvelopePrompt.length > 35_000, `len=${t3EnvelopePrompt.length}`);

  const mT3 = await processUserMessage({
    fromAddr: "wz/t3-thread-1@PC",
    rawBody: t3EnvelopePrompt,
    dryRun: true,
    sessionMap: testSessions,
  });
  assert(
    "unwrap 35KB T3 envelope + extract directives",
    mT3.ok &&
      mT3.normalized.unwrapped &&
      mT3.session.repo === "weugit/reason-network" &&
      mT3.session.model === "grok-4.7" &&
      mT3.directives.promptText === "Summarize cursor-cloud-bridge design." &&
      mT3.finalPrompt.length < 4_000,
    `finalPromptLen=${mT3.finalPrompt.length}`
  );

  // 4. Control commands inside T3 envelope & plain text: /status, /repo, /model, /new, /archive
  const t3StatusEnvelope = `<t3_code_instructions>Rules</t3_code_instructions>\n<user_request>\nContext handoff\n${fillerHistory}\nUser message:\n/status\n</user_request>`;
  const cmdStatus = await processUserMessage({
    fromAddr: "wz/t3-thread-1@PC",
    rawBody: t3StatusEnvelope,
    dryRun: true,
    sessionMap: testSessions,
  });
  assert(
    "command /status inside T3 envelope",
    cmdStatus.ok && cmdStatus.reply.includes("Cursor Cloud Status") && cmdStatus.reply.includes("weugit/reason-network")
  );

  // Simulate an active agentId to verify follow-up, /repo detach, /model, /new, /archive
  const activeSession = getOrCreateSession(peerSessionKey("wz/t3-thread-1@PC"), testSessions);
  activeSession.agentId = "bc_test_agent_001";
  activeSession.agentRepo = "weugit/reason-network";
  activeSession.agentBranch = "main";

  const mFollow = await processUserMessage({
    fromAddr: "wz/t3-thread-1@PC",
    rawBody: "Follow-up: also update docs",
    dryRun: true,
    sessionMap: testSessions,
  });
  assert("follow-up reuses active agentId", mFollow.ok && mFollow.reply.includes("follow-up agent `bc_test_agent_001`"));

  const cmdModel = await processUserMessage({
    fromAddr: "wz/t3-thread-1@PC",
    rawBody: "/model claude-opus-4.6",
    dryRun: true,
    sessionMap: testSessions,
  });
  assert("command /model updates session", cmdModel.ok && activeSession.model === "claude-opus-4.6");

  const cmdRepo = await processUserMessage({
    fromAddr: "wz/t3-thread-1@PC",
    rawBody: "/repo weugit/cloud-acp dev",
    dryRun: true,
    sessionMap: testSessions,
  });
  assert(
    "command /repo updates repo+branch and detaches stale agentId",
    cmdRepo.ok && activeSession.repo === "weugit/cloud-acp" && activeSession.branch === "dev" && activeSession.agentId === ""
  );

  activeSession.agentId = "bc_test_agent_002";
  const cmdArchive = await processUserMessage({
    fromAddr: "wz/t3-thread-1@PC",
    rawBody: "/archive",
    dryRun: true,
    sessionMap: testSessions,
  });
  assert("command /archive clears agentId in dry-run", cmdArchive.ok && activeSession.agentId === "");

  activeSession.agentId = "bc_test_agent_003";
  const cmdNew = await processUserMessage({
    fromAddr: "wz/t3-thread-1@PC",
    rawBody: "/new",
    dryRun: true,
    sessionMap: testSessions,
  });
  assert("command /new resets active agentId", cmdNew.ok && activeSession.agentId === "");

  activeSession.agentId = "bc_test_agent_004";
  const cmdNewWithPrompt = await processUserMessage({
    fromAddr: "wz/t3-thread-1@PC",
    rawBody: "/new repo: weugit/reason-network Check CI workflow",
    dryRun: true,
    sessionMap: testSessions,
  });
  assert(
    "command /new <prompt> resets agent and runs fresh prompt",
    cmdNewWithPrompt.ok &&
      cmdNewWithPrompt.reply.includes("launch new Cursor Cloud agent") &&
      cmdNewWithPrompt.session.repo === "weugit/reason-network"
  );

  // 5. Secret redaction check (using synthetic dummy string only)
  const dummySecret = "key_synthetic_test_secret_1234567890";
  registerSecret(dummySecret);
  const dummyBasic = Buffer.from(`${dummySecret}:`, "utf8").toString("base64");
  const redacted = redactSecrets(`Authorization: Basic ${dummyBasic} raw=${dummySecret}`);
  runtimeSecrets.delete(dummySecret);
  runtimeSecrets.delete(dummyBasic);
  assert("secret redaction scrubs raw key and Basic auth", !redacted.includes(dummySecret) && !redacted.includes(dummyBasic));

  // 6. Windows DPAPI end-to-end round-trip test (synthetic dummy key -> temp .dpapi -> disk check -> decrypt -> cleanup)
  if (process.platform === "win32") {
    const dpapiDummy = `key_dpapi_dryrun_test_${process.pid}_${Date.now()}_alpha987654321`;
    const dpapiDummyBasic = Buffer.from(`${dpapiDummy}:`, "utf8").toString("base64");
    const dpapiDummyB64 = Buffer.from(dpapiDummy, "utf8").toString("base64");
    const tmpDpapiFile = path.join(os.tmpdir(), `cursor-cloud-bridge-dpapi-test-${process.pid}-${Date.now()}.dpapi`);
    const prevEnvKey = process.env.CURSOR_API_KEY;
    const prevEnvFile = process.env.CURSOR_API_KEY_FILE;

    try {
      await writeDpapiKeyFile(tmpDpapiFile, dpapiDummy);
      const rawDiskContent = fs.readFileSync(tmpDpapiFile, "utf8").trim();
      const diskNoPlaintext =
        rawDiskContent.length > 0 &&
        /^[A-Za-z0-9+/]+={0,2}$/.test(rawDiskContent) &&
        !rawDiskContent.includes(dpapiDummy) &&
        !rawDiskContent.includes(dpapiDummyB64);
      assert(
        "DPAPI temp file contains Base64 ciphertext with zero plaintext",
        diskNoPlaintext,
        `bytes=${Buffer.byteLength(rawDiskContent, "utf8")}`
      );

      const decryptedDirect = await readDpapiKeyFile(tmpDpapiFile, { bypassCache: true });
      assert("DPAPI decrypt restores exact synthetic key", decryptedDirect === dpapiDummy);

      delete process.env.CURSOR_API_KEY;
      process.env.CURSOR_API_KEY_FILE = tmpDpapiFile;
      const loadedViaEnvFile = await loadCursorApiKey({ bypassCache: true });
      assert(
        "loadCursorApiKey auto-decrypts CURSOR_API_KEY_FILE (.dpapi)",
        loadedViaEnvFile.apiKey === dpapiDummy && loadedViaEnvFile.source === `dpapi:${tmpDpapiFile}`,
        `source=${loadedViaEnvFile.source}`
      );

      const envOverrideDummy = "key_env_override_dummy_9876543210";
      const envOverrideBasic = Buffer.from(`${envOverrideDummy}:`, "utf8").toString("base64");
      process.env.CURSOR_API_KEY = envOverrideDummy;
      const loadedViaEnv = await loadCursorApiKey({ bypassCache: true });
      runtimeSecrets.delete(envOverrideDummy);
      runtimeSecrets.delete(envOverrideBasic);
      assert(
        "loadCursorApiKey prioritizes CURSOR_API_KEY over CURSOR_API_KEY_FILE",
        loadedViaEnv.apiKey === envOverrideDummy && loadedViaEnv.source === "env:CURSOR_API_KEY"
      );
    } catch (err) {
      assert("DPAPI end-to-end round-trip", false, oneLine(err.message, 220));
    } finally {
      if (prevEnvKey === undefined) delete process.env.CURSOR_API_KEY;
      else process.env.CURSOR_API_KEY = prevEnvKey;
      if (prevEnvFile === undefined) delete process.env.CURSOR_API_KEY_FILE;
      else process.env.CURSOR_API_KEY_FILE = prevEnvFile;

      dpapiKeyCache.delete(path.resolve(tmpDpapiFile));
      runtimeSecrets.delete(dpapiDummy);
      runtimeSecrets.delete(dpapiDummyBasic);
      try {
        if (fs.existsSync(tmpDpapiFile)) fs.unlinkSync(tmpDpapiFile);
      } catch {
        // Ignore cleanup failure; asserted below.
      }
    }
    assert("DPAPI temp file cleaned up", !fs.existsSync(tmpDpapiFile));
  }

  // 7. /models formatting & /help update checks
  const helpOut = formatHelpText();
  assert("command /help documents /models and lazy setup", helpOut.includes("/models") && helpOut.includes("api-key.dpapi"));

  const modelsFormatted = formatModelsReply({
    modelEntries: [
      { id: "grok-4.7", name: "Grok 4.7" },
      { id: "claude-sonnet-4.6", name: "Claude Sonnet 4.6" },
    ],
    sessionModel: "claude-sonnet-4.6",
    defaultModel: "auto",
    baseUrl: BASE_URL,
  });
  assert(
    "formatModelsReply highlights current session model and default model",
    modelsFormatted.includes("`auto` (Cursor Cloud Auto) — **默认**") &&
      modelsFormatted.includes("`claude-sonnet-4.6` (Claude Sonnet 4.6) — **当前会话**") &&
      modelsFormatted.includes("`grok-4.7` (Grok 4.7)")
  );

  // 8. Artifact link extraction & footer formatting (recordings, screenshots, generic artifacts)
  const inlineStateArtifacts = extractArtifactLinks({
    id: "bc_art_1",
    target: {
      url: "https://cursor.com/agents?selectedBcId=bc_art_1",
      recordings: [{ name: "walkthrough.mp4", url: "https://cdn.cursor.com/a/walkthrough.mp4" }],
      screenshotUrl: "https://cdn.cursor.com/a/final-ui.png",
    },
  });
  const apiArtifactsPayload = extractArtifactLinks({
    artifacts: [
      { id: "art1", name: "walkthrough.mp4", downloadUrl: "https://cdn.cursor.com/a/walkthrough.mp4", mimeType: "video/mp4" },
      { id: "art2", name: "report.html", url: "https://cdn.cursor.com/a/report.html" },
      { id: "bad", name: "ignored.txt", url: "file:///C:/secret.txt" },
    ],
  });
  const mergedArtifacts = mergeArtifactLinks(inlineStateArtifacts, apiArtifactsPayload);
  assert(
    "artifact extraction dedupes URLs, rejects non-HTTP URLs, and classifies kinds",
    mergedArtifacts.length === 3 &&
      mergedArtifacts.some((a) => a.kind === "recording" && a.url === "https://cdn.cursor.com/a/walkthrough.mp4") &&
      mergedArtifacts.some((a) => a.kind === "screenshot" && a.url === "https://cdn.cursor.com/a/final-ui.png") &&
      mergedArtifacts.some((a) => a.kind === "artifact" && a.url === "https://cdn.cursor.com/a/report.html"),
    `count=${mergedArtifacts.length}`
  );

  const footerWithArtifacts = formatAgentFooter({
    agentId: "bc_art_1",
    agentUrl: "https://cursor.com/agents?selectedBcId=bc_art_1",
    repo: "weugit/reason-network",
    repoUrl: "https://github.com/weugit/reason-network",
    branch: "main",
    model: "auto",
    remoteBranch: "cursor/add-artifacts",
    prUrl: "https://github.com/weugit/reason-network/pull/99",
    artifacts: mergedArtifacts,
  });
  assert(
    "formatAgentFooter lists artifact links alongside Agent/Branch/PR URLs",
    footerWithArtifacts.includes("**Artifacts (3)**") &&
      footerWithArtifacts.includes("[Recording] `walkthrough.mp4` (https://cdn.cursor.com/a/walkthrough.mp4)") &&
      footerWithArtifacts.includes("[Screenshot] `final-ui.png` (https://cdn.cursor.com/a/final-ui.png)") &&
      footerWithArtifacts.includes("[Artifact] `report.html` (https://cdn.cursor.com/a/report.html)") &&
      footerWithArtifacts.includes("**Pull Request**: https://github.com/weugit/reason-network/pull/99")
  );

  // 9. Lazy no-key startup branch, single-flight lock, seamless continuation, cancel & timeout
  assert(
    "idle doing text switches based on key availability",
    resolveIdleDoingText(false, "") === DEFAULT_DOING_TEXT_NO_KEY &&
      resolveIdleDoingText(true, "") === DEFAULT_DOING_TEXT &&
      resolveIdleDoingText(false, "Custom Doing") === "Custom Doing"
  );

  const lazySessions = new Map();
  let fakeStoredKey = "";
  let setupInvokeCount = 0;
  const fakeLoadKey = async () =>
    fakeStoredKey
      ? { apiKey: fakeStoredKey, source: `dpapi:${DEFAULT_DPAPI_KEY_FILE}`, error: "" }
      : { apiKey: "", source: "missing", error: "" };

  // Local read-only commands (/help, /status) MUST NOT trigger interactive setup when key is missing
  const noKeyHelp = await processUserMessage({
    fromAddr: "wz/lazy-peer@PC",
    rawBody: "/help",
    dryRun: true,
    sessionMap: lazySessions,
    loadKeyFn: fakeLoadKey,
    setupPromptFn: async () => {
      setupInvokeCount += 1;
      return { status: "cancelled", error: "" };
    },
  });
  const noKeyStatus = await processUserMessage({
    fromAddr: "wz/lazy-peer@PC",
    rawBody: "/status",
    dryRun: true,
    sessionMap: lazySessions,
    loadKeyFn: fakeLoadKey,
    setupPromptFn: async () => {
      setupInvokeCount += 1;
      return { status: "cancelled", error: "" };
    },
  });
  assert(
    "local commands (/help, /status) do not trigger key setup popup when key is missing",
    noKeyHelp.ok && noKeyStatus.ok && setupInvokeCount === 0 && noKeyStatus.reply.includes("未配置")
  );

  // Cancel flow returns graceful Chinese notice
  const cancelRes = await processUserMessage({
    fromAddr: "wz/lazy-peer@PC",
    rawBody: "Fix lint warning",
    dryRun: true,
    sessionMap: lazySessions,
    loadKeyFn: fakeLoadKey,
    setupPromptFn: async () => {
      setupInvokeCount += 1;
      return { status: "cancelled", error: "" };
    },
  });
  assert(
    "cancelled lazy key setup returns graceful reply",
    !cancelRes.ok && setupInvokeCount === 1 && cancelRes.reply.includes("已取消 Cursor API Key 配置，下次发消息会再次引导")
  );

  // Timeout flow returns graceful Chinese notice
  const timeoutRes = await processUserMessage({
    fromAddr: "wz/lazy-peer@PC",
    rawBody: "/models",
    dryRun: true,
    sessionMap: lazySessions,
    loadKeyFn: fakeLoadKey,
    setupTimeoutMs: 180_000,
    setupPromptFn: async () => {
      setupInvokeCount += 1;
      return { status: "timeout", error: "" };
    },
  });
  assert(
    "timed-out lazy key setup on /models returns graceful reply",
    !timeoutRes.ok && setupInvokeCount === 2 && timeoutRes.reply.includes("已取消 Cursor API Key 配置，下次发消息会再次引导")
  );

  // Concurrent requests share single-flight lock and seamlessly continue after simulated save
  setupInvokeCount = 0;
  let capturedPromptText = "";
  const [concurrentPrompt, concurrentModels] = await Promise.all([
    processUserMessage({
      fromAddr: "wz/lazy-peer@PC",
      rawBody: "Run unit tests and summarize failures",
      dryRun: true,
      sessionMap: lazySessions,
      loadKeyFn: fakeLoadKey,
      setupPromptFn: async () => {
        setupInvokeCount += 1;
        await sleep(30);
        fakeStoredKey = "key_synthetic_lazy_saved_1234567890";
        return { status: "saved", error: "" };
      },
      runTurnFn: async ({ apiKey, promptText }) => {
        capturedPromptText = promptText;
        return { ok: true, elapsedMs: 5, reply: `RAN:${Boolean(apiKey)}:${promptText}` };
      },
    }),
    processUserMessage({
      fromAddr: "wz/lazy-peer@PC",
      rawBody: "/models",
      dryRun: true,
      sessionMap: lazySessions,
      loadKeyFn: fakeLoadKey,
      setupPromptFn: async () => {
        setupInvokeCount += 1;
        await sleep(30);
        fakeStoredKey = "key_synthetic_lazy_saved_1234567890";
        return { status: "saved", error: "" };
      },
      fetchModelsFn: async (apiKey) => ({
        status: 200,
        models: apiKey ? ["grok-4.7", "claude-sonnet-4.6"] : [],
        modelEntries: apiKey
          ? [
              { id: "grok-4.7", name: "Grok 4.7" },
              { id: "claude-sonnet-4.6", name: "Claude Sonnet 4.6" },
            ]
          : [],
      }),
    }),
  ]);
  assert(
    "single-flight lock deduplicates concurrent setup popups and seamlessly executes both requests",
    setupInvokeCount === 1 &&
      concurrentPrompt.ok &&
      capturedPromptText === "Run unit tests and summarize failures" &&
      concurrentModels.ok &&
      concurrentModels.reply.includes("`grok-4.7`") &&
      concurrentModels.reply.includes("`auto` (Cursor Cloud Auto) — **当前会话 · 默认**"),
    `setupInvokeCount=${setupInvokeCount}`
  );

  // 10. Validate generated WinForms PowerShell setup script via AST parser (parse-only, zero GUI)
  if (process.platform === "win32") {
    const generatedPs = buildInteractiveKeySetupPsScript({
      targetPath: DEFAULT_DPAPI_KEY_FILE,
      dashboardUrl: CURSOR_DASHBOARD_URL,
      entropy: DPAPI_ENTROPY,
      timeoutMs: 180_000,
    });
    const astCheckCmd = [
      "$ErrorActionPreference = 'Stop'",
      "$ms = New-Object System.IO.MemoryStream",
      "[Console]::OpenStandardInput().CopyTo($ms)",
      "$code = [System.Text.Encoding]::UTF8.GetString($ms.ToArray())",
      "$tokens = $null; $errors = $null",
      "[void][System.Management.Automation.Language.Parser]::ParseInput($code, [ref]$tokens, [ref]$errors)",
      "if ($errors.Count -gt 0) { $errors | ForEach-Object { [Console]::Error.WriteLine($_.Message) }; exit 1 }",
      "[Console]::Out.WriteLine('AST_OK')",
    ].join("; ");
    const astRes = await runProcess(
      resolvePowerShellBin(),
      ["-NoProfile", "-NonInteractive", "-NoLogo", "-ExecutionPolicy", "Bypass", "-Command", astCheckCmd],
      { timeoutMs: 15_000, stdinText: generatedPs }
    );
    assert(
      "WinForms interactive DPAPI setup script passes PowerShell AST validation",
      astRes.code === 0 &&
        astRes.stdout.includes("AST_OK") &&
        generatedPs.includes("UseSystemPasswordChar = $true") &&
        generatedPs.includes("TopMost = $true") &&
        generatedPs.includes(DPAPI_ENTROPY),
      astRes.code === 0 ? "AST_OK" : oneLine(astRes.stderr || astRes.stdout, 180)
    );
  }

  // 11. Models cache normalization, atomic write, /models & key-setup refresh, no-key silence, outer model directive
  const normModels = normalizeModelsForCache({
    modelEntries: [
      { id: "claude-sonnet-4.6", name: "Claude Sonnet 4.6" },
      { id: "auto", name: "Cursor Auto" },
      { id: "claude-sonnet-4.6", name: "Duplicate" },
      { id: "gpt-5.3-codex", name: "GPT-5.3 Codex" },
    ],
  });
  assert(
    "normalizeModelsForCache dedupes and always places auto first",
    normModels.models.length === 3 &&
      normModels.models[0] === "auto" &&
      normModels.models[1] === "claude-sonnet-4.6" &&
      normModels.models[2] === "gpt-5.3-codex" &&
      normModels.modelEntries[0].name === "Cursor Auto",
    `models=${normModels.models.join(",")}`
  );

  const tmpCacheFile = path.join(os.tmpdir(), `cursor-cloud-models-test-${process.pid}-${Date.now()}.json`);
  try {
    const written = writeModelsCacheFile({
      modelEntries: [
        { id: "gpt-5.4", name: "GPT-5.4" },
        { id: "claude-opus-4.6", name: "Claude Opus 4.6" },
      ],
      cacheFile: tmpCacheFile,
    });
    const parsedCache = JSON.parse(fs.readFileSync(tmpCacheFile, "utf8"));
    assert(
      "writeModelsCacheFile writes atomic JSON with auto first",
      written.ok &&
        parsedCache.version === 1 &&
        Array.isArray(parsedCache.models) &&
        parsedCache.models[0].id === "auto" &&
        parsedCache.models[1].id === "gpt-5.4" &&
        parsedCache.models[2].id === "claude-opus-4.6"
    );

    const noKeyRefresh = await refreshModelsCache({ apiKey: "", cacheFile: tmpCacheFile });
    assert("refreshModelsCache is silent no-op when apiKey is missing", !noKeyRefresh.ok && noKeyRefresh.skipped);

    const cacheTestSessions = new Map();
    let cacheKey = "";
    const loadCacheKey = async () =>
      cacheKey ? { apiKey: cacheKey, source: "dpapi:test", error: "" } : { apiKey: "", source: "missing", error: "" };

    // First-use key save via normal prompt refreshes models cache automatically
    let fetchCount = 0;
    const savedPromptRes = await processUserMessage({
      fromAddr: "wz/cache-peer@PC",
      rawBody: "Audit auth flow",
      dryRun: true,
      sessionMap: cacheTestSessions,
      loadKeyFn: loadCacheKey,
      modelsCacheFile: tmpCacheFile,
      setupPromptFn: async () => {
        cacheKey = "key_synthetic_cache_setup_1234567890";
        return { status: "saved", error: "" };
      },
      fetchModelsFn: async () => {
        fetchCount += 1;
        return {
          status: 200,
          models: ["claude-sonnet-4.6", "grok-4.7"],
          modelEntries: [
            { id: "claude-sonnet-4.6", name: "Claude Sonnet 4.6" },
            { id: "grok-4.7", name: "Grok 4.7" },
          ],
        };
      },
      runTurnFn: async () => ({ ok: true, elapsedMs: 1, reply: "OK" }),
    });
    const afterSetupCache = JSON.parse(fs.readFileSync(tmpCacheFile, "utf8"));
    assert(
      "first-use key save automatically refreshes models cache",
      savedPromptRes.ok &&
        fetchCount === 1 &&
        afterSetupCache.models[0].id === "auto" &&
        afterSetupCache.models[1].id === "claude-sonnet-4.6" &&
        afterSetupCache.models[2].id === "grok-4.7"
    );

    // /models updates models cache file
    const modelsCmdRes = await processUserMessage({
      fromAddr: "wz/cache-peer@PC",
      rawBody: "/models",
      dryRun: true,
      sessionMap: cacheTestSessions,
      loadKeyFn: loadCacheKey,
      modelsCacheFile: tmpCacheFile,
      fetchModelsFn: async () => ({
        status: 200,
        models: ["o3-pro", "claude-opus-4.6"],
        modelEntries: [
          { id: "o3-pro", name: "o3 Pro" },
          { id: "claude-opus-4.6", name: "Claude Opus 4.6" },
        ],
      }),
    });
    const afterModelsCmdCache = JSON.parse(fs.readFileSync(tmpCacheFile, "utf8"));
    assert(
      "/models command updates models cache file with auto first",
      modelsCmdRes.ok &&
        afterModelsCmdCache.models[0].id === "auto" &&
        afterModelsCmdCache.models[1].id === "o3-pro" &&
        afterModelsCmdCache.models[2].id === "claude-opus-4.6"
    );
  } finally {
    try {
      if (fs.existsSync(tmpCacheFile)) fs.unlinkSync(tmpCacheFile);
    } catch {
      // Ignore cleanup failure; asserted below.
    }
  }
  assert("models cache temp file cleaned up", !fs.existsSync(tmpCacheFile));

  const outerModelEnvelope = normalizeIncomingPrompt(
    "model: claude-sonnet-4.6\n<t3_code_instructions>Rules</t3_code_instructions>\n<user_request>\nFix typo\n</user_request>"
  );
  assert(
    "normalizeIncomingPrompt preserves leading model directive before T3 envelope",
    outerModelEnvelope.unwrapped && outerModelEnvelope.userMessage === "model: claude-sonnet-4.6\nFix typo"
  );

  const failed = checks.filter((c) => !c.ok);
  process.stdout.write(`\nSummary: ${checks.length - failed.length}/${checks.length} checks passed.\n`);
  process.exit(failed.length === 0 ? 0 : 1);
}

function getCliArgValue(flag) {
  const argv = process.argv.slice(2);
  for (let i = 0; i < argv.length; i += 1) {
    const arg = argv[i];
    if (arg === flag) {
      return { present: true, value: i + 1 < argv.length ? argv[i + 1] : "" };
    }
    if (arg.startsWith(`${flag}=`)) {
      return { present: true, value: arg.slice(flag.length + 1) };
    }
  }
  return { present: false, value: "" };
}

function readStdinUtf8() {
  return new Promise((resolve, reject) => {
    const chunks = [];
    process.stdin.on("data", (chunk) => chunks.push(Buffer.isBuffer(chunk) ? chunk : Buffer.from(String(chunk), "utf8")));
    process.stdin.on("error", reject);
    process.stdin.on("end", () => resolve(Buffer.concat(chunks).toString("utf8")));
  });
}

async function runSetKeyFile(sourcePathArg) {
  const rawPath = String(sourcePathArg || "").trim();
  if (!rawPath) {
    process.stderr.write("ERROR: Missing path argument. Usage: cursor-cloud-bridge.mjs --set-key-file <path>\n");
    process.exit(1);
  }
  const resolvedSource = path.resolve(rawPath);
  if (!fs.existsSync(resolvedSource)) {
    process.stderr.write(`ERROR: Source key file not found: ${resolvedSource}\n`);
    process.exit(1);
  }
  try {
    const rawContent = fs.readFileSync(resolvedSource, "utf8");
    const result = await writeDpapiKeyFile(DEFAULT_DPAPI_KEY_FILE, rawContent);
    process.stdout.write(`OK: Saved DPAPI-encrypted Cursor API key to ${result.filePath}\n`);
    process.exit(0);
  } catch (err) {
    process.stderr.write(`ERROR: Failed to save DPAPI-encrypted key: ${oneLine(err.message, 240)}\n`);
    process.exit(1);
  }
}

async function runSetKeyStdin() {
  try {
    const rawContent = await readStdinUtf8();
    const result = await writeDpapiKeyFile(DEFAULT_DPAPI_KEY_FILE, rawContent);
    process.stdout.write(`OK: Saved DPAPI-encrypted Cursor API key to ${result.filePath}\n`);
    process.exit(0);
  } catch (err) {
    process.stderr.write(`ERROR: Failed to save DPAPI-encrypted key from stdin: ${oneLine(err.message, 240)}\n`);
    process.exit(1);
  }
}

async function runKeyStatusCheck() {
  const keyInfo = await loadCursorApiKey({ bypassCache: true });
  if (keyInfo.apiKey) {
    process.stdout.write(`KEY OK: ${keyInfo.source}\n`);
    process.exit(0);
  }
  const errNote = keyInfo.error ? ` (error: ${keyInfo.error})` : "";
  process.stdout.write(`KEY MISSING${errNote}\n`);
  process.exit(1);
}

async function runHealthCheck() {
  const keyInfo = await loadCursorApiKey({ bypassCache: true });
  if (!keyInfo.apiKey) {
    const errNote = keyInfo.error ? ` [dpapi error: ${keyInfo.error}]` : "";
    process.stdout.write(
      `HEALTH FAIL: CURSOR_API_KEY missing (checked env CURSOR_API_KEY, CURSOR_API_KEY_FILE, ${DEFAULT_DPAPI_KEY_FILE}, ${DEFAULT_LEGACY_KEY_FILE}, ${CLOUD_ACP_CREDS_FILE})${errNote}\n`
    );
    process.exit(1);
  }
  try {
    const { status, models, modelEntries } = await fetchAvailableModels(keyInfo.apiKey);
    writeModelsCacheFile({ models, modelEntries, cacheFile: MODELS_CACHE_FILE, baseUrl: BASE_URL });
    process.stdout.write(
      `HEALTH OK: GET ${BASE_URL}/v1/models -> HTTP ${status} (keySource=${keyInfo.source}, models=${models.length})\n`
    );
    process.exit(0);
  } catch (err) {
    process.stdout.write(`HEALTH FAIL: ${oneLine(err.message, 260)}\n`);
    process.exit(1);
  }
}

function shutdown(signalName) {
  if (shuttingDown) return;
  shuttingDown = true;
  log("INFO", `Received ${signalName}; shutting down cursor-cloud-bridge...`);
  if (activeTurnAbort) {
    try {
      activeTurnAbort.abort(new Error("Bridge shutting down"));
    } catch {
      // Ignore.
    }
  }
  if (currentListenChild) {
    killProcessTree(currentListenChild);
  }
  for (const child of activeChildren) {
    killProcessTree(child);
  }
  releasePidLock();
  process.exit(0);
}

async function main() {
  const setKeyFileArg = getCliArgValue("--set-key-file");
  if (setKeyFileArg.present) {
    await runSetKeyFile(setKeyFileArg.value);
    return;
  }
  if (process.argv.includes("--set-key-stdin")) {
    await runSetKeyStdin();
    return;
  }
  if (process.argv.includes("--key-status")) {
    await runKeyStatusCheck();
    return;
  }
  if (process.argv.includes("--dry-run")) {
    await runDryRunSelfTest();
    return;
  }
  if (process.argv.includes("--health")) {
    await runHealthCheck();
    return;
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

  rotateLogIfNeeded();
  if (!acquirePidLock()) {
    process.exit(0);
  }

  loadSessionsFromDisk();

  const networkBin = resolveNetworkBin();
  const defaults = getDefaultConfig();
  const keyInfo = await loadCursorApiKey();
  const initialDoing = resolveIdleDoingText(Boolean(keyInfo.apiKey));

  log(
    "INFO",
    `Starting cursor-cloud-bridge (node="${NODE_NAME}", doing="${initialDoing}", baseUrl="${BASE_URL}", defaultRepo="${defaults.repo}", defaultBranch="${defaults.branch}", defaultModel="${defaults.model}", networkBin="${networkBin}", keyStatus="${keyInfo.apiKey ? keyInfo.source : "missing"}", listenWait=${LISTEN_WAIT_SECS}s, pollMs=${POLL_INTERVAL_MS}ms, timeoutMs=${TURN_TIMEOUT_MS}ms)`
  );

  if (!keyInfo.apiKey) {
    log(
      "INFO",
      `CURSOR_API_KEY is not configured yet (expected env CURSOR_API_KEY, CURSOR_API_KEY_FILE, or ${DEFAULT_DPAPI_KEY_FILE}). Bridge will stay online and trigger interactive DPAPI setup on the first real message or /models.`
    );
  } else {
    void refreshModelsCache({
      apiKey: keyInfo.apiKey,
      cacheFile: MODELS_CACHE_FILE,
      baseUrl: BASE_URL,
      reason: "startup",
    });
  }

  await runListenLoop(networkBin);
}

main().catch((err) => {
  log("ERROR", `Bridge startup failed: ${oneLine(err && err.stack ? err.stack : String(err), 500)}`);
  releasePidLock();
  process.exit(1);
});

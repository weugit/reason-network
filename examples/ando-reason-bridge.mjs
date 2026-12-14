#!/usr/bin/env node
/**
 * Zero-dependency local bridge exposing Ando workspace agents as online Reason Network sessions
 * so teammates and ACP hosts (such as T3 Code's Reason Network dropdown) can message them directly
 * with UTF-8 support, realtime WebSocket reply delivery (+ active-turn-only MCP polling fallback),
 * and `--reply-to` threading.
 *
 * How it works (Direction B: Reason Network -> Ando):
 *   1. Loads saved Ando agent credentials from `~/.config/ando/agents/<agent_membership_id>.json`
 *      (never logs or prints `api_key`, tokens, or realtime tickets).
 *   2. Ensures membership in the shared routing channel (default `#bot群聊`, joining via
 *      `join_conversation` if needed) so human teammates can follow conversations live in Ando.
 *   3. Discovers workspace agents via Ando MCP (`list_workspace_members`, excluding this bridge's
 *      own `agent_membership_id`; by default bridges all `managed_agent`s such as `ando-an-*`
 *      plus ChatGPT/OpenAI/Dot `connected_agent`s while excluding `grokbot` connected agents).
 *   4. Normalizes each target into a Reason Network session slug (`ando-<slug>`), and runs a
 *      supervised `reason-network listen --as ando-<slug> --wait <secs>` loop with exponential
 *      backoff, clean child environment, `cwd = ~`, and descriptive `doing` status.
 *   5. Maintains one shared Ando Realtime WebSocket (`wss://realtime.ando.so/link?...` via
 *      `POST https://api.ando.so/v1/realtime/connections`, Node 22+ built-in `WebSocket`) with
 *      ordered acknowledgements, cursor persistence, and automatic reconnect.
 *   6. On an incoming Reason Network message:
 *      - Posts the prompt into the routing channel (`#bot群聊`) with an explicit Ando mention
 *        (`<!workspace_membership:ID|Display Name>`) via `send_message` (or `reply_to_message`
 *        in the same thread for multi-turn conversations, respecting Ando's 40,000-char limit),
 *        or via `send_direct_message` when `ANDO_BRIDGE_ROUTE_MODE=dm`.
 *      - Waits for the target Ando agent's reply via Realtime WebSocket + active-turn-only MCP
 *        polling fallback (0 polling when idle!), strictly filtering by target `agent_membership_id`,
 *        conversation, thread root, and post-send timestamp so bridge/other-bot messages are never
 *        mis-delivered, fetching full text via `get_message` when truncated.
 *      - Sends the reply back to `from` via UTF-8 stdin pipe:
 *        `reason-network send <from> --from ando-<slug> --reply-to <id> -`
 *        with 60 KiB UTF-8-safe truncation and readable error fallback.
 *
 * Direction A (Ando -> Reason Network inbound forwarding) is OFF by default for safety.
 *
 * Environment overrides (optional; defaults work out of the box):
 *   ANDO_BRIDGE_CREDENTIALS_FILE    Explicit path to Ando agent credential JSON file
 *   ANDO_BRIDGE_CREDENTIALS_DIR     Directory containing Ando agent JSON files (default: ~/.config/ando/agents)
 *   ANDO_BRIDGE_AGENT_ID            Select a specific agent_membership_id when multiple credential files exist
 *   ANDO_BRIDGE_MCP_URL             Override Ando MCP URL (default: from credential file or https://mcp.ando.so/mcp)
 *   ANDO_BRIDGE_API_BASE            Override Ando REST API base URL (default: https://api.ando.so)
 *   ANDO_BRIDGE_NETWORK_BIN         Path to `reason-network` executable
 *   ANDO_BRIDGE_ROUTE_MODE          `channel` (default, routes via shared channel with @mention) or `dm`
 *   ANDO_BRIDGE_CHANNEL_NAME        Routing channel name (default: `bot群聊`, matched first by name)
 *   ANDO_BRIDGE_CHANNEL_ID          Explicit routing channel conversation_id override (default fallback: `5bec3aec-bfa0-40d0-9768-a677ab30f1e0`)
 *   ANDO_BRIDGE_THREAD_TTL_MS       Multi-turn peer thread reuse TTL in ms (default: 21600000 = 6h)
 *   ANDO_BRIDGE_UNWRAP_T3_ENVELOPE  Unwrap T3 Code ACP XML prompt envelopes & condense giant handoffs (default: `1`)
 *   ANDO_BRIDGE_MAX_HANDOFF_CHARS   Max chars of condensed T3 Code handoff context appended below user message (default: 3000)
 *   ANDO_BRIDGE_LISTEN_WAIT_SECS    Seconds per `listen` call (default: 300)
 *   ANDO_BRIDGE_REPLY_TIMEOUT_MS    Max wait for Ando agent reply in ms (default: 180000)
 *   ANDO_BRIDGE_POLL_MS             Active-turn fallback poll interval in ms (default: 2500; 0 polling when idle)
 *   ANDO_BRIDGE_REFRESH_SECS        Re-discover Ando agents interval in seconds (default: 300, 0 disables)
 *   ANDO_BRIDGE_ONLY                Optional comma-separated agent names, handles, slugs, or membership IDs to bridge
 *   ANDO_BRIDGE_INCLUDE_CONNECTED   Set to `1` to bridge all connected agents including grokbot (default: `0`, managed + ChatGPT/Dot only)
 *   ANDO_BRIDGE_ENABLE_REALTIME     Set to `0` to disable Realtime WebSocket and use active-turn polling only (default: `1`)
 *   ANDO_BRIDGE_DM_THREADS          Set to `1` to reply in Ando DM threads when `ANDO_BRIDGE_ROUTE_MODE=dm` (default: `0`)
 *   ANDO_BRIDGE_ENABLE_INBOUND      Direction A toggle: set to `1` to enable inbound Ando -> Reason forwarding (default: `0`, disabled)
 *   ANDO_BRIDGE_INBOUND_TARGET      Target Reason Network peer when Direction A is explicitly enabled (default: empty)
 *   ANDO_BRIDGE_LOG_FILE            Log file path (default: ~/.reason/acp/ando-reason-bridge.log)
 *   ANDO_BRIDGE_PID_FILE            PID lock file path (default: ~/.reason/acp/ando-reason-bridge.pid)
 *   ANDO_BRIDGE_CURSOR_FILE         Realtime cursor file path (default: ~/.reason/acp/ando-realtime.cursor)
 */

import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import crypto from "node:crypto";
import { spawn } from "node:child_process";

const ACP_DIR = path.join(os.homedir(), ".reason", "acp");
const DEFAULT_CRED_DIR = path.join(os.homedir(), ".config", "ando", "agents");
const DEFAULT_LOG_FILE = path.join(ACP_DIR, "ando-reason-bridge.log");
const DEFAULT_PID_FILE = path.join(ACP_DIR, "ando-reason-bridge.pid");
const DEFAULT_CURSOR_FILE = path.join(ACP_DIR, "ando-realtime.cursor");

const DEFAULT_CHANNEL_NAME = "bot群聊";
const DEFAULT_CHANNEL_ID = "5bec3aec-bfa0-40d0-9768-a677ab30f1e0";

const LISTEN_WAIT_SECS = clampInt(process.env.ANDO_BRIDGE_LISTEN_WAIT_SECS, 300, 15, 600);
const REPLY_TIMEOUT_MS = clampInt(process.env.ANDO_BRIDGE_REPLY_TIMEOUT_MS, 180_000, 10_000, 600_000);
const ACTIVE_POLL_MS = clampInt(process.env.ANDO_BRIDGE_POLL_MS, 2_500, 1_000, 15_000);
const REFRESH_SECS = clampInt(process.env.ANDO_BRIDGE_REFRESH_SECS, 300, 0, 86_400);
const PEER_THREAD_TTL_MS = clampInt(process.env.ANDO_BRIDGE_THREAD_TTL_MS, 6 * 60 * 60 * 1000, 60_000, 7 * 24 * 60 * 60 * 1000);
const UNWRAP_T3_ENVELOPE = !/^(0|false|no)$/i.test(String(process.env.ANDO_BRIDGE_UNWRAP_T3_ENVELOPE ?? "1").trim());
const MAX_HANDOFF_CHARS = clampInt(process.env.ANDO_BRIDGE_MAX_HANDOFF_CHARS, 3_000, 0, 20_000);
const HTTP_TIMEOUT_MS = 30_000;
const SEND_TIMEOUT_MS = 30_000;
const HOOK_TIMEOUT_MS = 10_000;

// Default: bridge all managed_agent targets (ando-an-*) plus ChatGPT/OpenAI/Dot connected_agents
// (excluding grokbot connected agents); opt-in all connected agents via ANDO_BRIDGE_INCLUDE_CONNECTED=1.
const INCLUDE_CONNECTED = /^(1|true|yes)$/i.test(String(process.env.ANDO_BRIDGE_INCLUDE_CONNECTED ?? "0").trim());
const ALLOWED_CONNECTED_AGENT_RE = /(?:^|[^a-z0-9])(?:chatgpt|openai|dot)(?:$|[^a-z0-9])/i;
const ENABLE_REALTIME = !/^(0|false|no)$/i.test(String(process.env.ANDO_BRIDGE_ENABLE_REALTIME ?? "1").trim());
const DM_THREADS = /^(1|true|yes)$/i.test(String(process.env.ANDO_BRIDGE_DM_THREADS ?? "0").trim());

// Default: route agent conversations through public channel `#bot群聊` so human teammates can observe live.
const ROUTE_MODE = String(process.env.ANDO_BRIDGE_ROUTE_MODE || "channel").trim().toLowerCase();
const CHANNEL_ID_OVERRIDE = (process.env.ANDO_BRIDGE_CHANNEL_ID || "").trim();
const CHANNEL_NAME_OVERRIDE = (process.env.ANDO_BRIDGE_CHANNEL_NAME || "").trim();

// Direction A (Ando -> Reason Network inbound) is OFF by default for safety.
const ENABLE_INBOUND = /^(1|true|yes)$/i.test(String(process.env.ANDO_BRIDGE_ENABLE_INBOUND ?? "0").trim());
const INBOUND_TARGET = (process.env.ANDO_BRIDGE_INBOUND_TARGET || "").trim();

const MAX_LOG_BYTES = 5 * 1024 * 1024;
const MAX_ANDO_CHARS = 39_500; // Safe headroom under Ando's 40,000-character message limit
const MAX_REPLY_BYTES = 60 * 1024; // Safe headroom under Reason Network's 64 KiB limit
const MAX_THREAD_MAP_ENTRIES = 1_000;
const MAX_DEDUP_EVENT_IDS = 2_000;

const LOG_FILE = (process.env.ANDO_BRIDGE_LOG_FILE || "").trim() || DEFAULT_LOG_FILE;
const PID_FILE = (process.env.ANDO_BRIDGE_PID_FILE || "").trim() || DEFAULT_PID_FILE;
const CURSOR_FILE = (process.env.ANDO_BRIDGE_CURSOR_FILE || "").trim() || DEFAULT_CURSOR_FILE;
const API_BASE = ((process.env.ANDO_BRIDGE_API_BASE || "").trim() || "https://api.ando.so").replace(/\/+$/, "");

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
  "ANDO_API_KEY",
]);

const activeChildren = new Set();
const workers = new Map();
const pendingTurns = new Set();
const agentDmCache = new Map(); // agentMembershipId -> conversationId
const threadMap = new Map(); // reasonMsgId -> { conversationId, andoMessageId, threadRootId, targetMembershipId }
const peerThreadMap = new Map(); // `${slug}::${peer}` -> { conversationId, threadRootId, updatedAtMs }
const deliveredAndoMessageIds = new Set();
const seenRealtimeEventIds = new Set();
const runtimeSecrets = new Set();

let shuttingDown = false;
let pidLockOwned = false;
let activeWs = null;
let wsConnected = false;

function clampInt(raw, fallback, min, max) {
  const n = Number.parseInt(String(raw ?? ""), 10);
  if (!Number.isFinite(n)) return fallback;
  return Math.min(max, Math.max(min, n));
}

function registerSecret(secret) {
  const s = String(secret || "").trim();
  if (s.length >= 8) {
    runtimeSecrets.add(s);
  }
}

function redactSecrets(text) {
  let s = String(text ?? "");
  for (const secret of runtimeSecrets) {
    if (secret && s.includes(secret)) {
      s = s.split(secret).join("[REDACTED_SECRET]");
    }
  }
  s = s.replace(/\bBearer\s+[A-Za-z0-9._~+/=-]{8,}/gi, "Bearer [REDACTED]");
  s = s.replace(/\beyJ[A-Za-z0-9_-]{10,}\.[A-Za-z0-9_-]{10,}\.[A-Za-z0-9_-]{10,}\b/g, "[REDACTED_JWT]");
  s = s.replace(/\brn1-[A-Za-z0-9_-]{8,}\b/g, "rn1-[REDACTED]");
  s = s.replace(/\brtconn_v1_[A-Za-z0-9._-]{12,}/g, "rtconn_v1_[REDACTED]");
  s = s.replace(/([?&](?:ticket|token|key|secret|sig|auth)=)[^&\s"'<>]+/gi, "$1[REDACTED]");
  s = s.replace(/\b(?:sk|rk|pk|api|tok|whsec)[-_][A-Za-z0-9_-]{12,}\b/gi, "[REDACTED_KEY]");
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
        log("INFO", `Another ando-reason-bridge instance is already running (PID ${existingPid}); exiting.`);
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
  const override = (process.env.ANDO_BRIDGE_NETWORK_BIN || process.env.RN_WAKEUP_BIN || "").trim();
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

function loadAndoCredentials() {
  const explicitFile = (process.env.ANDO_BRIDGE_CREDENTIALS_FILE || "").trim();
  const credDir = (process.env.ANDO_BRIDGE_CREDENTIALS_DIR || "").trim() || DEFAULT_CRED_DIR;
  const preferredId = (process.env.ANDO_BRIDGE_AGENT_ID || "").trim();

  let selectedPath = "";
  if (explicitFile) {
    if (!fs.existsSync(explicitFile)) {
      throw new Error(`Ando credentials file not found: ${explicitFile}`);
    }
    selectedPath = explicitFile;
  } else {
    if (!fs.existsSync(credDir)) {
      throw new Error(`Ando credentials directory not found: ${credDir}`);
    }
    const entries = fs
      .readdirSync(credDir)
      .filter((name) => name.endsWith(".json") && !name.startsWith("."))
      .map((name) => {
        const fullPath = path.join(credDir, name);
        let mtimeMs = 0;
        try {
          mtimeMs = fs.statSync(fullPath).mtimeMs;
        } catch {
          mtimeMs = 0;
        }
        return { name, fullPath, mtimeMs };
      })
      .sort((a, b) => b.mtimeMs - a.mtimeMs);

    if (entries.length === 0) {
      throw new Error(`No Ando agent credential JSON files found in ${credDir}`);
    }

    if (preferredId) {
      const exact = entries.find((e) => e.name === `${preferredId}.json`);
      if (exact) {
        selectedPath = exact.fullPath;
      } else {
        for (const e of entries) {
          try {
            const parsed = JSON.parse(fs.readFileSync(e.fullPath, "utf8"));
            if (String(parsed.agent_membership_id || "").trim() === preferredId) {
              selectedPath = e.fullPath;
              break;
            }
          } catch {
            // Skip unreadable file.
          }
        }
      }
      if (!selectedPath) {
        throw new Error(`Ando credential for agent_membership_id=${preferredId} not found in ${credDir}`);
      }
    } else {
      for (const e of entries) {
        try {
          const parsed = JSON.parse(fs.readFileSync(e.fullPath, "utf8"));
          if (parsed && typeof parsed.api_key === "string" && parsed.api_key.trim() && parsed.agent_membership_id) {
            selectedPath = e.fullPath;
            break;
          }
        } catch {
          // Skip invalid JSON files.
        }
      }
      if (!selectedPath) {
        throw new Error(`No valid Ando agent credential file (with api_key and agent_membership_id) found in ${credDir}`);
      }
    }
  }

  const raw = JSON.parse(fs.readFileSync(selectedPath, "utf8"));
  const apiKey = String(raw.api_key || "").trim();
  const agentMembershipId = String(raw.agent_membership_id || "").trim();
  const workspaceId = String(raw.workspace_id || "").trim();
  const workspaceName = String(raw.workspace_name || "").trim();
  const displayName = String(raw.display_name || "Reason Network Bridge").trim();
  const mcpUrl = (process.env.ANDO_BRIDGE_MCP_URL || "").trim() || String(raw.mcp_url || "").trim() || "https://mcp.ando.so/mcp";

  if (!apiKey || !agentMembershipId) {
    throw new Error(`Credential file ${selectedPath} is missing api_key or agent_membership_id`);
  }

  registerSecret(apiKey);
  return {
    path: selectedPath,
    apiKey,
    agentMembershipId,
    workspaceId,
    workspaceName,
    displayName,
    mcpUrl,
  };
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

function sleep(ms) {
  return new Promise((resolve) => {
    const t = setTimeout(resolve, ms);
    t.unref();
  });
}

function asciiSlug(raw) {
  return String(raw || "")
    .normalize("NFKD")
    .replace(/[\u0300-\u036f]/g, "")
    .toLowerCase()
    .replace(/[^a-z0-9]+/g, "-")
    .replace(/^-+|-+$/g, "");
}

function slugifyAndoTarget(name, handle = "", fallbackId = "") {
  let core = asciiSlug(name);
  if (!core) {
    core = asciiSlug(handle);
  }
  if (!core) {
    core = String(fallbackId || "")
      .toLowerCase()
      .replace(/[^a-z0-9]+/g, "")
      .slice(0, 8);
  }
  if (!core) {
    core = "agent";
  }
  if (core.startsWith("ando-")) {
    core = core.slice(5);
  }
  const full = `ando-${core}`.slice(0, 44).replace(/-+$/g, "");
  return full || "ando-agent";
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
  while (end > 0 && (buf[end] & 0xc0) === 0x80) {
    end -= 1;
  }
  return buf.subarray(0, end).toString("utf8") + suffix;
}

function truncateAndoMessage(text) {
  const s = String(text || "").trim();
  if (s.length <= MAX_ANDO_CHARS) return s;
  const suffix = "\n\n[Message truncated to fit Ando 40,000-character message limit.]";
  return `${s.slice(0, Math.max(0, MAX_ANDO_CHARS - suffix.length))}${suffix}`;
}

function parseTimestampMs(ts) {
  if (typeof ts === "number" && Number.isFinite(ts)) {
    return ts > 1e12 ? ts : ts * 1000;
  }
  if (typeof ts === "string" && ts.trim()) {
    const asNum = Number(ts);
    if (Number.isFinite(asNum) && asNum > 1e9) {
      return asNum > 1e12 ? asNum : asNum * 1000;
    }
    const parsed = Date.parse(ts);
    if (Number.isFinite(parsed)) return parsed;
  }
  return 0;
}

function rememberThreadMapping(reasonMsgId, mapping) {
  if (!reasonMsgId || !mapping || !mapping.conversationId) return;
  if (threadMap.size >= MAX_THREAD_MAP_ENTRIES) {
    const oldestKey = threadMap.keys().next().value;
    if (oldestKey) threadMap.delete(oldestKey);
  }
  threadMap.set(reasonMsgId, mapping);
}

function peerThreadKey(slug, fromAddr) {
  const peer = stripMachine(fromAddr).trim().toLowerCase();
  if (!slug || !peer) return "";
  return `${String(slug).toLowerCase()}::${peer}`;
}

function getPeerThreadMapping(slug, fromAddr, expectedConvId) {
  const key = peerThreadKey(slug, fromAddr);
  if (!key) return null;
  const entry = peerThreadMap.get(key);
  if (!entry) return null;
  if (Date.now() - entry.updatedAtMs > PEER_THREAD_TTL_MS) {
    peerThreadMap.delete(key);
    return null;
  }
  if (expectedConvId && entry.conversationId !== expectedConvId) {
    return null;
  }
  return entry;
}

function rememberPeerThreadMapping(slug, fromAddr, { conversationId, threadRootId }) {
  const key = peerThreadKey(slug, fromAddr);
  if (!key || !conversationId || !threadRootId) return;
  if (peerThreadMap.has(key)) {
    peerThreadMap.delete(key);
  } else if (peerThreadMap.size >= MAX_THREAD_MAP_ENTRIES) {
    const oldestKey = peerThreadMap.keys().next().value;
    if (oldestKey) peerThreadMap.delete(oldestKey);
  }
  peerThreadMap.set(key, {
    conversationId,
    threadRootId,
    updatedAtMs: Date.now(),
  });
}

function clearPeerThreadMapping(slug, fromAddr) {
  const key = peerThreadKey(slug, fromAddr);
  if (key) peerThreadMap.delete(key);
}

function rememberDeliveredMessage(messageId) {
  if (!messageId) return;
  if (deliveredAndoMessageIds.size >= MAX_DEDUP_EVENT_IDS) {
    const oldest = deliveredAndoMessageIds.values().next().value;
    if (oldest) deliveredAndoMessageIds.delete(oldest);
  }
  deliveredAndoMessageIds.add(messageId);
}

function normalizeChannelName(name) {
  return String(name || "")
    .trim()
    .replace(/^#+/, "")
    .toLowerCase();
}

function condenseT3Handoff(handoffText, maxChars) {
  if (!maxChars || maxChars <= 0) return "";
  const raw = String(handoffText || "").trim();
  if (!raw) return "";

  // Parse structured `[Historical <role>; <kind>; ...]` blocks so verbose T3 metadata IDs
  // and `command_execution` noise do not drown out the conversation or blow up Ando/Dot limits.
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
      if (content === "[User attached one or more files without additional text. Respond using the conversation context and the attached files.]") {
        continue;
      }
      const label = role === "user" ? "User" : "Assistant";
      const clipped = content.length > 800 ? `${content.slice(0, 799)}…` : content;
      turns.push(`${label}: ${clipped}`);
    }
  }

  if (turns.length > 0) {
    // Keep the newest turns that fit within `maxChars`.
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

  // Fallback for unstructured handoff text: drop boilerplate header lines and keep the recent tail.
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
    return { text: original, unwrapped: false, originalLen: original.length };
  }

  const hasT3Wrapper =
    /<t3_code_instructions>[\s\S]*?<\/t3_code_instructions>/i.test(original) ||
    /<runtime_info>[\s\S]*?<\/runtime_info>/i.test(original) ||
    /<workspace_folders>[\s\S]*?<\/workspace_folders>/i.test(original) ||
    /<pull_request_linking>[\s\S]*?<\/pull_request_linking>/i.test(original);

  if (!hasT3Wrapper) {
    return { text: original, unwrapped: false, originalLen: original.length };
  }

  const userReqMatches = [...original.matchAll(/<user_request>([\s\S]*?)<\/user_request>/gi)];
  if (userReqMatches.length === 0) {
    return { text: original, unwrapped: false, originalLen: original.length };
  }

  const inner = String(userReqMatches[userReqMatches.length - 1][1] || "").trim();
  if (!inner) {
    return { text: original, unwrapped: false, originalLen: original.length };
  }

  // Handle T3 Code `Context handoff` / `Recovered context` inside `<user_request>`:
  // put the actual `User message:` FIRST (so it appears inside Ando's 600-char preview and right after @mention),
  // followed by a condensed tail of recent thread context.
  const looksLikeHandoff = /^(?:Context handoff\b|Provider context handoff\.|Recovered context\b)/i.test(inner);
  if (looksLikeHandoff) {
    const markerRe = /\r?\nUser message:\r?\n/gi;
    const markers = [...inner.matchAll(markerRe)];
    if (markers.length > 0) {
      const lastMarker = markers[markers.length - 1];
      const splitIdx = lastMarker.index ?? 0;
      const handoffPart = inner.slice(0, splitIdx).trim();
      const userMsg = inner.slice(splitIdx + lastMarker[0].length).trim();
      if (userMsg) {
        const condensed = condenseT3Handoff(handoffPart, MAX_HANDOFF_CHARS);
        const combined = condensed
          ? `${userMsg}\n\n---\n[Recent thread context]\n${condensed}`
          : userMsg;
        return { text: combined, unwrapped: true, originalLen: original.length };
      }
    }
  }

  return { text: inner, unwrapped: true, originalLen: original.length };
}

function formatChannelMentionPrompt(target, rawPrompt) {
  const safeName = String(target.displayName || target.handle || target.membershipId || "agent")
    .replace(/[|>]/g, " ")
    .trim();
  const mention = `<!workspace_membership:${target.membershipId}|${safeName}>`;
  const body = String(rawPrompt || "").trim();
  if (!body) return mention;
  if (body.includes(`<!workspace_membership:${target.membershipId}|`)) {
    return truncateAndoMessage(body);
  }
  const sep = /^(?:#|\*|-|>|```)/.test(body) ? "\n" : " ";
  return truncateAndoMessage(`${mention}${sep}${body}`);
}

function rememberRealtimeEvent(eventId) {
  if (!eventId) return false;
  if (seenRealtimeEventIds.has(eventId)) return true;
  if (seenRealtimeEventIds.size >= MAX_DEDUP_EVENT_IDS) {
    const oldest = seenRealtimeEventIds.values().next().value;
    if (oldest) seenRealtimeEventIds.delete(oldest);
  }
  seenRealtimeEventIds.add(eventId);
  return false;
}

function parseMcpResponseBody(rawText, contentType) {
  const ct = String(contentType || "").toLowerCase();
  if (ct.includes("text/event-stream")) {
    const dataLines = String(rawText || "")
      .split(/\r?\n/)
      .filter((line) => line.startsWith("data:"))
      .map((line) => line.slice(5).trim())
      .filter(Boolean);
    for (let i = dataLines.length - 1; i >= 0; i -= 1) {
      try {
        return JSON.parse(dataLines[i]);
      } catch {
        // Keep trying earlier SSE data frames.
      }
    }
    throw new Error(`Could not parse SSE response from Ando MCP: ${oneLine(rawText, 180)}`);
  }
  return JSON.parse(String(rawText || "{}"));
}

async function callAndoMcp(creds, toolName, args = {}, timeoutMs = HTTP_TIMEOUT_MS) {
  const controller = new AbortController();
  const timer = setTimeout(() => controller.abort(), timeoutMs);
  timer.unref();

  try {
    const res = await fetch(creds.mcpUrl, {
      method: "POST",
      redirect: "manual",
      signal: controller.signal,
      headers: {
        Authorization: `Bearer ${creds.apiKey}`,
        "Content-Type": "application/json",
        Accept: "application/json, text/event-stream",
      },
      body: JSON.stringify({
        jsonrpc: "2.0",
        id: crypto.randomUUID(),
        method: "tools/call",
        params: {
          name: toolName,
          arguments: args,
        },
      }),
    });

    if (res.status >= 300 && res.status < 400) {
      throw new Error(`Ando MCP refused redirect (${res.status}); never forwarding credentials.`);
    }

    const raw = await res.text();
    if (!res.ok) {
      throw new Error(`Ando MCP HTTP ${res.status} on ${toolName}: ${oneLine(raw, 240)}`);
    }

    const envelope = parseMcpResponseBody(raw, res.headers.get("content-type"));
    if (envelope && envelope.error) {
      const msg = envelope.error.message || JSON.stringify(envelope.error);
      throw new Error(`Ando MCP JSON-RPC error on ${toolName}: ${oneLine(msg, 240)}`);
    }

    const result = envelope?.result;
    if (result?.isError) {
      const errText =
        result?.structuredContent?.error ||
        result?.content?.map((c) => c?.text || "").join(" ").trim() ||
        "tool returned isError=true";
      throw new Error(`Ando tool ${toolName} failed: ${oneLine(errText, 240)}`);
    }

    if (result && result.structuredContent !== undefined) {
      if (result.structuredContent && typeof result.structuredContent === "object" && result.structuredContent.error) {
        throw new Error(`Ando tool ${toolName} error: ${oneLine(String(result.structuredContent.error), 240)}`);
      }
      return result.structuredContent;
    }

    const textBlock = result?.content?.find((c) => c && c.type === "text" && typeof c.text === "string");
    if (textBlock) {
      try {
        return JSON.parse(textBlock.text);
      } catch {
        return { text: textBlock.text };
      }
    }
    return result ?? {};
  } finally {
    clearTimeout(timer);
  }
}

async function verifyAndoIdentity(creds) {
  const res = await callAndoMcp(creds, "get_current_identity", {});
  const identity = res?.identity || res;
  const actualId = String(identity?.workspace_membership_id || "").trim();
  const actualWs = String(identity?.workspace_id || "").trim();
  const actualType = String(identity?.identity_type || "").trim();

  if (actualType && actualType !== "agent") {
    throw new Error(`Expected Ando identity_type="agent", got "${actualType}"`);
  }
  if (actualId && actualId !== creds.agentMembershipId) {
    throw new Error(`Ando identity mismatch: expected ${creds.agentMembershipId}, got ${actualId}`);
  }
  if (creds.workspaceId && actualWs && actualWs !== creds.workspaceId) {
    throw new Error(`Ando workspace mismatch: expected ${creds.workspaceId}, got ${actualWs}`);
  }
  return identity;
}

async function ensureRoutingChannel(creds) {
  if (ROUTE_MODE === "dm") {
    log("INFO", "[route] ANDO_BRIDGE_ROUTE_MODE=dm; routing agent turns via direct messages.");
    return null;
  }

  const channels = [];
  let cursor = null;
  for (let page = 0; page < 20; page += 1) {
    const args = { kind: "channel", limit: 100 };
    if (cursor) args.cursor = cursor;
    const res = await callAndoMcp(creds, "list_conversations", args);
    const items = Array.isArray(res?.items) ? res.items : Array.isArray(res?.data?.items) ? res.data.items : [];
    for (const item of items) {
      if (item && typeof item === "object" && !item.archived) {
        channels.push(item);
      }
    }
    const hasMore = Boolean(res?.page?.has_more);
    const nextCursor = res?.page?.next_cursor || null;
    if (!hasMore || !nextCursor) break;
    cursor = nextCursor;
  }

  const findById = (id) =>
    channels.find((c) => String(c.conversation_id || c.id || "").trim() === id) || null;
  const findByName = (name) => {
    const want = normalizeChannelName(name);
    if (!want) return null;
    return (
      channels.find(
        (c) => normalizeChannelName(c.name) === want || normalizeChannelName(c.canonical_name) === want
      ) || null
    );
  };

  let matched = null;
  let conversationId = "";
  let channelName = "";

  if (CHANNEL_ID_OVERRIDE) {
    matched = findById(CHANNEL_ID_OVERRIDE);
    conversationId = CHANNEL_ID_OVERRIDE;
    channelName = String(matched?.name || matched?.canonical_name || CHANNEL_NAME_OVERRIDE || CHANNEL_ID_OVERRIDE).trim();
  } else if (CHANNEL_NAME_OVERRIDE) {
    matched = findByName(CHANNEL_NAME_OVERRIDE);
    if (!matched) {
      const available = channels.map((c) => `#${c.name || c.canonical_name || c.conversation_id}`).join(", ");
      throw new Error(
        `Routing channel "${CHANNEL_NAME_OVERRIDE}" not found in workspace (available: ${available || "none"})`
      );
    }
    conversationId = String(matched.conversation_id || matched.id || "").trim();
    channelName = String(matched.name || matched.canonical_name || CHANNEL_NAME_OVERRIDE).trim();
  } else {
    // Default: prefer matching by name `bot群聊`, falling back to known default chatId.
    matched = findByName(DEFAULT_CHANNEL_NAME) || findById(DEFAULT_CHANNEL_ID);
    conversationId = String(matched?.conversation_id || matched?.id || DEFAULT_CHANNEL_ID).trim();
    channelName = String(matched?.name || matched?.canonical_name || DEFAULT_CHANNEL_NAME).trim();
  }

  let joinedNow = false;
  if (!matched || matched.joined !== true || matched.can_post === false) {
    await callAndoMcp(creds, "join_conversation", { conversation_id: conversationId });
    joinedNow = true;
  }

  log(
    "INFO",
    `[route] Routing channel ready: #${channelName} (id=${conversationId}, membership=${joinedNow ? "joined-now" : "already-joined"})`
  );
  return {
    conversationId,
    name: channelName,
  };
}

function buildFilterSet() {
  const raw = (process.env.ANDO_BRIDGE_ONLY || "").trim();
  if (!raw) return null;
  return new Set(
    raw
      .split(",")
      .map((s) => s.trim().toLowerCase())
      .filter(Boolean)
  );
}

function shouldBridgeAgentMember({ managementKind, harness, displayName, handle, roleName }) {
  if (INCLUDE_CONNECTED) return true;
  const kind = String(managementKind || "").trim().toLowerCase();
  if (kind === "managed_agent") return true;
  if (kind !== "connected_agent") return false;
  const harnessLower = String(harness || "").trim().toLowerCase();
  if (harnessLower === "grokbot" || harnessLower.includes("grokbot")) return false;
  const searchable = [displayName, handle, roleName, harness]
    .map((v) => String(v || "").trim())
    .filter(Boolean)
    .join(" ");
  return ALLOWED_CONNECTED_AGENT_RE.test(searchable);
}

async function discoverAndoTargets(creds, options = {}) {
  const { allowFallback = true } = options;
  const filterSet = buildFilterSet();
  const discoveredAgents = new Map();

  // 1. Primary: discover workspace agents via list_workspace_members (paginated).
  let primarySucceeded = false;
  try {
    let cursor = null;
    for (let page = 0; page < 20; page += 1) {
      const args = { principal_type: "agent", limit: 100 };
      if (cursor) args.cursor = cursor;
      const res = await callAndoMcp(creds, "list_workspace_members", args);
      const items = Array.isArray(res?.items) ? res.items : Array.isArray(res?.data?.items) ? res.data.items : [];
      for (const item of items) {
        if (!item || typeof item !== "object") continue;
        const membershipId = String(item.workspace_membership_id || item.membership_id || item.id || "").trim();
        if (!membershipId || membershipId === creds.agentMembershipId) continue;
        const principalType = String(item.principal_type || item.identity_type || item.member_type || "agent").toLowerCase();
        if (principalType !== "agent") continue;
        const managementKind = String(item.management_kind || "").toLowerCase();
        const displayName = String(item.display_name || item.handle || membershipId).trim();
        const handle = String(item.handle || "").trim();
        const roleName = String(item.role_name || "").trim();
        const harness = String(item.harness || "").trim();
        if (!shouldBridgeAgentMember({ managementKind, harness, displayName, handle, roleName })) continue;

        discoveredAgents.set(membershipId, {
          kind: "agent",
          membershipId,
          displayName,
          handle,
          roleName,
          managementKind: managementKind || "agent",
          harness,
        });
      }
      const hasMore = Boolean(res?.page?.has_more);
      const nextCursor = res?.page?.next_cursor || null;
      if (!hasMore || !nextCursor) break;
      cursor = nextCursor;
    }
    primarySucceeded = true;
  } catch (err) {
    if (!allowFallback) {
      throw err;
    }
    log("WARN", `list_workspace_members discovery failed, trying conversation fallback: ${oneLine(err.message)}`);
  }

  // 2. Fallback: inspect visible non-bridge conversations & verify member metadata if primary failed.
  if (!primarySucceeded && discoveredAgents.size === 0) {
    try {
      const convRes = await callAndoMcp(creds, "list_conversations", { limit: 100 });
      const conversations = Array.isArray(convRes?.items) ? convRes.items : [];
      for (const conv of conversations) {
        const convId = String(conv?.conversation_id || conv?.id || "").trim();
        if (!convId || conv?.archived || conv?.is_bridge) continue;
        try {
          const memRes = await callAndoMcp(creds, "list_conversation_members", { conversation_id: convId });
          const members = Array.isArray(memRes?.items) ? memRes.items : [];
          for (const m of members) {
            const mId = String(m.workspaceMembershipId || m.workspace_membership_id || m.id || "").trim();
            const mType = String(m.member_type || m.principal_type || "").toLowerCase();
            if (!mId || mId === creds.agentMembershipId || mType !== "agent") continue;
            if (discoveredAgents.has(mId)) continue;

            // Verify management_kind via get_workspace_member so connected_agent filtering is never bypassed.
            let detail = null;
            try {
              const memberRes = await callAndoMcp(creds, "get_workspace_member", { membership_id: mId });
              detail = memberRes?.data || memberRes;
            } catch {
              detail = null;
            }
            const managementKind = String(detail?.management_kind || "").toLowerCase();
            const displayName = String(detail?.display_name || m.display_name || m.handle || mId).trim();
            const handle = String(detail?.handle || m.handle || "").trim();
            const roleName = String(detail?.role_name || m.role_name || "").trim();
            const harness = String(detail?.harness || "").trim();
            if (!shouldBridgeAgentMember({ managementKind, harness, displayName, handle, roleName })) continue;

            discoveredAgents.set(mId, {
              kind: "agent",
              membershipId: mId,
              displayName,
              handle,
              roleName,
              managementKind: managementKind || "agent",
              harness,
            });
          }
        } catch {
          // Ignore unreadable conversation members.
        }
      }
    } catch (err) {
      log("WARN", `Fallback conversation discovery failed: ${oneLine(err.message)}`);
    }
  }

  // 3. Final fallback: if workspace truly has no other agents yet, expose joined writable channels.
  const rawTargets = [...discoveredAgents.values()];
  if (primarySucceeded && rawTargets.length === 0) {
    try {
      const convRes = await callAndoMcp(creds, "list_conversations", { joined: true, limit: 50 });
      const conversations = Array.isArray(convRes?.items) ? convRes.items : [];
      for (const conv of conversations) {
        if (!conv || conv.archived || conv.can_post === false) continue;
        const convId = String(conv.conversation_id || conv.id || "").trim();
        if (!convId) continue;
        rawTargets.push({
          kind: "channel",
          conversationId: convId,
          displayName: String(conv.name || conv.canonical_name || convId).trim(),
          handle: String(conv.canonical_name || "").trim(),
          roleName: conv.kind === "direct_message" ? "Ando DM" : "Ando channel",
          managementKind: conv.kind || "channel",
          harness: "",
        });
      }
    } catch (err) {
      log("WARN", `Fallback channel discovery failed: ${oneLine(err.message)}`);
    }
  }

  // Assign deterministic unique `ando-<slug>` session names and apply optional filter.
  const usedSlugs = new Set();
  const targets = [];
  for (const item of rawTargets) {
    const idKey = item.membershipId || item.conversationId || "";
    const baseSlug = slugifyAndoTarget(item.displayName, item.handle, idKey);

    if (filterSet) {
      const matched =
        filterSet.has(item.displayName.toLowerCase()) ||
        filterSet.has(baseSlug.toLowerCase()) ||
        (item.handle && filterSet.has(item.handle.toLowerCase())) ||
        (idKey && filterSet.has(idKey.toLowerCase()));
      if (!matched) continue;
    }

    let slug = baseSlug;
    let suffix = 2;
    while (usedSlugs.has(slug)) {
      const tail = `-${suffix}`;
      slug = `${baseSlug.slice(0, Math.max(1, 44 - tail.length))}${tail}`;
      suffix += 1;
    }
    usedSlugs.add(slug);

    targets.push({ ...item, slug });
  }

  // Seed DM conversation cache only when DM route mode is explicitly enabled.
  if (ROUTE_MODE === "dm") {
    try {
      const dmRes = await callAndoMcp(creds, "list_conversations", { kind: "direct_message", joined: true, limit: 100 });
      const dms = Array.isArray(dmRes?.items) ? dmRes.items : [];
      for (const dm of dms) {
        const convId = String(dm?.conversation_id || "").trim();
        if (!convId) continue;
        const dmName = String(dm?.name || dm?.canonical_name || "").trim();
        const matchingAgents = targets.filter((t) => t.kind === "agent" && t.displayName === dmName);
        if (matchingAgents.length === 1 && !agentDmCache.has(matchingAgents[0].membershipId)) {
          agentDmCache.set(matchingAgents[0].membershipId, convId);
        }
      }
    } catch {
      // Non-fatal; DM cache is populated automatically on first send_direct_message.
    }
  }

  return targets;
}

function defaultDoing(target, routingChannel = null) {
  if (target.kind === "channel") {
    return `Ando channel (${target.displayName})`;
  }
  const roleSuffix = target.roleName ? ` · ${target.roleName}` : "";
  const chanSuffix = routingChannel?.name ? ` · #${routingChannel.name}` : "";
  return `Ando agent (${target.displayName}${roleSuffix})${chanSuffix}`;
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

function extractSentReasonMessageId(stdout) {
  const s = String(stdout || "");
  const mExplicit = s.match(/\bmessage\s+id\s+([A-Za-z0-9_-]{8,})\b/i);
  if (mExplicit) return mExplicit[1];
  const mLegacy = s.match(/\b(msg_[A-Za-z0-9_-]+)\b/);
  return mLegacy ? mLegacy[1] : "";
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

function extractMessageAuthorId(msg, related = null) {
  if (!msg || typeof msg !== "object") {
    if (!related || typeof related !== "object") return "";
    return String(
      related.author_workspace_membership_id ||
        related.actor_workspace_membership_id ||
        ""
    ).trim();
  }
  return String(
    msg.author_workspace_membership_id ||
      msg.authorWorkspaceMembershipId ||
      msg.author_id ||
      msg.author?.workspace_membership_id ||
      msg.author?.id ||
      related?.author_workspace_membership_id ||
      related?.actor_workspace_membership_id ||
      ""
  ).trim();
}

function extractMessageText(msg) {
  if (!msg || typeof msg !== "object") return "";
  const direct = typeof msg.content === "string" ? msg.content.trim() : "";
  if (direct) return direct;
  if (typeof msg.markdown_content === "string" && msg.markdown_content.trim()) {
    return msg.markdown_content.trim();
  }
  if (typeof msg.text === "string" && msg.text.trim()) {
    return msg.text.trim();
  }
  return "";
}

async function fetchFullAndoMessage(creds, messageId) {
  const res = await callAndoMcp(creds, "get_message", { message_id: messageId });
  return res?.data || res;
}

function hasCompetingPendingTurn(turn) {
  for (const other of pendingTurns) {
    if (other === turn || other.settled) continue;
    if (
      other.conversationId &&
      turn.conversationId &&
      other.conversationId === turn.conversationId &&
      other.targetMembershipId &&
      turn.targetMembershipId &&
      other.targetMembershipId === turn.targetMembershipId
    ) {
      return true;
    }
  }
  return false;
}

function matchesPendingTurn(turn, { conversationId, messageId, authorId, threadRootId, createdAtMs }) {
  if (turn.settled) return false;
  if (!authorId || authorId === turn.selfMembershipId) return false;
  if (messageId && (messageId === turn.sentMessageId || messageId.startsWith("channel-automation-draft:"))) {
    return false;
  }
  if (messageId && (turn.seenBeforeSend.has(messageId) || deliveredAndoMessageIds.has(messageId))) {
    return false;
  }

  if (turn.conversationId) {
    if (!conversationId || conversationId !== turn.conversationId) return false;
  }
  if (turn.targetMembershipId && authorId !== turn.targetMembershipId) {
    return false;
  }

  // Strict thread filtering in shared channels so concurrent threads / other chats never cross-talk,
  // while still accepting top-level replies from connected agents (e.g., ChatGPT Dot) that always
  // reply in the main channel instead of inside a thread when no competing turn for the same target exists.
  if (turn.requireThreadRootId) {
    if (threadRootId) {
      if (threadRootId !== turn.requireThreadRootId) return false;
    } else if (!turn.allowTopLevelFallback || !turn.sentMessageId || hasCompetingPendingTurn(turn)) {
      return false;
    }
  } else if (turn.isSharedChannel) {
    if (threadRootId) {
      if (!turn.sentMessageId || threadRootId !== turn.sentMessageId) return false;
    } else if (!turn.sentMessageId) {
      // Do not match a top-level shared-channel message before our send call has even completed.
      return false;
    }
  }

  // Compare against server-side timestamp once known (no client/server clock skew).
  if (turn.sentCreatedAtMs > 0) {
    if (createdAtMs > 0 && createdAtMs < turn.sentCreatedAtMs - 1_000) return false;
  } else if (createdAtMs > 0 && turn.startedAtMs > 0 && createdAtMs < turn.startedAtMs - 5_000) {
    return false;
  }
  return true;
}

async function tryDeliverCandidateToTurn(creds, turn, candidate) {
  if (turn.settled) return false;
  const messageId = String(candidate.id || candidate.message_id || "").trim();
  const conversationId = String(candidate.conversation_id || "").trim();
  const authorId = extractMessageAuthorId(candidate);
  const threadRootId = String(candidate.thread_root_id || candidate.thread_root_message_id || "").trim();
  const createdAtMs = parseTimestampMs(candidate.created_at);

  if (
    !matchesPendingTurn(turn, {
      conversationId,
      messageId,
      authorId,
      threadRootId,
      createdAtMs,
    })
  ) {
    return false;
  }

  let text = extractMessageText(candidate);
  let fullMsg = candidate;
  if (messageId && (!text || candidate.content_truncated)) {
    try {
      fullMsg = await fetchFullAndoMessage(creds, messageId);
      text = extractMessageText(fullMsg);
    } catch (err) {
      log("WARN", `[${turn.slug}] get_message(${messageId}) failed: ${oneLine(err.message)}`);
    }
  }

  // Re-verify author/thread/conversation on the full fetched message in case metadata differed.
  const fullAuthorId = extractMessageAuthorId(fullMsg) || authorId;
  const fullConvId = String(fullMsg?.conversation_id || conversationId || "").trim();
  const fullThreadRootId = String(fullMsg?.thread_root_id || fullMsg?.thread_root_message_id || threadRootId || "").trim();
  const fullCreatedAtMs = parseTimestampMs(fullMsg?.created_at) || createdAtMs;
  if (
    !matchesPendingTurn(turn, {
      conversationId: fullConvId,
      messageId,
      authorId: fullAuthorId,
      threadRootId: fullThreadRootId,
      createdAtMs: fullCreatedAtMs,
    })
  ) {
    return false;
  }

  if (!text) {
    // Draft / empty placeholder message: wait for `message.updated` or a subsequent message.
    return false;
  }

  if (turn.settled) return false;
  rememberDeliveredMessage(messageId);
  turn.resolve({
    ok: true,
    via: candidate._via || "unknown",
    replyMessageId: messageId,
    conversationId: fullConvId || turn.conversationId,
    threadRootId: fullThreadRootId || turn.threadRootId || turn.sentMessageId,
    repliedInThread: Boolean(fullThreadRootId),
    authorName: String(fullMsg?.author_name || candidate.author_name || turn.targetDisplayName || "").trim(),
    reply: text,
  });
  return true;
}

async function handleRealtimePayload(creds, payload) {
  if (!payload || typeof payload !== "object") return;
  const eventId = String(payload.id || "").trim();
  if (rememberRealtimeEvent(eventId)) return;

  const eventType = String(payload.type || "");
  if (eventType !== "message.created" && eventType !== "message.updated") return;

  const obj = payload.data?.object || {};
  const related = payload.related || {};
  const messageId = String(related.message_id || obj.id || "").trim();
  const conversationId = String(related.conversation_id || obj.conversation_id || "").trim();
  const threadRootId = String(related.thread_root_message_id || obj.thread_root_id || "").trim();
  const authorId = extractMessageAuthorId(obj, related);
  const createdAt = obj.created_at || payload.created_at || null;

  if (!messageId || !authorId || authorId === creds.agentMembershipId) {
    return;
  }

  // Match against any actively waiting Direction B turn first (instant delivery!).
  let matchedAnyPending = false;
  for (const turn of [...pendingTurns]) {
    if (turn.settled) continue;
    const candidate = {
      id: messageId,
      conversation_id: conversationId,
      author_workspace_membership_id: authorId,
      thread_root_id: threadRootId || null,
      created_at: createdAt,
      content: typeof obj.content === "string" ? obj.content : "",
      content_truncated: true, // Realtime events carry bounded metadata; always fetch full text via get_message.
      _via: "realtime-ws",
    };
    const delivered = await tryDeliverCandidateToTurn(creds, turn, candidate);
    if (delivered) {
      matchedAnyPending = true;
    }
  }

  // Direction A (Ando -> Reason Network unsolicited inbound) is intentionally disabled by default.
  if (!matchedAnyPending && ENABLE_INBOUND && INBOUND_TARGET) {
    log("INFO", `[inbound] Direction A enabled (target=${INBOUND_TARGET}), message=${messageId} received (not forwarded: stub)`);
  }
}

function loadPersistedCursor() {
  try {
    if (!fs.existsSync(CURSOR_FILE)) return null;
    const v = fs.readFileSync(CURSOR_FILE, "utf8").trim();
    return v || null;
  } catch {
    return null;
  }
}

function savePersistedCursor(cursor) {
  if (!cursor) return;
  try {
    ensureParentDir(CURSOR_FILE);
    const tmp = `${CURSOR_FILE}.${process.pid}.tmp`;
    fs.writeFileSync(tmp, `${cursor}\n`, "utf8");
    fs.renameSync(tmp, CURSOR_FILE);
  } catch {
    // Non-fatal.
  }
}

function deletePersistedCursor() {
  try {
    if (fs.existsSync(CURSOR_FILE)) fs.unlinkSync(CURSOR_FILE);
  } catch {
    // Ignore.
  }
}

function extractApiError(body) {
  if (!body || typeof body !== "object") return { code: "", message: "" };
  if (body.error && typeof body.error === "object") {
    return {
      code: String(body.error.code || ""),
      message: String(body.error.message || ""),
    };
  }
  return {
    code: String(body.error_code || ""),
    message: String(body.error || ""),
  };
}

function startRealtimeLoop(creds) {
  if (!ENABLE_REALTIME) {
    log("INFO", "[realtime] disabled via ANDO_BRIDGE_ENABLE_REALTIME=0; using active-turn MCP polling only.");
    return;
  }
  if (typeof WebSocket !== "function") {
    log("WARN", "[realtime] Node built-in WebSocket unavailable; falling back to active-turn MCP polling.");
    return;
  }

  const loop = async () => {
    let resumeCursor = loadPersistedCursor();
    let attempt = 0;

    while (!shuttingDown) {
      let retryAfterMs = Math.min(30_000, 1_000 * 2 ** Math.min(attempt, 5));

      let res;
      try {
        const reqBody = {
          subscriptions: [
            {
              target: "self",
              delivery: "messages",
              events: ["message.created", "message.updated"],
            },
          ],
          ...(resumeCursor ? { resume_from: { cursor: resumeCursor } } : {}),
        };
        res = await fetch(`${API_BASE}/v1/realtime/connections`, {
          method: "POST",
          redirect: "manual",
          headers: {
            "x-api-key": creds.apiKey,
            "content-type": "application/json",
            accept: "application/json",
          },
          body: JSON.stringify(reqBody),
        });
      } catch (err) {
        log("WARN", `[realtime] ticket request failed: ${oneLine(err.message)}; retrying in ${retryAfterMs}ms`);
        attempt += 1;
        await sleep(retryAfterMs);
        continue;
      }

      if (res.status === 401 || res.status === 403) {
        log("ERROR", `[realtime] auth rejected (${res.status}); disabling realtime and relying on active-turn polling.`);
        return;
      }

      if (res.status === 400 && resumeCursor) {
        const errBody = await res.json().catch(() => null);
        const { code, message } = extractApiError(errBody);
        if (code === "wake_policy_changed" || message.includes("without resume_from")) {
          log("WARN", `[realtime] cursor rejected (${code || oneLine(message, 120)}); clearing cursor and reconnecting.`);
          resumeCursor = null;
          deletePersistedCursor();
          continue;
        }
        log("WARN", `[realtime] 400 error (${code || oneLine(message, 120)}); retrying in ${retryAfterMs}ms`);
        attempt += 1;
        await sleep(retryAfterMs);
        continue;
      }

      if (res.status === 429 || res.status >= 500) {
        const hdr = Number(res.headers.get("retry-after"));
        if (Number.isFinite(hdr) && hdr > 0) {
          retryAfterMs = Math.min(60_000, hdr * 1_000);
        }
        log("WARN", `[realtime] transient HTTP ${res.status}; retrying in ${retryAfterMs}ms`);
        attempt += 1;
        await sleep(retryAfterMs);
        continue;
      }

      if (!res.ok) {
        const txt = await res.text().catch(() => "");
        log("WARN", `[realtime] unexpected HTTP ${res.status}: ${oneLine(txt, 180)}; retrying in ${retryAfterMs}ms`);
        attempt += 1;
        await sleep(retryAfterMs);
        continue;
      }

      const conn = await res.json().catch(() => null);
      if (!conn || typeof conn.url !== "string" || !conn.url.startsWith("wss://")) {
        log("WARN", "[realtime] invalid connection response; retrying.");
        attempt += 1;
        await sleep(retryAfterMs);
        continue;
      }

      if (conn.resume_cursor) {
        resumeCursor = conn.resume_cursor;
        savePersistedCursor(resumeCursor);
      }

      await new Promise((resolve) => {
        let settled = false;
        const finish = () => {
          if (settled) return;
          settled = true;
          wsConnected = false;
          if (activeWs === ws) activeWs = null;
          resolve();
        };

        const ws = new WebSocket(conn.url, "ando.realtime.v1");
        activeWs = ws;
        let eventQueue = Promise.resolve();

        ws.addEventListener("open", () => {
          attempt = 0;
          wsConnected = true;
          log("INFO", `[realtime] WebSocket connected (policy=${conn.effective_wake_policy || "unknown"})`);
        });

        ws.addEventListener("message", ({ data }) => {
          let frame;
          try {
            frame = JSON.parse(String(data));
          } catch {
            return;
          }

          if (frame.type === "event") {
            eventQueue = eventQueue.then(async () => {
              try {
                await Promise.race([
                  handleRealtimePayload(creds, frame.payload),
                  sleep(10_000),
                ]);
                if (ws.readyState === WebSocket.OPEN && frame.envelope_id) {
                  ws.send(JSON.stringify({ envelope_id: frame.envelope_id }));
                }
              } catch (err) {
                log("WARN", `[realtime] event handler error: ${oneLine(err.message)}`);
                if (ws.readyState === WebSocket.OPEN && frame.envelope_id) {
                  ws.send(JSON.stringify({ envelope_id: frame.envelope_id }));
                }
              }
            });
          } else if (frame.type === "acknowledged" && frame.resume_cursor) {
            resumeCursor = frame.resume_cursor;
            savePersistedCursor(resumeCursor);
          } else if (frame.type === "disconnect") {
            if (frame.resume_cursor) {
              resumeCursor = frame.resume_cursor;
              savePersistedCursor(resumeCursor);
            }
            if (typeof frame.retry_after_seconds === "number" && frame.retry_after_seconds >= 0) {
              retryAfterMs = Math.max(500, frame.retry_after_seconds * 1_000);
            }
            log("INFO", `[realtime] server requested disconnect; reconnecting in ${retryAfterMs}ms`);
          }
        });

        ws.addEventListener("close", (ev) => {
          log("INFO", `[realtime] WebSocket closed (code=${ev.code || 0}); reconnecting in ${retryAfterMs}ms`);
          void Promise.race([eventQueue, sleep(1_000)]).finally(finish);
        });

        ws.addEventListener("error", () => {
          try {
            ws.close();
          } catch {
            finish();
          }
        });
      });

      if (shuttingDown) break;
      attempt += 1;
      await sleep(retryAfterMs);
    }
  };

  loop().catch((err) => {
    log("ERROR", `[realtime] fatal loop error: ${oneLine(err.message)}`);
  });
}

async function askAndoTarget(creds, target, msg, routingChannel = null) {
  const startedAt = Date.now();
  const slug = target.slug;
  const normalized = normalizeIncomingPrompt(msg.body || "");
  if (normalized.unwrapped) {
    log(
      "INFO",
      `[${slug}] unwrapped T3 Code prompt envelope (${normalized.originalLen} -> ${normalized.text.length} chars)`
    );
  }
  const promptText = normalized.text;
  const cleanPrompt = truncateAndoMessage(promptText);
  const useSharedChannel = target.kind === "agent" && Boolean(routingChannel?.conversationId);
  const isSharedChannel = target.kind === "channel" || useSharedChannel;

  // Check if incoming Reason message continues an earlier mapped Ando thread:
  // 1) Explicit `--reply-to` mapping in threadMap;
  // 2) Same Reason peer session -> same Ando agent thread in peerThreadMap (keeps multi-turn neat in #bot群聊).
  // Skip thread reuse when the earlier turn's target replied at top-level (e.g., ChatGPT Dot),
  // because posting follow-ups into an empty side thread disconnects them from the top-level reply.
  const expectedConvId =
    target.kind === "channel"
      ? target.conversationId
      : useSharedChannel
        ? routingChannel.conversationId
        : "";
  let mappedThread = msg.replyTo ? threadMap.get(msg.replyTo) || null : null;
  if (mappedThread) {
    if (mappedThread.repliedInThread === false) {
      mappedThread = null;
    } else if (expectedConvId && mappedThread.conversationId !== expectedConvId) {
      mappedThread = null;
    } else if (
      target.kind === "agent" &&
      mappedThread.targetMembershipId &&
      mappedThread.targetMembershipId !== target.membershipId
    ) {
      mappedThread = null;
    }
  }
  if (!mappedThread && useSharedChannel && msg.from && target.managementKind !== "connected_agent") {
    const peerThread = getPeerThreadMapping(slug, msg.from, routingChannel.conversationId);
    if (peerThread) {
      mappedThread = peerThread;
    }
  }

  // Snapshot recent message IDs in the known conversation (and thread, if reusing) BEFORE sending
  // so we never pick an older message from the channel or from an earlier turn in the same thread.
  const seenBeforeSend = new Set();
  const knownConvId =
    target.kind === "channel"
      ? target.conversationId
      : useSharedChannel
        ? routingChannel.conversationId
        : mappedThread?.conversationId || agentDmCache.get(target.membershipId) || "";
  const plannedThreadRoot =
    (isSharedChannel || DM_THREADS) && mappedThread?.threadRootId ? mappedThread.threadRootId : "";

  if (knownConvId) {
    try {
      const pre = await callAndoMcp(creds, "list_conversation_messages", { conversation_id: knownConvId, limit: 15 });
      const items = Array.isArray(pre?.items) ? pre.items : [];
      for (const item of items) {
        if (item?.id) seenBeforeSend.add(String(item.id));
      }
    } catch {
      // Non-fatal; timestamp + sentMessageId filtering still protects us.
    }
  }
  if (plannedThreadRoot) {
    try {
      const preThread = await callAndoMcp(creds, "get_thread_replies", {
        message_id: plannedThreadRoot,
        latest: true,
        limit: 25,
      });
      const replies = Array.isArray(preThread?.replies)
        ? preThread.replies
        : Array.isArray(preThread?.items)
          ? preThread.items
          : [];
      for (const rep of replies) {
        if (rep?.id) seenBeforeSend.add(String(rep.id));
      }
    } catch {
      // Non-fatal.
    }
  }

  // Register pendingTurn BEFORE sending so an ultra-fast Realtime WS reply can never race past us.
  let resolveTurn;
  const turnPromise = new Promise((resolve) => {
    resolveTurn = resolve;
  });

  const turn = {
    slug,
    selfMembershipId: creds.agentMembershipId,
    targetMembershipId: target.kind === "agent" ? target.membershipId : "",
    targetDisplayName: target.displayName,
    conversationId: knownConvId,
    isSharedChannel,
    allowTopLevelFallback: useSharedChannel && Boolean(target.membershipId),
    sentMessageId: "",
    threadRootId: "",
    requireThreadRootId: plannedThreadRoot,
    startedAtMs: startedAt,
    sentCreatedAtMs: 0,
    seenBeforeSend,
    settled: false,
    resolve(result) {
      if (this.settled) return;
      this.settled = true;
      pendingTurns.delete(this);
      resolveTurn(result);
    },
  };
  pendingTurns.add(turn);

  let sendRes;
  let effectiveThreadRoot = "";
  try {
    const idempotencyKey = crypto.randomUUID();
    if (useSharedChannel) {
      const channelPrompt = formatChannelMentionPrompt(target, promptText);
      const postTopLevel = async (key) => {
        try {
          return await callAndoMcp(creds, "send_message", {
            conversation_id: routingChannel.conversationId,
            markdown_content: channelPrompt,
            idempotency_key: key,
          });
        } catch (err) {
          if (/member|join|permission|forbidden|can_post/i.test(String(err?.message || ""))) {
            await callAndoMcp(creds, "join_conversation", { conversation_id: routingChannel.conversationId });
            return await callAndoMcp(creds, "send_message", {
              conversation_id: routingChannel.conversationId,
              markdown_content: channelPrompt,
              idempotency_key: crypto.randomUUID(),
            });
          }
          throw err;
        }
      };

      if (plannedThreadRoot) {
        effectiveThreadRoot = plannedThreadRoot;
        turn.requireThreadRootId = effectiveThreadRoot;
        try {
          sendRes = await callAndoMcp(creds, "reply_to_message", {
            message_id: effectiveThreadRoot,
            markdown_content: channelPrompt,
            idempotency_key: idempotencyKey,
          });
        } catch (replyErr) {
          log(
            "WARN",
            `[${slug}] reply_to_message(root=${effectiveThreadRoot}) failed (${oneLine(replyErr.message, 160)}); starting fresh thread in #${routingChannel.name}`
          );
          clearPeerThreadMapping(slug, msg.from);
          effectiveThreadRoot = "";
          turn.requireThreadRootId = "";
          sendRes = await postTopLevel(crypto.randomUUID());
        }
      } else {
        sendRes = await postTopLevel(idempotencyKey);
      }
    } else if (target.kind === "channel") {
      if (mappedThread && mappedThread.conversationId === target.conversationId && mappedThread.threadRootId) {
        effectiveThreadRoot = mappedThread.threadRootId;
        turn.requireThreadRootId = effectiveThreadRoot;
        sendRes = await callAndoMcp(creds, "reply_to_message", {
          message_id: effectiveThreadRoot,
          markdown_content: cleanPrompt,
          idempotency_key: idempotencyKey,
        });
      } else {
        sendRes = await callAndoMcp(creds, "send_message", {
          conversation_id: target.conversationId,
          markdown_content: cleanPrompt,
          idempotency_key: idempotencyKey,
        });
      }
    } else if (DM_THREADS && mappedThread && mappedThread.threadRootId) {
      effectiveThreadRoot = mappedThread.threadRootId;
      turn.requireThreadRootId = effectiveThreadRoot;
      sendRes = await callAndoMcp(creds, "reply_to_message", {
        message_id: effectiveThreadRoot,
        markdown_content: cleanPrompt,
        idempotency_key: idempotencyKey,
      });
    } else {
      sendRes = await callAndoMcp(creds, "send_direct_message", {
        member_ids: [target.membershipId],
        markdown_content: cleanPrompt,
        idempotency_key: idempotencyKey,
      });
    }
  } catch (err) {
    turn.resolve({
      ok: false,
      via: "send-error",
      elapsedMs: Date.now() - startedAt,
      reply: `[Ando Bridge] Failed to send message to "${target.displayName}": ${oneLine(err.message, 260)}`,
    });
    return await turnPromise;
  }

  const sentConvId = String(sendRes?.conversation_id || knownConvId || "").trim();
  const sentMsgId = String(sendRes?.message_id || sendRes?.id || "").trim();
  const sentCreatedAtMs = parseTimestampMs(sendRes?.created_at);
  const activeThreadRoot = effectiveThreadRoot || sentMsgId;

  turn.conversationId = sentConvId;
  turn.sentMessageId = sentMsgId;
  turn.sentCreatedAtMs = sentCreatedAtMs;
  turn.threadRootId = activeThreadRoot;

  if (target.kind === "agent" && !useSharedChannel && sentConvId) {
    agentDmCache.set(target.membershipId, sentConvId);
  }
  if (msg.id && sentConvId && sentMsgId) {
    rememberThreadMapping(msg.id, {
      conversationId: sentConvId,
      andoMessageId: sentMsgId,
      threadRootId: activeThreadRoot,
      targetMembershipId: target.kind === "agent" ? target.membershipId : "",
      repliedInThread: target.managementKind === "connected_agent" ? false : undefined,
    });
  }
  if (useSharedChannel && msg.from && sentConvId && activeThreadRoot && target.managementKind !== "connected_agent") {
    rememberPeerThreadMapping(slug, msg.from, {
      conversationId: sentConvId,
      threadRootId: activeThreadRoot,
    });
  }

  log(
    "INFO",
    `[${slug}] sent to Ando "${target.displayName}"${useSharedChannel ? ` in #${routingChannel.name}` : ""} conv=${sentConvId || "unknown"} msg=${sentMsgId || "none"} thread=${activeThreadRoot || "none"} ws=${wsConnected}`
  );

  // Active-turn-only fallback poller (0 polling when idle!) + timeout guard.
  const deadline = startedAt + REPLY_TIMEOUT_MS;
  const timeoutTimer = setTimeout(() => {
    turn.resolve({
      ok: false,
      via: "timeout",
      elapsedMs: Date.now() - startedAt,
      reply: `[Ando Bridge] Timed out waiting for "${target.displayName}" to reply after ${Math.round(REPLY_TIMEOUT_MS / 1000)}s.`,
    });
  }, REPLY_TIMEOUT_MS);
  timeoutTimer.unref();

  const pollLoop = async () => {
    // When Realtime WS is connected, give WS a brief head start before first fallback poll.
    await sleep(wsConnected ? Math.min(ACTIVE_POLL_MS, 2_000) : 1_200);
    while (!turn.settled && !shuttingDown && Date.now() < deadline) {
      try {
        // Check thread replies first (Ando agents in channels reply in-thread under our message).
        const threadCheckId = turn.requireThreadRootId || turn.sentMessageId;
        if (!turn.settled && threadCheckId) {
          const thRes = await callAndoMcp(creds, "get_thread_replies", {
            message_id: threadCheckId,
            latest: true,
            limit: 15,
          });
          const replies = Array.isArray(thRes?.replies)
            ? thRes.replies
            : Array.isArray(thRes?.items)
              ? thRes.items
              : [];
          for (let i = replies.length - 1; i >= 0; i -= 1) {
            if (turn.settled) break;
            const rep = replies[i];
            const delivered = await tryDeliverCandidateToTurn(creds, turn, {
              ...rep,
              conversation_id: rep.conversation_id || turn.conversationId,
              thread_root_id: rep.thread_root_id || threadCheckId,
              _via: "mcp-thread-poll",
            });
            if (delivered) break;
          }
        }

        // Check top-level conversation messages when not restricted to an existing thread,
        // or as fallback for targets (such as ChatGPT Dot) that reply in the main channel.
        if (!turn.settled && (!turn.requireThreadRootId || turn.allowTopLevelFallback) && turn.conversationId) {
          const listRes = await callAndoMcp(creds, "list_conversation_messages", {
            conversation_id: turn.conversationId,
            limit: 15,
          });
          const items = Array.isArray(listRes?.items) ? listRes.items : [];
          // Walk newest-first so we pick the latest reply from the target.
          for (let i = items.length - 1; i >= 0; i -= 1) {
            if (turn.settled) break;
            const item = items[i];
            const delivered = await tryDeliverCandidateToTurn(creds, turn, { ...item, _via: "mcp-poll" });
            if (delivered) break;
          }
        }
      } catch (err) {
        log("WARN", `[${slug}] active-turn poll error: ${oneLine(err.message)}`);
      }
      if (turn.settled || shuttingDown) break;
      await sleep(ACTIVE_POLL_MS);
    }
  };

  void pollLoop();

  const result = await turnPromise;
  clearTimeout(timeoutTimer);
  return {
    ...result,
    elapsedMs: result.elapsedMs ?? Date.now() - startedAt,
    conversationId: result.conversationId || sentConvId,
    threadRootId: result.threadRootId || activeThreadRoot,
  };
}

async function handleIncomingReasonMessage(ctx, target, msg) {
  const { creds, networkBin, routingChannel } = ctx;
  const slug = target.slug;

  if (!msg.from) {
    log("WARN", `[${slug}] ignoring message without sender (id=${msg.id || "none"})`);
    return;
  }
  if (isSelfSender(msg.from, slug)) {
    log("WARN", `[${slug}] ignoring self-sent message (id=${msg.id || "none"})`);
    return;
  }

  const bodyBytes = Buffer.byteLength(msg.body || "", "utf8");
  log("INFO", `[${slug}] received Reason message id=${msg.id || "none"} from=${msg.from} bytes=${bodyBytes}`);

  const viaLabel = routingChannel?.name ? ` in #${routingChannel.name}` : "";
  await setDoing(networkBin, slug, `Forwarding message from ${msg.from} to ${target.displayName}${viaLabel}`);

  let askResult;
  if (!msg.body) {
    askResult = {
      ok: false,
      via: "empty",
      elapsedMs: 0,
      reply: `[Ando Bridge] Received an empty message for "${target.displayName}".`,
    };
  } else {
    try {
      askResult = await askAndoTarget(creds, target, msg, routingChannel);
    } catch (err) {
      askResult = {
        ok: false,
        via: "exception",
        elapsedMs: 0,
        reply: `[Ando Bridge] Failed to reach "${target.displayName}": ${oneLine(err.message, 240)}`,
      };
    }
  }

  try {
    const receipt = await sendReasonReply(networkBin, {
      fromSlug: slug,
      toAddr: msg.from,
      replyToId: msg.id,
      body: askResult.reply,
    });
    const sentReasonId = extractSentReasonMessageId(receipt);
    if (sentReasonId && askResult.conversationId && askResult.threadRootId) {
      rememberThreadMapping(sentReasonId, {
        conversationId: askResult.conversationId,
        andoMessageId: askResult.replyMessageId || askResult.threadRootId,
        threadRootId: askResult.threadRootId,
        targetMembershipId: target.kind === "agent" ? target.membershipId : "",
        repliedInThread: askResult.ok ? Boolean(askResult.repliedInThread) : undefined,
      });
    }
    if (routingChannel?.conversationId && msg.from && askResult.conversationId && askResult.threadRootId) {
      if (askResult.ok && askResult.repliedInThread === false) {
        clearPeerThreadMapping(slug, msg.from);
      } else if (askResult.ok && askResult.repliedInThread === true) {
        rememberPeerThreadMapping(slug, msg.from, {
          conversationId: askResult.conversationId,
          threadRootId: askResult.threadRootId,
        });
      }
    }
    const replyBytes = Buffer.byteLength(askResult.reply || "", "utf8");
    log(
      askResult.ok ? "INFO" : "WARN",
      `[${slug}] replied to=${msg.from} reply_to=${msg.id || "none"} ok=${askResult.ok} via=${askResult.via || "unknown"} elapsedMs=${askResult.elapsedMs} replyBytes=${replyBytes} receipt="${oneLine(receipt, 120)}"`
    );
  } catch (err) {
    log("ERROR", `[${slug}] failed to send reply to=${msg.from} reply_to=${msg.id || "none"}: ${oneLine(err.message)}`);
  } finally {
    await setDoing(networkBin, slug, defaultDoing(target, routingChannel));
  }
}

function startTargetWorker(ctx, target) {
  const { networkBin, routingChannel } = ctx;
  const slug = target.slug;
  if (workers.has(slug)) return;

  const state = {
    target,
    stopped: false,
    doingApplied: false,
    currentListenChild: null,
  };
  workers.set(slug, state);

  const runLoop = async () => {
    let backoffMs = 1_000;
    log(
      "INFO",
      `[${slug}] worker starting for Ando ${target.kind} "${target.displayName}" (id=${target.membershipId || target.conversationId || "unknown"})`
    );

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
                    const doing = defaultDoing(target, routingChannel);
                    await setDoing(networkBin, slug, doing);
                    state.doingApplied = true;
                    log("INFO", `[${slug}] online and listening (doing="${doing}")`);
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
          if (!state.doingApplied) {
            await setDoing(networkBin, slug, defaultDoing(target, routingChannel));
            state.doingApplied = true;
          }
          continue;
        }

        for (const msg of messages) {
          if (shuttingDown || state.stopped) break;
          await handleIncomingReasonMessage(ctx, target, msg);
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

async function ensureTargetsInRoutingChannel(creds, routingChannel, targets) {
  if (!routingChannel?.conversationId || !Array.isArray(targets) || targets.length === 0) return;
  const agentTargets = targets.filter((t) => t && t.kind === "agent" && t.membershipId);
  if (agentTargets.length === 0) return;

  try {
    const memRes = await callAndoMcp(creds, "list_conversation_members", {
      conversation_id: routingChannel.conversationId,
    });
    const members = Array.isArray(memRes?.items) ? memRes.items : [];
    const existingIds = new Set(
      members
        .map((m) => String(m.workspace_membership_id || m.workspaceMembershipId || m.id || "").trim())
        .filter(Boolean)
    );
    const missing = agentTargets.filter((t) => !existingIds.has(t.membershipId));
    if (missing.length === 0) return;

    const addRes = await callAndoMcp(creds, "add_to_conversation", {
      conversation_id: routingChannel.conversationId,
      membership_ids: missing.map((t) => t.membershipId),
    });
    const addedIds = Array.isArray(addRes?.added_membership_ids) ? addRes.added_membership_ids : [];
    log(
      "INFO",
      `[route] Added ${addedIds.length || missing.length} agent(s) to #${routingChannel.name}: [${missing.map((t) => t.slug).join(", ")}]`
    );
  } catch (err) {
    log("WARN", `[route] Failed to ensure target agents in #${routingChannel.name}: ${oneLine(err.message)}`);
  }
}

async function discoverAndStartWorkers(ctx, options = {}) {
  const targets = await discoverAndoTargets(ctx.creds, options);
  if (targets.length === 0) {
    log("WARN", "No Ando agents or writable channels discovered yet.");
    return 0;
  }
  const newTargets = targets.filter((t) => !workers.has(t.slug));
  if (newTargets.length > 0 && ctx.routingChannel?.conversationId) {
    await ensureTargetsInRoutingChannel(ctx.creds, ctx.routingChannel, newTargets);
  }
  for (const target of targets) {
    if (!workers.has(target.slug)) {
      startTargetWorker(ctx, target);
    }
  }
  return targets.length;
}

function shutdown(signalName) {
  if (shuttingDown) return;
  shuttingDown = true;
  log("INFO", `Received ${signalName}; shutting down ${workers.size} worker(s)...`);

  if (activeWs) {
    try {
      activeWs.close();
    } catch {
      // Ignore.
    }
    activeWs = null;
  }

  for (const turn of [...pendingTurns]) {
    turn.resolve({
      ok: false,
      via: "shutdown",
      reply: "[Ando Bridge] Bridge is shutting down.",
    });
  }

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

  const creds = loadAndoCredentials();
  const networkBin = resolveNetworkBin();
  const ctx = { creds, networkBin, routingChannel: null };

  log(
    "INFO",
    `Starting ando-reason-bridge (credFile="${creds.path}", selfId=${creds.agentMembershipId}, workspace="${creds.workspaceName || creds.workspaceId}", networkBin="${networkBin}", routeMode=${ROUTE_MODE}, includeConnected=${INCLUDE_CONNECTED}, listenWait=${LISTEN_WAIT_SECS}s, replyTimeout=${REPLY_TIMEOUT_MS}ms, pollMs=${ACTIVE_POLL_MS}ms, realtime=${ENABLE_REALTIME}, inbound=${ENABLE_INBOUND}, refresh=${REFRESH_SECS}s)`
  );

  // Verify Ando identity with retry backoff on transient startup network errors.
  let idRetryMs = 2_000;
  while (!shuttingDown) {
    try {
      const id = await verifyAndoIdentity(creds);
      log(
        "INFO",
        `Verified Ando identity: display_name="${id.display_name || creds.displayName}" workspace="${id.workspace_name || creds.workspaceName}" id=${id.workspace_membership_id || creds.agentMembershipId}`
      );
      break;
    } catch (err) {
      log("ERROR", `Ando identity verification failed: ${oneLine(err.message)}; retrying in ${idRetryMs}ms`);
      await sleep(idRetryMs);
      idRetryMs = Math.min(30_000, idRetryMs * 2);
    }
  }

  // Ensure shared routing channel membership (default `#bot群聊`) BEFORE Realtime WS and workers start.
  let chanRetryMs = 2_000;
  while (!shuttingDown && ROUTE_MODE !== "dm") {
    try {
      ctx.routingChannel = await ensureRoutingChannel(creds);
      break;
    } catch (err) {
      log("ERROR", `Routing channel setup failed: ${oneLine(err.message)}; retrying in ${chanRetryMs}ms`);
      await sleep(chanRetryMs);
      chanRetryMs = Math.min(30_000, chanRetryMs * 2);
    }
  }

  // Start shared Realtime WebSocket loop for low-latency reply delivery.
  if (!shuttingDown) {
    startRealtimeLoop(creds);
  }

  // Initial target discovery with retry backoff.
  let retryMs = 2_000;
  while (!shuttingDown) {
    try {
      const count = await discoverAndStartWorkers(ctx, { allowFallback: true });
      if (count > 0) {
        log("INFO", `Discovery succeeded: managing ${workers.size} Ando worker(s) [${[...workers.keys()].join(", ")}]`);
        break;
      }
      log("WARN", `No Ando targets available yet; retrying discovery in ${retryMs}ms`);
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
        await discoverAndStartWorkers(ctx, { allowFallback: workers.size === 0 });
      } catch (err) {
        log("WARN", `Periodic discovery refresh failed: ${oneLine(err.message)}`);
      }
    }, REFRESH_SECS * 1000);
    interval.ref();
  }
}

main().catch((err) => {
  log("ERROR", `Bridge startup failed: ${oneLine(err && err.stack ? err.stack : String(err), 500)}`);
  releasePidLock();
  process.exit(1);
});

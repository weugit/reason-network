#!/usr/bin/env node
/**
 * Windows / Node 22+ (native WebSocket with request headers). No npm packages.
 * --set-config-stdin reads UTF-8 JSON { workerUrl, deviceToken } over a pipe.
 * --config-status and --health never echo credentials. --dry-run uses loopback
 * and a disposable directory under ./tmp, without starting a Reason session.
 */
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { spawn } from "node:child_process";
import { createHash, randomUUID, randomBytes } from "node:crypto";
import { setTimeout as sleep } from "node:timers/promises";
import { createServer } from "node:http";

const ACP_DIR = path.join(os.homedir(), ".reason", "acp");
const NETWORK_BIN = path.join(ACP_DIR, "reason-network.exe");
const WAKEUP_XX_SCRIPT = path.join(ACP_DIR, "wakeup-xx.mjs");
const WAKEUP_COOLDOWN_MS = 60_000;
const CONFIG_FILE = path.join(os.homedir(), ".config", "chatgpt-cf", "config.dpapi");
const DPAPI_ENTROPY = "reason-network-chatgpt-cf-v1";
const STATE_FILE = path.join(ACP_DIR, "chatgpt-cf-state.json");
const PID_FILE = path.join(ACP_DIR, "chatgpt-cf-bridge.pid");
const LOG_FILE = path.join(ACP_DIR, "chatgpt-cf-bridge.log");
const DEFAULT_NODE_NAME = "chatgpt-cf";
const NODE_NAME = sanitizeNodeName(process.env.RN_CHATGPT_CF_NAME || DEFAULT_NODE_NAME);
const MAX_LOG_BYTES = 5 * 1024 * 1024;
const MAX_REPLY_BYTES = 60 * 1024;
const PS = path.join(process.env.SystemRoot || "C:\\Windows", "System32", "WindowsPowerShell", "v1.0", "powershell.exe");
const children = new Set();
const runtimeSecrets = new Set();
const dryRun = process.argv[2] === "--dry-run";
const doing = configured => configured ? "ChatGPT (CF MCP) · 直连" : "ChatGPT (CF MCP) · 首次使用配置";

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
  s = s.replace(/\bwhsec_[\w+/=-]+/gi, "[REDACTED]");
  s = s.replace(/\b(?:sk|rk|pk|api|tok|crsr)[-_][A-Za-z0-9_-]{12,}\b/gi, "[REDACTED_KEY]");
  s = s.replace(
    /((?:token|secret|password|passwd|api[_-]?key|x-api-key|authorization|cookie)\s*[:=]\s*["']?)[^\s"',;}{]{6,}/gi,
    "$1[REDACTED]"
  );
  return s;
}

function log(level, message, file = LOG_FILE) {
  if (dryRun && file === LOG_FILE) return;
  const line = `${new Date().toISOString()} [${level}] [pid=${process.pid}] ${redactSecrets(message)}\n`;
  try {
    if (fs.statSync(file, { throwIfNoEntry: false })?.size >= MAX_LOG_BYTES) {
      fs.renameSync(file, file + ".1");
    }
    fs.appendFileSync(file, line, "utf8");
  } catch { /* Logging must not stop delivery. */ }
  if (!dryRun && (process.stdout.isTTY || process.argv.includes("--console"))) process.stdout.write(line);
}

function atomicWrite(file, data) {
  fs.mkdirSync(path.dirname(file), { recursive: true });
  const staging = file + "." + randomUUID() + ".tmp";
  try {
    fs.writeFileSync(staging, data + "\n", { encoding: "utf8", flag: "wx", mode: 0o600, flush: true });
    fs.renameSync(staging, file);
  } finally {
    fs.rmSync(staging, { force: true });
  }
}

function acquirePidLock(file) {
  for (let i = 0; i < 2; i++) {
    try {
      fs.writeFileSync(file, process.pid + "\n", { encoding: "utf8", flag: "wx" });
      return true;
    } catch (e) {
      if (e.code !== "EEXIST") throw e;
      const pid = Number(fs.readFileSync(file, "utf8"));
      if (Number.isSafeInteger(pid) && pid > 0) {
        try { process.kill(pid, 0); return false; }
        catch (err) { if (err.code !== "ESRCH") return false; }
      } else if (Date.now() - fs.statSync(file).mtimeMs < 5000) return false;
      fs.unlinkSync(file);
    }
  }
  return false;
}

function releasePidLock(file) {
  try {
    if (Number(fs.readFileSync(file, "utf8")) === process.pid) fs.unlinkSync(file);
  } catch { /* Already stopped. */ }
}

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
  "CURSOR_API_KEY", "CHATGPT_CF_DEVICE_TOKEN", "CHATGPT_CF_WORKER_URL",
  "OPENCODE",
  "COPILOT_CLI",
  "COPILOT_AGENT_SESSION_ID",
  "AI_AGENT",
]);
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


function runProcess(bin, args, input = null, timeout = 15000, signal) {
  return new Promise((resolve, reject) => {
    const child = spawn(bin, args, {
      cwd: os.homedir(), env: cleanEnv(), windowsHide: true, shell: false, signal,
      stdio: [input === null ? "ignore" : "pipe", "pipe", "ignore"],
    });
    children.add(child);
    const chunks = [];
    const timer = setTimeout(() => {
      child.kill();
      reject(new Error("Process timeout"));
    }, timeout);
    child.stdout.on("data", chunk => chunks.push(chunk));
    child.on("error", reject);
    child.on("close", code => {
      children.delete(child);
      clearTimeout(timer);
      if (code !== 0) reject(new Error("Child process failed"));
      else resolve(Buffer.concat(chunks).toString("utf8"));
    });
    if (child.stdin) {
      child.stdin.on("error", reject);
      child.stdin.end(input, "utf8");
    }
  });
}

// Only static PowerShell source goes in argv. Read and write bytes via pipes,
// without PowerShell's default console encoding or interpolated exception text.
function runPS(script, input, timeout) {
  return runProcess(PS, ["-NoProfile", "-NonInteractive", "-STA", "-WindowStyle", "Hidden",
    "-EncodedCommand", Buffer.from("$ErrorActionPreference='Stop'\n" + script, "utf16le").toString("base64")],
    input, timeout);
}

async function dpapi(value, protect) {
  const script = `
Add-Type -AssemblyName System.Security
$ms = New-Object System.IO.MemoryStream
[Console]::OpenStandardInput().CopyTo($ms)
$bytes = $ms.ToArray()
$entropy = [Text.Encoding]::UTF8.GetBytes('${DPAPI_ENTROPY}')
$scope = [Security.Cryptography.DataProtectionScope]::CurrentUser
try {
  ${protect ? `
  $cipher = [Security.Cryptography.ProtectedData]::Protect($bytes, $entropy, $scope)
  $out = [Text.Encoding]::ASCII.GetBytes([Convert]::ToBase64String($cipher))` : `
  $cipher = [Convert]::FromBase64String([Text.Encoding]::ASCII.GetString($bytes))
  $out = [Security.Cryptography.ProtectedData]::Unprotect($cipher, $entropy, $scope)`}
  [Console]::OpenStandardOutput().Write($out, 0, $out.Length)
} finally {
  [Array]::Clear($bytes, 0, $bytes.Length)
  [Array]::Clear($ms.GetBuffer(), 0, $ms.Length)
  $ms.Dispose()
  if ($out) { [Array]::Clear($out, 0, $out.Length) }
}`;
  const result = await runPS(script, value);
  if (!result || (protect && !/^[A-Za-z0-9+/]+={0,2}$/.test(result))) throw new Error("Invalid DPAPI output");
  return result;
}

function validateConfig(raw) {
  const url = new URL(raw.workerUrl.trim());
  const deviceToken = raw.deviceToken.trim();
  if (url.protocol !== "https:" || url.username || url.password || url.search || url.hash ||
      url.pathname !== "/" || !/^[A-Za-z0-9._~+/-]+=*$/.test(deviceToken)) throw new Error("Invalid config");
  runtimeSecrets.add(deviceToken);
  runtimeSecrets.add(Buffer.from(deviceToken).toString("base64"));
  return { workerUrl: url.origin, deviceToken };
}

async function saveConfig(raw, file = CONFIG_FILE) {
  const config = validateConfig(JSON.parse(raw.trim()));
  const json = JSON.stringify(config);
  const cipher = await dpapi(json, true);
  if (cipher.includes(config.workerUrl) || (config.deviceToken.length >= 8 && cipher.includes(config.deviceToken)) ||
      await dpapi(cipher, false) !== json) throw new Error("DPAPI verification failed");
  atomicWrite(file, cipher);
  return config;
}

async function loadConfig(file = CONFIG_FILE, env = process.env) {
  const workerUrl = env.CHATGPT_CF_WORKER_URL?.trim();
  const deviceToken = env.CHATGPT_CF_DEVICE_TOKEN?.trim();
  if (workerUrl && deviceToken) return validateConfig({ workerUrl, deviceToken });
  if (!fs.existsSync(file)) return null;
  const saved = validateConfig(JSON.parse(await dpapi(fs.readFileSync(file, "utf8").trim(), false)));
  // Never send a stored credential to a different origin via a URL-only override.
  if (workerUrl && validateConfig({ workerUrl, deviceToken: saved.deviceToken }).workerUrl !== saved.workerUrl)
    throw new Error("Device token required for new origin");
  return validateConfig({ workerUrl: saved.workerUrl, deviceToken: deviceToken || saved.deviceToken });
}

const SETUP_PS = `
Add-Type -AssemblyName System.Windows.Forms
Add-Type -AssemblyName System.Drawing
[Windows.Forms.Application]::EnableVisualStyles()
$form = New-Object Windows.Forms.Form
$form.Text = 'ChatGPT (CF MCP) · 首次使用配置'
$form.ClientSize = New-Object Drawing.Size(520, 246)
$form.StartPosition = 'CenterScreen'
$form.FormBorderStyle = 'FixedDialog'
$form.MaximizeBox = $false
$form.MinimizeBox = $false
$form.TopMost = $true
$form.Font = New-Object Drawing.Font('Microsoft YaHei UI', 9.5)
function Add-SetupField($title, $y) {
  $label = New-Object Windows.Forms.Label
  $label.SetBounds(18, $y, 480, 24)
  $label.Text = $title
  $form.Controls.Add($label)
  $field = New-Object Windows.Forms.TextBox
  $field.SetBounds(18, ($y + 26), 480, 28)
  $form.Controls.Add($field)
  return $field
}
$url = Add-SetupField 'Worker URL（https:// 开头，仅填域名）' 14
$key = Add-SetupField 'Device Token（仅当前 Windows 用户可解密）' 82
$key.UseSystemPasswordChar = $true
$info = New-Object Windows.Forms.Label
$info.SetBounds(18, 150, 480, 30)
$info.Text = '保存后继续发送当前任务。窗口将在 180 秒后关闭。'
$form.Controls.Add($info)
$ok = New-Object Windows.Forms.Button
$ok.Text = '保存'
$ok.SetBounds(310, 192, 88, 34)
$ok.Add_Click({
  if ($url.Text.Trim() -match '^https://[^/?#@ ]+/?$' -and $key.Text.Trim()) {
    $form.DialogResult = 'OK'
  } else { $info.Text = '请填写有效的 Worker URL 和 Device Token。' }
})
$cancel = New-Object Windows.Forms.Button
$cancel.Text = '取消'
$cancel.SetBounds(410, 192, 88, 34)
$cancel.DialogResult = 'Cancel'
$form.Controls.AddRange(@($ok, $cancel))
$form.AcceptButton = $ok
$form.CancelButton = $cancel
$timer = New-Object Windows.Forms.Timer
$timer.Interval = 180000
$timer.Add_Tick({ $form.Close() })
$timer.Start()
try {
  if ($form.ShowDialog() -eq 'OK') {
    $json = ConvertTo-Json -Compress -InputObject @{ workerUrl=$url.Text; deviceToken=$key.Text }
    $bytes = [Text.Encoding]::UTF8.GetBytes($json)
    [Console]::OpenStandardOutput().Write($bytes, 0, $bytes.Length)
    [Array]::Clear($bytes, 0, $bytes.Length)
  }
} finally {
  $key.Clear()
  $timer.Dispose()
  $form.Dispose()
}`;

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

function extractPerson(addr) {
  const clean = stripMachine(addr);
  const slash = clean.indexOf("/");
  return slash > 0 ? clean.slice(0, slash) : "";
}

function shouldTriggerGeminiDoorbell(bound, from) {
  if (!bound || !/^gemini-/i.test(bound)) return false;
  const senderSession = extractSessionName(from).toLowerCase();
  if (!senderSession || senderSession.startsWith("t3-") || /^grokbot-xx(?:-\d+)?$/i.test(senderSession)) return false;
  return true;
}

function triggerGeminiDoorbell({ bound, node, from, origId }, run = runProcess, scriptPath = WAKEUP_XX_SCRIPT) {
  if (!fs.existsSync(scriptPath)) return Promise.resolve(false);
  const person = extractPerson(from);
  const to = person ? `${person}/${node}` : node;
  const payload = JSON.stringify({ to, from, messageId: origId, delivery: "queued", sessionId: "" });
  return run(process.execPath, [scriptPath], payload, 15000).then(
    () => true,
    () => {
      log("WARN", `Gemini doorbell hook failed for ${bound}`);
      return false;
    }
  );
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


function unwrapT3Envelope(body) {
  const raw = body.trim();
  const plain = { prompt: raw, context: "" };
  const wrapped = /<(?:t3_code_instructions|runtime_info|workspace_folders|pull_request_linking)>/i.test(raw);
  const requests = [...raw.matchAll(/<user_request>([\s\S]*?)<\/user_request>/g)];
  let prompt = (requests.at(-1) || [...raw.matchAll(/<user_request>([\s\S]*?)<\/user_request>/gi)].at(-1))?.[1];
  if (!wrapped && !/^(?:Context handoff|Provider context handoff\.|Recovered context)/i.test(raw)) return plain;
  prompt = (prompt || raw).split(/<user_request>/i).at(-1).trim();
  let context = "";
  if (/^(?:Context handoff\b|Provider context handoff\.|Recovered context\b)/i.test(prompt)) {
    const marker = [...prompt.matchAll(/\r?\nUser message:\s*\r?\n/gi)].at(-1);
    if (marker) {
      context = condenseT3Handoff(prompt.slice(0, marker.index), 3000);
      prompt = prompt.slice(marker.index + marker[0].length).trim();
    }
  }
  const outer = raw.match(/^(route\s*[:：=]\s*\S+)\s*\r?\n(?=<)/i);
  if (outer && !/^(?:\/|route\s*[:：=])/i.test(prompt)) prompt = outer[1] + "\n" + prompt;
  return { prompt, context };
}

const validRoute = name => /^[a-z0-9_-]{1,32}$/.test(name) && redactSecrets(name) === name;
const agentRoute = name => typeof name === "string" && /^[a-z0-9][a-z0-9_-]{0,31}$/.test(name);
// Reason CLI normalizes punctuation in --as before opening its inbox.
const cliName = route => route.replace(/[-_]+/g, "-").replace(/-$/, "");
const validId = id => typeof id === "string" && id !== "__proto__" && /^[\w][\w.:-]{0,99}$/.test(id);
const validSender = from => typeof from === "string" && from.length <= 128 &&
  /^[\w.][\w.-]*(?:\/[\w.-]+)?(?:@[\w.-]+)?$/.test(from);
const newThread = () => "thr_" + randomUUID();

function parseTask(body, session, status, bound) {
  let { prompt, context } = unwrapT3Envelope(body);
  const control = prompt.match(/^\/(status|route|help|new)(?:\s+([\s\S]*))?$/i);
  if (control) {
    const arg = (control[2] || "").trim();
    switch (control[1].toLowerCase()) {
      case "help":
        if (bound) return { local: "/status 查看连接状态\n/new [正文] 开启新对话\n固定路由 " + bound };
        return { local: "/status 查看连接状态\n/route [名称] 查看或设置默认路由\nroute:deep 正文 仅本次使用 deep\n/new [正文] 开启新对话，保留默认路由\n/help 查看帮助" };
      case "status":
        return { local: `ChatGPT (CF MCP) · ${status}\n当前路由 ${session.route}` };
      case "route":
        if (bound) return { local: "固定路由 " + bound };
        if (arg && !validRoute(arg)) return { local: "路由名限 1–32 个小写字母、数字、下划线或连字符。" };
        if (arg) session.route = arg;
        return { local: "当前路由 " + session.route };
      case "new":
        session.thread = newThread();
        session.fresh = true;
        if (!arg) return { local: "已开启新对话，当前路由 " + session.route };
        prompt = arg;
        break;
    }
  }
  const prefix = prompt.match(/^route\s*[:：=]\s*(\S+)(?:\s+|$)/i);
  const route = prefix ? prefix[1] : session.route;
  if (bound && route !== bound) return { local: "固定路由 " + bound };
  if (prefix) prompt = prompt.slice(prefix[0].length).trim();
  if ((!bound && !validRoute(route)) || !prompt) return { local: "请输入有效路由和任务正文，使用 /help 查看帮助。" };
  const text = context && !session.fresh ? `${prompt}\n\n---\n[Recent thread context]\n${context}` : prompt;
  return { route, text: redactSecrets(text) };
}

async function sendReasonReply({ sender, origId, node = NODE_NAME }, body, run = runProcess) {
  if (!validSender(sender) || !validId(origId) || (node !== NODE_NAME && !agentRoute(node))) throw new Error("Invalid local recipient");
  // Use listen --as's stable session key. Reason resolves its current (possibly suffixed) address.
  await run(NETWORK_BIN, ["send", sender, "--from", "cli:" + node, "--reply-to", origId, "-"],
    truncateUtf8Bytes(redactSecrets(body), MAX_REPLY_BYTES), 30000);
}

function readState(file) {
  if (!fs.existsSync(file)) return { lastSeq: 0, active: {}, completed: {}, sessions: {} };
  const state = JSON.parse(fs.readFileSync(file, "utf8"));
  if (!Number.isSafeInteger(state.lastSeq) || state.lastSeq < 0 || !state.active ||
      !state.sessions || !state.completed) throw new Error("Invalid bridge state");
  return state;
}

function auth(config) {
  return { Authorization: "Bearer " + config.deviceToken };
}

async function getWorker(config, endpoint, payload) {
  const response = await fetch(config.workerUrl + endpoint, {
    redirect: "manual", signal: AbortSignal.timeout(15000),
    headers: endpoint === "/healthz" ? {} : auth(config),
    ...(payload && { method: "POST", headers: { ...auth(config), "Content-Type": "application/json" }, body: JSON.stringify(payload) }),
  });
  if (!response.ok) {
    await response.body?.cancel();
    throw new Error("HTTP " + response.status);
  }
  return response.json();
}

async function fetchReplies(config, since) {
  const result = await getWorker(config, "/bridge/messages?since_seq=" + since);
  const rows = Array.isArray(result) ? result : result.messages ?? result.replies;
  if (!Array.isArray(rows)) throw new Error("Invalid message list");
  return { rows, more: result.has_more, cursor: result.next_seq };
}

async function health(config) {
  const result = await getWorker(config, "/healthz");
  if (result?.ok !== true) throw new Error("Worker unhealthy");
  await fetchReplies(config, 0);
}

function connect(config) {
  const url = new URL("/bridge/ws", config.workerUrl);
  url.protocol = url.protocol === "https:" ? "wss:" : "ws:";
  return new WebSocket(url, { headers: auth(config) });
}

// The local sender and original ID are authoritative. The server can only
// answer known requests. Serialize replay and pushes to deduplicate races.
class Bridge {
  constructor(file, deliver, settings = {}) {
    this.file = file;
    this.state = readState(file);
    this.deliver = deliver;
    this.heartbeat = settings.heartbeat ?? 30000;
    this.minimumDelay = settings.minimumDelay ?? 1000;
    this.setup = settings.setup ?? firstUse;
    this.wakeup = settings.wakeup ?? (dryRun ? null : triggerGeminiDoorbell);
    this.wakeupCooldownMs = settings.wakeupCooldownMs ?? WAKEUP_COOLDOWN_MS;
    this.wakeupLastAt = new Map();
    this.controller = new AbortController();
    this.config = null;
    this.ready = false;
    this.queue = Promise.resolve();
    this.inFlight = new Map();
    this.failedReplies = new Map();
  }

  save() {
    atomicWrite(this.file, JSON.stringify(this.state));
  }

  start(config) {
    if (!config || this.config) return;
    const scope = createHash("sha256").update(NODE_NAME + "\n" + config.workerUrl).digest("hex");
    if (this.state.scope && this.state.scope !== scope) {
      // Retain inactive origins for a subsequent switch back, never send their queued prompts elsewhere.
      const { inactive = {}, ...previous } = this.state;
      inactive[previous.scope] = previous;
      this.state = inactive[scope] || { lastSeq: 0, active: {}, completed: {}, sessions: {} };
      delete inactive[scope];
      this.state.inactive = inactive;
    }
    this.state.scope = scope;
    this.config = config;
    this.running = this.supervise();
  }

  async incoming({ id: origId, from, body, replyTo }, bound) {
    const node = bound ? cliName(bound) : NODE_NAME;
    if (!validId(origId) || !validSender(from) || isSelfSender(from, node) ||
        redactSecrets(origId) !== origId || redactSecrets(from) !== from) return;
    const id = bound ? "cf_" + createHash("sha256").update(bound + "\n" + origId).digest("hex") : origId;
    const state = this.state;
    if (Object.hasOwn(state.active, id) || Object.hasOwn(state.completed, id)) return;
    const peer = (bound ? bound + ":" : "") + from.toLowerCase();
    if (peer === "__proto__") return;
    const session = Object.hasOwn(state.sessions, peer) ? state.sessions[peer] : { thread: newThread(), route: bound || "default" };
    const status = !this.config ? "未配置" : this.ready ? "已连接" : "正在连接";
    const task = parseTask(body, session, status, bound);
    const target = { sender: from, origId, node };
    if (task.local) {
      state.sessions[peer] = session;
      this.save();
      return this.deliver(target, task.local);
    }
    if (!this.config) {
      this.setupPromise ??= this.setup().finally(() => { this.setupPromise = null; });
      const config = await this.setupPromise;
      if (!config) return this.deliver(target, "尚未完成配置。请在本机运行 start-chatgpt-cf-bridge.ps1 -Setup 后重试。");
      this.start(config);
      if (state !== this.state) return this.incoming({ id: origId, from, body, replyTo }, bound);
      // The first-use dialog may have registered the credential after parsing this prompt.
      task.text = redactSecrets(task.text);
    }
    const frame = {
      type: "enqueue_message", message_id: id, thread_id: session.thread, from,
      route: task.route, text: task.text, hints: {},
    };
    if (validId(replyTo) && !session.fresh && redactSecrets(replyTo) === replyTo) frame.reply_to = replyTo;
    // Retry the same message_id after a dropped acknowledgement, even across process restarts.
    const pending = await dpapi(JSON.stringify(frame), true);
    session.fresh = false;
    state.sessions[peer] = session;
    state.active[id] = { ...target, pending };
    this.save();
    this.flush(id, frame);
    if (this.wakeup && shouldTriggerGeminiDoorbell(bound, from)) {
      const now = Date.now();
      const prev = this.wakeupLastAt.get(bound) || 0;
      if (now - prev >= this.wakeupCooldownMs) {
        this.wakeupLastAt.set(bound, now);
        void Promise.resolve(this.wakeup({ bound, node, from, origId })).catch(() => {});
      }
    }
  }

  flush(id, frame) {
    if (!this.ready || this.inFlight.has(id) || !this.state.active[id]?.pending) return;
    this.inFlight.set(id, Date.now());
    this.ws.send(JSON.stringify(frame));
  }

  async receive(frame, ws) {
    if (frame?.type === "error") throw new Error("Worker rejected a frame");
    const id = frame?.message_id;
    if (!validId(id)) return;
    const { active, completed } = this.state;
    const target = Object.hasOwn(active, id) ? active[id] : null;
    if (frame.type === "ack" && frame.status === "queued") {
      if (target?.pending) {
        delete target.pending;
        this.inFlight.delete(id);
        this.save();
      }
      return;
    }
    if (!["reply", "reply_message"].includes(frame.type)) return;
    const text = frame.reply_text ?? frame.text;
    if (typeof text !== "string" || !text.trim()) return;
    if (target) {
      try {
        await this.deliver(target, text);
      } catch {
        if (this.ws === ws) {
          this.inFlight.delete(id);
          this.failedReplies.set(id, frame);
          log("WARN", `Reason reply failed for cli:${target.node || NODE_NAME} (message ${id}), retrying on heartbeat`);
        }
        return;
      }
      this.failedReplies.delete(id);
      delete active[id];
      this.inFlight.delete(id);
      completed[id] = Date.now();
      for (const key of Object.keys(completed)) {
        if (completed[key] < Date.now() - 7 * 86400000) delete completed[key];
      }
    } else if (!Object.hasOwn(completed, id)) return;
    const seq = Number(frame.seq);
    // Keep failed replies replayable across restarts even if later deliveries succeed.
    if (!this.failedReplies.size && Number.isSafeInteger(seq) && seq > this.state.lastSeq) this.state.lastSeq = seq;
    this.save();
    if (ws.readyState === WebSocket.OPEN) ws.send(JSON.stringify({ type: "reply_ack", message_id: id }));
  }

  async sync(ws) {
    let since = this.state.lastSeq;
    do {
      const { rows, more, cursor } = await fetchReplies(this.config, since);
      for (const row of rows) {
        if (this.ws !== ws) return;
        await this.receive(row, ws);
      }
      if (!more) break;
      const next = Number(cursor ?? rows.at(-1)?.seq);
      if (!Number.isSafeInteger(next) || next <= since) throw new Error("Invalid replay cursor");
      since = next;
    } while (this.ws === ws);
    if (this.ws !== ws) return;
    this.ready = true;
    log("INFO", "Worker connected and replay complete");
    for (const [id, item] of Object.entries(this.state.active)) {
      if (this.ws !== ws) return;
      if (!item.pending) continue;
      const frame = JSON.parse(await dpapi(item.pending, false));
      if (this.ws === ws) this.flush(id, frame);
    }
  }

  connection() {
    const ws = this.ws = connect(this.config);
    return new Promise(resolve => {
      let awaitingPong = false;
      let interval;
      const deadline = setTimeout(finish, 15000);
      const bridge = this;
      function finish() {
        if (bridge.ws !== ws) return;
        clearTimeout(deadline);
        clearInterval(interval);
        bridge.ready = false;
        bridge.ws = null;
        bridge.inFlight.clear();
        bridge.failedReplies.clear();
        bridge.controller.signal.removeEventListener("abort", finish);
        try { ws.close(); } catch { /* Already closed. */ }
        resolve();
      }
      const enqueue = work => {
        this.queue = this.queue.then(async () => {
          if (this.ws === ws) await work();
        }).catch(() => {
          log("WARN", "Worker sync failed, retrying from saved cursor");
          finish();
        });
      };
      this.controller.signal.addEventListener("abort", finish);
      ws.onerror = ws.onclose = finish;
      ws.onopen = () => {
        if (this.ws !== ws) return;
        clearTimeout(deadline);
        interval = setInterval(() => {
          if (awaitingPong || [...this.inFlight.values()].some(t => Date.now() - t > 30000)) return finish();
          awaitingPong = true;
          ws.send("ping");
          for (const [id, frame] of this.failedReplies) {
            enqueue(() => this.failedReplies.has(id) && this.receive(frame, ws));
          }
        }, this.heartbeat);
        enqueue(() => this.sync(ws));
      };
      ws.onmessage = ({ data }) => {
        if (data === "pong") { awaitingPong = false; return; }
        enqueue(() => this.receive(JSON.parse(data), ws));
      };
    });
  }

  async supervise() {
    const { signal } = this.controller;
    let delay = this.minimumDelay;
    while (!signal.aborted) {
      const start = Date.now();
      try { await this.connection(); } catch { log("WARN", "WebSocket connection failed"); }
      if (signal.aborted) break;
      if (Date.now() - start >= 60000) delay = this.minimumDelay;
      log("WARN", `Worker disconnected, reconnect in ${delay} ms`);
      await sleep(delay, null, { signal }).catch(() => {});
      delay = Math.min(delay * 2, 60000);
    }
  }

  async stop() {
    this.controller.abort();
    await this.running;
    await this.queue;
  }
}

async function firstUse() {
  try {
    const existing = await loadConfig();
    if (existing) return existing;
    const input = await runPS(SETUP_PS, null, 190000);
    if (!input) return null;
    const config = validateConfig(JSON.parse(input));
    await health(config);
    await saveConfig(input);
    return config;
  } catch {
    log("WARN", "First-use setup failed. Use -Setup to check Worker configuration.");
    return null;
  }
}

async function listen(bridge, agent, signal = bridge.controller.signal) {
  const route = agent?.route;
  const node = route ? cliName(route) : NODE_NAME;
  const updateDoing = () => runProcess(NETWORK_BIN, [
    "hook", "cli", "doing", "--session", node, "--doing",
    agent ? agent.display_name + " · CF MCP" : doing(!!bridge.config),
  ], null, 10000).catch(() => log("WARN", "Could not update Reason session status"));
  let delay = 1000;
  while (!signal.aborted) {
    const timer = setTimeout(updateDoing, 600);
    try {
      const output = await runProcess(NETWORK_BIN, ["listen", "--as", route || NODE_NAME, "--wait", "300"], null, 330000, signal);
      clearTimeout(timer);
      delay = 1000;
      for (const message of parseListenMessages(output)) {
        if (signal.aborted) break;
        const configured = !!bridge.config;
        try { await bridge.incoming(message, route); }
        catch { log("ERROR", "Local message handling failed"); }
        if (!configured && bridge.config) await updateDoing();
      }
    } catch {
      clearTimeout(timer);
      if (signal.aborted) break;
      log("WARN", `Reason listen failed, retrying in ${delay} ms`);
      await sleep(delay, null, { signal }).catch(() => {});
      delay = Math.min(30000, delay * 2);
    }
  }
}

async function syncAgents(bridge, running, start = listen, end = node =>
  runProcess(NETWORK_BIN, ["hook", "cli", "session-end", "--session", node], null, 10000).catch(() => {})) {
  const { agents } = await getWorker(bridge.config, "/bridge/agents");
  if (!Array.isArray(agents) || bridge.controller.signal.aborted) return;
  const wanted = new Map();
  const names = new Set([NODE_NAME]);
  for (const agent of agents) {
    if (!agentRoute(agent.route) || agent.route === "default" || typeof agent.display_name !== "string") continue;
    const name = cliName(agent.route);
    if (names.has(name)) {
      log("WARN", "Skipped conflicting Reason session for route " + agent.route);
      continue;
    }
    names.add(name);
    wanted.set(agent.route, agent);
  }
  for (const [route, current] of running) {
    if (wanted.get(route)?.display_name === current.display_name) continue;
    current.controller.abort();
    await current.done;
    await end(cliName(route));
    running.delete(route);
  }
  for (const [route, agent] of wanted) {
    if (running.has(route) || bridge.controller.signal.aborted) continue;
    const controller = new AbortController();
    const done = start(bridge, agent, controller.signal);
    running.set(route, { display_name: agent.display_name, controller, done });
  }
}

async function watchAgents(bridge) {
  const running = new Map();
  const { signal } = bridge.controller;
  while (!signal.aborted) {
    if (bridge.ready) {
      try { await syncAgents(bridge, running); }
      catch { log("WARN", "Agent refresh failed, retaining current listeners"); }
    }
    await sleep(bridge.ready ? 15000 : 1000, null, { signal }).catch(() => {});
  }
  for (const item of running.values()) item.controller.abort();
}

async function createInvite(config, [route, ...args]) {
  if (!config || !agentRoute(route) || cliName(route) === NODE_NAME || args.length % 2) throw new Error("Invalid invite");
  const payload = { route };
  for (let i = 0; i < args.length; i += 2) {
    const value = args[i + 1];
    if (args[i] === "--name" && value.trim() && !/[\x00-\x1f\x7f]/.test(value)) payload.display_name = value;
    else if (args[i] === "--kind" && ["grokbot", "gemini", "custom"].includes(value)) payload.kind = value;
    else throw new Error("Invalid option");
  }
  const i = await getWorker(config, "/bridge/invites", payload);
  const url = new URL(i.invite_url);
  if (i.route !== route || url.origin !== config.workerUrl || !/^\/invite\/[\w-]{43}$/.test(url.pathname) ||
      url.href !== config.workerUrl + url.pathname || i.redeem_url !== url.href + "/redeem") throw new Error("Invalid invitation");
  return `请接入 Reason 节点 ${route}，在 ${new Date(i.expires_at).toISOString()} 前完成一次性兑换。
接入说明 ${url.href}
请在安全环境中 POST ${i.redeem_url}，无需主人口令。禁止打印响应或在聊天中回传任何凭据。
将 api_key 直接存入密钥管理器，配置 ${config.workerUrl}/mcp 的 Authorization: Bearer <api_key>。
有 HTTPS 接收端时用 wake_me 设置通知。调用 get_pending_messages 查收，用 reply_message 回复。`;
}

async function main() {
  const flag = process.argv[2];
  if (flag === "--create-invite") {
    console.log(await createInvite(await loadConfig(CONFIG_FILE, {}), process.argv.slice(3)));
    return;
  }
  if (process.argv.length > 3) throw new Error("Unexpected arguments");
  if (dryRun) return selfTest();
  if (flag === "--set-config-stdin") {
    if (process.stdin.isTTY) throw new Error("Pipe required");
    const chunks = [];
    for await (const chunk of process.stdin) chunks.push(chunk);
    await saveConfig(Buffer.concat(chunks).toString("utf8"));
    console.log("CONFIG SAVED (DPAPI CurrentUser)");
    return;
  }
  if (flag === "--config-status" || flag === "--health") {
    const config = await loadConfig();
    if (!config) {
      console.log("CONFIG MISSING");
      process.exitCode = 1;
    } else if (flag === "--config-status") {
      const env = process.env.CHATGPT_CF_DEVICE_TOKEN?.trim() || process.env.CHATGPT_CF_WORKER_URL?.trim();
      console.log(env ? "CONFIG OK (environment override)" : "CONFIG OK (DPAPI CurrentUser)");
    } else {
      await health(config);
      console.log("HEALTH OK (/healthz + authenticated /bridge/messages)");
    }
    return;
  }
  if (flag && flag !== "--console") throw new Error("Unknown option");
  fs.accessSync(NETWORK_BIN);
  if (!acquirePidLock(PID_FILE)) return;
  process.on("exit", () => releasePidLock(PID_FILE));
  const bridge = new Bridge(STATE_FILE, sendReasonReply);
  function shutdown() {
    void bridge.stop();
    for (const child of children) child.kill();
    setTimeout(() => process.exit(0), 1500).unref();
  }
  for (const signal of ["SIGTERM", "SIGINT", "SIGHUP"]) process.on(signal, shutdown);
  try { bridge.start(await loadConfig()); }
  catch { log("WARN", "Cannot read config, use -Setup"); }
  log("INFO", doing(!!bridge.config));
  await Promise.all([listen(bridge), watchAgents(bridge)]);
}

// Minimal loopback-only RFC 6455 fixture for the native client. Decode masked
// frames across arbitrary TCP chunk boundaries. No network other than loopback.
function mockSocket(req, socket, head, onText) {
  const accept = createHash("sha1").update(req.headers["sec-websocket-key"] +
    "258EAFA5-E914-47DA-95CA-C5AB0DC85B11").digest("base64");
  socket.write("HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n" +
    "Sec-WebSocket-Accept: " + accept + "\r\n\r\n");
  const send = data => {
    const payload = Buffer.from(typeof data === "string" ? data : JSON.stringify(data));
    const prefix = payload.length < 126 ? Buffer.from([129, payload.length]) :
      Buffer.from([129, 126, payload.length >> 8, payload.length & 255]);
    socket.write(Buffer.concat([prefix, payload]));
  };
  let pending = Buffer.alloc(0);
  function decode(chunk) {
    pending = Buffer.concat([pending, chunk]);
    while (pending.length >= 2) {
      if (pending[0] !== 129 || !(pending[1] & 128)) return socket.destroy();
      let length = pending[1] & 127;
      if (length === 127) return socket.destroy();
      const offset = length === 126 ? 4 : 2;
      if (pending.length < offset + 4) return;
      if (length === 126) length = pending.readUInt16BE(2);
      if (pending.length < offset + 4 + length) return;
      const payload = pending.subarray(offset + 4, offset + 4 + length);
      for (let i = 0; i < length; i++) payload[i] ^= pending[offset + (i % 4)];
      pending = pending.subarray(offset + 4 + length);
      onText(payload.toString("utf8"), send);
    }
  }
  socket.on("data", decode);
  decode(head);
}

async function selfTest() {
  let passed = 0;
  const check = (name, condition) => {
    if (!condition) { console.error("[FAIL] " + name); throw new Error("Test failed"); }
    console.log("[PASS] " + name);
    passed++;
  };
  async function until(name, predicate) {
    const deadline = Date.now() + 8000;
    while (!predicate() && Date.now() < deadline) await sleep(20);
    check(name, predicate());
  }
  const base = path.resolve("tmp");
  fs.mkdirSync(base, { recursive: true });
  const dir = fs.mkdtempSync(path.join(base, "chatgpt-cf-test-"));
  const file = path.join(dir, "config.dpapi");
  const state = path.join(dir, "state.json");
  const token = randomBytes(32).toString("base64url");
  const sockets = new Set();
  let server, bridge;
  try {
    check("lazy startup", !(await loadConfig(file, {})) && doing(false).endsWith("首次使用配置") && doing(true).endsWith("直连"));
    const config = { workerUrl: "https://example.invalid", deviceToken: token };
    await saveConfig(JSON.stringify(config), file);
    const raw = fs.readFileSync(file, "utf8");
    check("DPAPI ciphertext only", !raw.includes(token) && !raw.includes(config.workerUrl) &&
      !raw.includes(Buffer.from(token).toString("base64")) && /^[\w+/=\r\n]+$/.test(raw));
    const decoded = await loadConfig(file, {});
    check("DPAPI CurrentUser round-trip", decoded.deviceToken === token && decoded.workerUrl === config.workerUrl);
    const env = { CHATGPT_CF_DEVICE_TOKEN: randomUUID(), CHATGPT_CF_WORKER_URL: "https://override.invalid" };
    check("temporary overrides and child environment", (await loadConfig(file, env)).deviceToken === env.CHATGPT_CF_DEVICE_TOKEN &&
      !cleanEnv().CHATGPT_CF_DEVICE_TOKEN && fs.readFileSync(file, "utf8") === raw);
    const ast = await runPS(`
$ms = New-Object IO.MemoryStream
[Console]::OpenStandardInput().CopyTo($ms)
$tokens=$null
$errors=$null
[void][Management.Automation.Language.Parser]::ParseInput([Text.Encoding]::UTF8.GetString($ms.ToArray()), [ref]$tokens, [ref]$errors)
if ($errors.Count -eq 0) { [Console]::Write('OK') }`, SETUP_PS);
    check("first-use masked dialog AST (no GUI)", ast === "OK" && SETUP_PS.includes("UseSystemPasswordChar = $true"));
    const pid = path.join(dir, "test.pid");
    check("exclusive PID lock", acquirePidLock(pid) && !acquirePidLock(pid));
    releasePidLock(pid);
    check("PID release", !fs.existsSync(pid));
    const logFile = path.join(dir, "test.log");
    fs.writeFileSync(logFile, Buffer.alloc(MAX_LOG_BYTES));
    log("INFO", `Bearer ${token} raw=${token} whsec_${token}`, logFile);
    check("5 MiB log rotation and redaction", fs.statSync(logFile + ".1").size === MAX_LOG_BYTES &&
      !fs.readFileSync(logFile, "utf8").includes(token) && !redactSecrets("Bearer " + token).includes(token));
    const history = Array.from({ length: 65 }, (_, i) =>
      `[Historical user; user_message; id=${i}]\n${"x".repeat(540)}`).join("\n");
    const envelope = prompt => `<USER_REQUEST><t3_code_instructions>rules</t3_code_instructions>
<user_request>Context handoff\n${history}\nUser message:\n${prompt}\n</user_request></USER_REQUEST>`;
    const sender = "team/alice@desktop";
    const incoming = parseListenMessages(`<reason-message from="${sender}" id="m1">\n${envelope("route:deep\n测试问题")}\n</reason-message>`)[0];
    const task = parseTask(incoming.body, { route: "default" });
    check("35 KiB T3 envelope, context and inline route", Buffer.byteLength(incoming.body) > 35 * 1024 &&
      task.route === "deep" && task.text.startsWith("测试问题\n") && task.text.includes("User:") && task.text.length < 4000);
    check("outer route and fenced text", parseTask("route:fast\n" + envelope("hello"), {}).route === "fast" &&
      parseTask("```\nroute:deep\n```", { route: "default" }).route === "default");
    const sent = [];
    let setups = 0, failOnce = true;
    const mockSend = async (bin, args, input, timeout) => {
      if (args[5] === "m2" && failOnce) { failOnce = false; throw new Error("Simulated local failure"); }
      sent.push({ bin, args, input, timeout });
    };
    const deliver = (target, body) => sendReasonReply(target, body, mockSend);
    bridge = new Bridge(state, deliver, { minimumDelay: 80, heartbeat: 150, setup: async () => { setups++; return null; } });
    const local = body => bridge.incoming({ from: sender, id: randomUUID(), body });
    await local("/help");
    await local("/route fast");
    await local("/route");
    await local(envelope("/status"));
    const previous = bridge.state.sessions[sender].thread;
    await local("/new");
    check("local /help /route /status /new without GUI", setups === 0 && sent.length === 5 &&
      sent[0].input.includes("/route") && sent[2].input.includes("fast") && sent[3].input.includes("未配置") &&
      bridge.state.sessions[sender].thread !== previous && readState(state).sessions[sender].route === "fast");
    await local("hello");
    check("cancelled setup", setups === 1 && sent.at(-1).input.includes("尚未完成"));
    await bridge.incoming({ from: "team/" + NODE_NAME + "@pc", id: "self", body: "noop" });
    check("self sender ignored", setups === 1);
    await deliver({ sender, origId: "long" }, "😀中".repeat(15000));
    check("60 KiB UTF-8 truncation", Buffer.byteLength(sent.at(-1).input) <= MAX_REPLY_BYTES &&
      !sent.at(-1).input.includes("\uFFFD") && sent.at(-1).input.includes("truncated"));
    sent.length = 0;

    const pulls = [], received = [], acks = [];
    const agents = [{ route: "default" }, { route: "grokbot-hy", display_name: "汉译外联" },
      { route: "gemini-xx", display_name: "开发" }];
    let issued;
    let connections = 0, pings = 0, healthChecks = 0;
    const offline = { type: "reply", message_id: "m2", seq: 2, text: "补拉成功" };
    server = createServer((req, res) => {
      res.setHeader("Content-Type", "application/json");
      if (req.url === "/healthz" && !req.headers.authorization) {
        healthChecks++;
        return res.end(JSON.stringify({ ok: true }));
      }
      if (req.headers.authorization !== "Bearer " + token) return res.writeHead(401).end();
      if (req.url === "/bridge/agents") return res.end(JSON.stringify({ agents }));
      if (req.url === "/bridge/invites" && req.method === "POST") {
        let body = "";
        req.setEncoding("utf8");
        req.on("data", chunk => { body += chunk; });
        return req.on("end", () => {
          issued = JSON.parse(body);
          const invite_url = mock.workerUrl + "/invite/" + randomBytes(32).toString("base64url");
          res.end(JSON.stringify({ ...issued, invite_url, redeem_url: invite_url + "/redeem", expires_at: Date.now() + 900000 }));
        });
      }
      const match = req.url.match(/^\/bridge\/messages\?since_seq=(\d+)$/);
      if (!match) return res.writeHead(404).end();
      const since = Number(match[1]);
      pulls.push(since);
      res.end(JSON.stringify({ replies: since === 1 ? [offline] : [], next_seq: since === 1 ? 2 : since, has_more: false }));
    });
    server.on("connection", socket => {
      sockets.add(socket);
      socket.on("error", () => {});
      socket.on("close", () => sockets.delete(socket));
    });
    server.on("upgrade", (req, socket, head) => {
      if (req.url !== "/bridge/ws" || req.headers.authorization !== "Bearer " + token) return socket.destroy();
      connections++;
      mockSocket(req, socket, head, (data, send) => {
        if (data === "ping") { pings++; return send("pong"); }
        const frame = JSON.parse(data);
        if (frame.type === "reply_ack") { acks.push(frame.message_id); return; }
        received.push(frame);
        send({ type: "ack", message_id: frame.message_id, status: "queued", seq: received.length, duplicate: false });
        if (frame.message_id === "m1") {
          const response = { type: "reply", message_id: "m1", from: "other/peer", text: "第一条😀", seq: 1 };
          send({ ...response, message_id: "unknown" });
          send(response);
          send({ ...response, type: "reply_message" });
        } else if (frame.message_id === "m3") {
          send({ type: "reply_message", message_id: "m3", seq: 3, text: "恢复成功" });
        } else if (frame.message_id.startsWith("cf_")) {
          send({ type: "reply", message_id: frame.message_id, seq: received.length, text: frame.route });
        } else {
          setTimeout(() => socket.destroy(), 60);
        }
      });
    });
    await new Promise((resolve, reject) => {
      server.on("error", reject);
      server.listen(0, "127.0.0.1", resolve);
    });
    const mock = { workerUrl: "http://127.0.0.1:" + server.address().port, deviceToken: token };
    await health(mock);
    const denied = await health({ ...mock, deviceToken: randomUUID() }).then(() => false, () => true);
    check("public healthz, authenticated messages and 401 rejection", denied && healthChecks === 2 && pulls.length === 1);
    pulls.length = 0;
    bridge.start(mock);
    await until("authenticated WebSocket + text ping/pong without polling", () => pings >= 3 && connections === 1 && pulls.length === 1);
    await bridge.incoming(incoming);
    await until("reply_message and duplicate ack", () => acks.length >= 2);
    check("enqueue_message shape", received.length === 1 && received[0].type === "enqueue_message" &&
      received[0].route === "deep" && received[0].from === sender && received[0].text === "测试问题");
    check("precise sender, reply-to, UTF-8 stdin and timeout", sent.length === 1 && sent[0].bin === NETWORK_BIN &&
      sent[0].args.join(" ") === `send ${sender} --from cli:${NODE_NAME} --reply-to m1 -` &&
      sent[0].input === "第一条😀" && sent[0].timeout === 30000);
    await bridge.incoming(incoming);
    await bridge.incoming({ from: sender, id: "m2", body: "第二条", replyTo: "m1" });
    await until("disconnect, since_seq replay and retry after local failure", () => acks.includes("m2"));
    check("local retry without reconnect or duplicate delivery", connections === 2 && pulls.join(",") === "0,1" &&
      sent.length === 2 && sent[1].input === "补拉成功" && sent[1].args[5] === "m2" && acks.filter(id => id === "m2").length === 1);
    check("thread continuity, inline route only once", received.length === 2 && received[1].thread_id === received[0].thread_id &&
      received[1].route === "fast" && received[1].reply_to === "m1");
    const saved = readState(state);
    check("persisted cursor and completed map, no cleartext payload or credential", saved.lastSeq === 2 &&
      !Object.keys(saved.active).length && saved.completed.m2 && !fs.readFileSync(state, "utf8").includes(token) &&
      !fs.readFileSync(state, "utf8").includes("第二条"));
    await bridge.stop();
    await bridge.incoming({ from: sender, id: "m3", body: "离线任务" });
    check("offline request persisted encrypted", !!readState(state).active.m3?.pending &&
      !fs.readFileSync(state, "utf8").includes("离线任务"));
    bridge = new Bridge(state, deliver, { minimumDelay: 80, heartbeat: 150 });
    bridge.start(mock);
    await until("restart restores queued frame and handles reply_message", () => acks.includes("m3"));
    check("restart uses persisted since_seq and original ID", pulls.at(-1) === 2 && received.length === 3 &&
      received.at(-1).text === "离线任务" && sent.at(-1).args[5] === "m3" && sent.at(-1).input === "恢复成功" &&
      readState(state).lastSeq === 3);
    const prompt = await createInvite(mock, ["grokbot-hy", "--name", "汉译外联", "--kind", "grokbot"]);
    check("Chinese invitation via device API without credential exposure", issued.display_name === "汉译外联" &&
      issued.kind === "grokbot" && prompt.includes("/invite/") && prompt.includes("/redeem") && !prompt.includes(token));
    const running = new Map(), started = [], ended = [];
    const refresh = () => syncAgents(bridge, running, (_, agent, signal) => {
      started.push(agent);
      return new Promise(resolve => signal.addEventListener("abort", resolve, { once: true }));
    }, node => ended.push(node));
    await refresh();
    await refresh();
    check("one listener per non-default agent", started.length === 2 && started[0].display_name === "汉译外联");
    const before = connections;
    for (const { route } of started) {
      await bridge.incoming({ from: sender, id: "same", body: "你好" }, route);
      await until("reply from " + route, () => acks.includes(received.at(-1).message_id) &&
        sent.at(-1).args[3] === "cli:" + route && sent.at(-1).args[5] === "same" && sent.at(-1).input === route);
    }
    check("one socket, independent threads and IDs", connections === before && received.length === 5 &&
      received[3].thread_id !== received[4].thread_id && received[3].message_id !== received[4].message_id);
    await bridge.incoming({ from: sender, id: "switch", body: "route:default 拒绝跨节点" }, "grokbot-hy");
    check("bound route cannot be overridden", sent.at(-1).input === "固定路由 grokbot-hy");
    const wakeCalls = [];
    bridge.wakeup = info => { wakeCalls.push(info); };
    bridge.wakeupCooldownMs = 60000;
    await bridge.incoming({ from: "hanyi/t3-abc123@whq", id: "gem-acp", body: "from acp" }, "gemini-wesoft");
    await bridge.incoming({ from: "hanyi/grokbot-xx@whq", id: "gem-xx", body: "from xx" }, "gemini-wesoft");
    await bridge.incoming({ from: "hanyi/terminal@whq", id: "gem-cli-1", body: "from cli" }, "gemini-wesoft");
    await bridge.incoming({ from: "hanyi/terminal@whq", id: "gem-cli-2", body: "from cli cooldown" }, "gemini-wesoft");
    check("non-ACP Gemini doorbell triggers once with cooldown and skips t3-/grokbot-xx",
      wakeCalls.length === 1 && wakeCalls[0].bound === "gemini-wesoft" && wakeCalls[0].origId === "gem-cli-1" &&
      shouldTriggerGeminiDoorbell("gemini-hanyisoft", "hanyi/chief-of-staff@whq") &&
      !shouldTriggerGeminiDoorbell("gemini-hanyisoft", "hanyi/t3-123@whq") &&
      !shouldTriggerGeminiDoorbell("grokbot-hy", "hanyi/terminal@whq"));
    agents.splice(0);
    await refresh();
    check("revoked listeners stopped", !running.size && ended.length === 2);
  } finally {
    await bridge?.stop();
    for (const socket of sockets) socket.destroy();
    server?.close();
    fs.rmSync(dir, { recursive: true, force: true });
  }
  console.log(`Summary: ${passed}/${passed} checks passed.`);
}

// Never include exception text, raw HTTP bodies, child output or arguments in diagnostics.
main().catch(error => {
  const flag = process.argv[2];
  const status = /^HTTP [1-5]\d\d$/.test(error.message) ? " (" + error.message + ")" : "";
  if (dryRun) console.error("SELF-TEST FAILED", error.stack?.match(/chatgpt-cf-bridge\.mjs:\d+:\d+/)?.[0] || "");
  else if (flag === "--create-invite") console.error("Invite failed" + status + ". Check DPAPI config and --create-invite <route> [--name <name>] [--kind grokbot|gemini|custom].");
  else if (flag === "--health") console.error("HEALTH FAIL" + status + ". Check config, /healthz and device authorization.");
  else if (flag === "--config-status") console.error("CONFIG INVALID (check DPAPI and environment overrides)");
  else if (flag === "--set-config-stdin") console.error("SAVE FAILED (expected piped JSON with HTTPS origin and device token)");
  else console.error("Bridge startup failed. Check CLI arguments, executable, state and PID lock.");
  process.exitCode = 1;
});

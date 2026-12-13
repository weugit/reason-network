#!/usr/bin/env node
/**
 * Zero-dependency Gmail SMTP doorbell hook for `reason-network acp --wakeup-cmd`.
 *
 * Reads a single JSON payload from stdin:
 *   { "to": "hanyi/google", "from": "hanyi/t3-abc123", "messageId": "01J...", "delivery": "queued", "sessionId": "rn-..." }
 *
 * Sends a minimal empty-shell doorbell email over implicit TLS (smtp.gmail.com:465)
 * containing ONLY the target, messageId, and timestamp (never prompt/code content).
 *
 * Credential resolution order (never logged):
 *   1. Env: RN_WAKEUP_SMTP_USER / RN_WAKEUP_SMTP_PASS / RN_WAKEUP_TO_EMAIL
 *   2. Env: GEMINI_WEB_SMTP_USER / GEMINI_WEB_SMTP_PASS / GEMINI_WEB_TO_EMAIL
 *   3. .env files: ~/.reason/acp/.env, then D:\Codex\Open\cloud-acp\.env
 */

import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import tls from "node:tls";
import crypto from "node:crypto";

const SMTP_HOST = process.env.RN_WAKEUP_SMTP_HOST || "smtp.gmail.com";
const SMTP_PORT = Number(process.env.RN_WAKEUP_SMTP_PORT || "465");
const SOCKET_TIMEOUT_MS = 15_000;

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
    // Ignore unreadable fallback .env files.
  }
  return vars;
}

function resolveCredentials() {
  const envFiles = [
    path.join(os.homedir(), ".reason", "acp", ".env"),
    "D:\\Codex\\Open\\cloud-acp\\.env",
  ];
  const fileVars = {};
  for (const file of envFiles) {
    const parsed = parseDotEnv(file);
    for (const [k, v] of Object.entries(parsed)) {
      if (!(k in fileVars) && v) {
        fileVars[k] = v;
      }
    }
  }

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

  const user = pick("RN_WAKEUP_SMTP_USER", "GEMINI_WEB_SMTP_USER");
  const pass = pick("RN_WAKEUP_SMTP_PASS", "GEMINI_WEB_SMTP_PASS").replace(/\s+/g, "");
  const toEmail = pick("RN_WAKEUP_TO_EMAIL", "GEMINI_WEB_TO_EMAIL") || user;

  if (!user || !pass) {
    throw new Error(
      "Missing Gmail SMTP credentials (set RN_WAKEUP_SMTP_USER and RN_WAKEUP_SMTP_PASS, or configure ~/.reason/acp/.env)"
    );
  }
  return { user, pass, toEmail };
}

function readStdin() {
  return new Promise((resolve, reject) => {
    const chunks = [];
    process.stdin.on("data", (chunk) => chunks.push(chunk));
    process.stdin.on("end", () => resolve(Buffer.concat(chunks).toString("utf8")));
    process.stdin.on("error", reject);
  });
}

function sanitizeHeader(value) {
  return String(value || "").replace(/[\r\n]+/g, " ").trim();
}

function sendSmtpMail({ host, port, user, pass, toEmail, subject, body }) {
  return new Promise((resolve, reject) => {
    let settled = false;
    const finish = (err) => {
      if (settled) return;
      settled = true;
      socket.destroy();
      if (err) reject(err);
      else resolve();
    };

    const socket = tls.connect(
      { host, port, servername: host, rejectUnauthorized: true },
      () => {
        socket.setEncoding("utf8");
      }
    );

    socket.setTimeout(SOCKET_TIMEOUT_MS, () => {
      finish(new Error(`SMTP timeout after ${SOCKET_TIMEOUT_MS}ms`));
    });
    socket.on("error", (err) => finish(new Error(`SMTP connection error: ${err.message}`)));

    let buffer = "";
    let step = 0;

    const msgIdHeader = `<${crypto.randomUUID()}@reason-network.local>`;
    const safeSubject = sanitizeHeader(subject);
    const safeUser = sanitizeHeader(user);
    const safeTo = sanitizeHeader(toEmail);
    const rfcBody = [
      `From: ${safeUser}`,
      `To: ${safeTo}`,
      `Subject: ${safeSubject}`,
      `Date: ${new Date().toUTCString()}`,
      `Message-ID: ${msgIdHeader}`,
      "MIME-Version: 1.0",
      "Content-Type: text/plain; charset=utf-8",
      "",
      body.replace(/\r?\n/g, "\r\n").replace(/^\./gm, ".."),
      ".",
    ].join("\r\n");

    const commands = [
      { expect: 220, send: () => "EHLO reason-network.local" },
      { expect: 250, send: () => "AUTH LOGIN" },
      { expect: 334, send: () => Buffer.from(user, "utf8").toString("base64") },
      { expect: 334, send: () => Buffer.from(pass, "utf8").toString("base64") },
      { expect: 235, send: () => `MAIL FROM:<${safeUser}>` },
      { expect: 250, send: () => `RCPT TO:<${safeTo}>` },
      { expect: 250, send: () => "DATA" },
      { expect: 354, send: () => rfcBody },
      { expect: 250, send: () => "QUIT" },
      { expect: 221, send: null },
    ];

    const handleResponse = (code, rawLine) => {
      const current = commands[step];
      if (!current) {
        finish();
        return;
      }
      if (code !== current.expect) {
        // Never include credential-bearing command text in error messages.
        const safeReply = sanitizeHeader(rawLine).slice(0, 160);
        finish(new Error(`SMTP step ${step} expected ${current.expect}, got ${code}: ${safeReply}`));
        return;
      }
      step += 1;
      if (current.send) {
        socket.write(`${current.send()}\r\n`);
      } else {
        finish();
      }
    };

    socket.on("data", (chunk) => {
      buffer += chunk;
      let idx;
      while ((idx = buffer.indexOf("\r\n")) !== -1) {
        const line = buffer.slice(0, idx);
        buffer = buffer.slice(idx + 2);
        if (!/^\d{3}[ -]/.test(line)) continue;
        // Multi-line SMTP response uses '-'; wait for final space-delimited line.
        if (line[3] === "-") continue;
        const code = Number(line.slice(0, 3));
        handleResponse(code, line);
      }
    });
  });
}

async function main() {
  const raw = (await readStdin()).trim();
  const payload = raw ? JSON.parse(raw) : {};
  const to = sanitizeHeader(payload.to || "unknown");
  const messageId = sanitizeHeader(payload.messageId || "none");
  const shortId = messageId.length > 8 ? messageId.slice(-8) : messageId;
  const timestamp = new Date().toISOString();

  const { user, pass, toEmail } = resolveCredentials();
  const subject = `[RN-WAKE] ${to} (${shortId})`;
  const body = `messageId: ${messageId}\ntimestamp: ${timestamp}\n`;

  await sendSmtpMail({
    host: SMTP_HOST,
    port: SMTP_PORT,
    user,
    pass,
    toEmail,
    subject,
    body,
  });
}

main().catch((err) => {
  process.stderr.write(`[wakeup-gmail] ${err.message}\n`);
  process.exit(1);
});

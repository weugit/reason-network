# Reason Network ACP 统一代发门铃：`grokbot-xx` 接入指南

`examples/wakeup-xx.mjs` 是一个**零外部依赖**的 Node.js 门铃代发脚本，用于配合 `reason-network acp --wakeup-cmd`，由统一值守机器人 `grokbot-xx` 按**零映射后缀拼写规则**发送空壳门铃邮件，从而唤醒对应的云端 / 网页端 Agent（如 Gemini Web、ChatGPT 等）。

> **安全边界**：`wakeup-xx.mjs` 仅读取 `reason-network acp` 通过 `stdin` 传入的元数据 `{ to, from, messageId, delivery, sessionId }`，**严禁透传任何用户 prompt 正文或代码内容**；且内置自触发保护（当 `to` 本身是 `hanyi/grokbot-xx` 时静默退出 `0`，绝不死循环）。

---

## 零映射后缀拼写规则

去掉 `<person>/` 前缀与 `@machine` 后缀后，节点名满足 `^(gemini|gpt)-([a-zA-Z0-9._+-]+)$` 时，自动拼出 `<suffix>@gmail.com`：

- `hanyi/gemini-hanyisoft` → `hanyisoft@gmail.com`
- `hanyi/gemini-wesoft` → `wesoft@gmail.com`
- `hanyi/gpt-wesoft` → `wesoft@gmail.com`

`wakeup-xx.mjs` 会在 `[RN-WAKE-RELAY]` 指令中自动附带 `email=<derivedEmail>`；若节点名未匹配该后缀规则，则仍发往 `hanyi/grokbot-xx` 交由其按后缀规则兜底处理。

---

## 触发模式（自动检测）

1. **模式 1：Webhook（可选）**
   - 当环境变量或 `~/.reason/acp/.env` 中配置了 `RN_WAKEUP_XX_WEBHOOK_URL` 时自动启用；
   - 通过 Node.js 原生 `fetch` 向该 Webhook POST JSON（若配置了 `RN_WAKEUP_XX_WEBHOOK_TOKEN`，自动附带 `Authorization: Bearer ...`）。
2. **模式 2：零配置直走 Reason Network（默认）**
   - 无需任何密钥或 `.env` 配置；
   - 自动定位本机 `reason-network.exe`（优先 `~/.reason/bin/reason-network.exe`，可通过 `RN_WAKEUP_BIN` 覆盖），执行：
     ```text
     reason-network send <target_xx> "[RN-WAKE-RELAY] target=<to> email=<derivedEmail> messageId=<messageId> timestamp=<iso> — ..."
     ```
   - `<target_xx>` 默认为 `hanyi/grokbot-xx`，可通过 `RN_WAKEUP_XX_TARGET` 覆盖。

---

## T3 Code `Reason Network` 提供方推荐配置

在 T3 Code 的 `Reason Network` ACP 提供方参数中配置：

```json
[
  "acp",
  "--wakeup-cmd",
  "node C:\\Users\\wz\\.reason\\acp\\wakeup-xx.mjs",
  "--wakeup-targets",
  "*/gemini*,*/gpt*",
  "--wakeup-cooldown-secs",
  "60"
]
```

---

## 发给 `hanyi/grokbot-xx` 的一次性规则提示词（可直接复制）

```text
请永久记住以下「Reason Network 门铃邮件代发规则（零映射后缀拼写规则）」，今后每次收到以 `[RN-WAKE-RELAY]` 开头的消息时，严格按此规则执行：

1. 收件邮箱确定规则（零映射，无需维护静态表）：
   - 若指令中包含 `email=<addr>`，优先直接使用该 `<addr>` 作为收件邮箱；
   - 否则从 `target=<to>` 中去掉 `<person>/` 前缀与 `@machine` 后缀，若节点名匹配 `gemini-<suffix>` 或 `gpt-<suffix>`（正则 `^(gemini|gpt)-([a-zA-Z0-9._+-]+)$`），直接拼出 `<suffix>@gmail.com` 作为收件邮箱（例如 `hanyi/gemini-hanyisoft` -> `hanyisoft@gmail.com`，`hanyi/gemini-wesoft` -> `wesoft@gmail.com`，`hanyi/gpt-wesoft` -> `wesoft@gmail.com`）；
   - 若既无 `email=` 又无法按上述后缀规则拼出邮箱，则静默忽略本次请求，不要乱发邮件。

2. 收到格式如下的代发指令时：
   `[RN-WAKE-RELAY] target=<to> [email=<addr>] messageId=<messageId> timestamp=<iso> — ...`
   请向确定的收件邮箱发送一封**空壳门铃邮件**：
   - 主题：`[RN-WAKE] <to> (<shortId>)`（`<shortId>` 为 `messageId` 后 8 位）
   - 正文（仅两行，绝对不要附加任何其他内容或对话上下文）：
     ```
     messageId: <messageId>
     timestamp: <iso>
     ```

3. **发完即止，无需回复这条 `[RN-WAKE-RELAY]` 消息**，避免打扰主会话。
```

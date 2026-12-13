# Reason Network ACP 统一代发门铃：`xx`（GrokBot）接入指南

`examples/wakeup-xx.mjs` 是一个**零外部依赖**的 Node.js 门铃代发脚本，用于配合 `reason-network acp --wakeup-cmd`，由统一值守机器人 `xx`（GrokBot）根据目标节点名查表发送空壳门铃邮件，从而唤醒对应的云端 / 网页端 Agent（如 Gemini Web、ChatGPT 等）。

> **安全边界**：`wakeup-xx.mjs` 仅读取 `reason-network acp` 通过 `stdin` 传入的元数据 `{ to, from, messageId, delivery, sessionId }`，**严禁透传任何用户 prompt 正文或代码内容**；且内置自触发保护（当 `to` 本身是 `hanyi/xx` 时静默退出 `0`，绝不死循环）。

---

## 触发模式（自动检测）

1. **模式 1：Webhook（可选）**
   - 当环境变量或 `~/.reason/acp/.env` 中配置了 `RN_WAKEUP_XX_WEBHOOK_URL` 时自动启用；
   - 通过 Node.js 原生 `fetch` 向该 Webhook POST JSON（若配置了 `RN_WAKEUP_XX_WEBHOOK_TOKEN`，自动附带 `Authorization: Bearer ...`）。
2. **模式 2：零配置直走 Reason Network（默认）**
   - 无需任何密钥或 `.env` 配置；
   - 自动定位本机 `reason-network.exe`（优先 `~/.reason/bin/reason-network.exe`，可通过 `RN_WAKEUP_BIN` 覆盖），执行：
     ```text
     reason-network send <target_xx> "[RN-WAKE-RELAY] target=<to> messageId=<messageId> timestamp=<iso> — ..."
     ```
   - `<target_xx>` 默认为 `hanyi/xx`，可通过 `RN_WAKEUP_XX_TARGET` 覆盖。

---

## T3 Code `Reason Network` 提供方推荐配置

在 T3 Code 的 `Reason Network` ACP 提供方参数中配置：

```json
[
  "acp",
  "--wakeup-cmd",
  "node C:\\Users\\wz\\.reason\\acp\\wakeup-xx.mjs",
  "--wakeup-targets",
  "*/google*,*/chatgpt*,*/gemini*,*/gpt*",
  "--wakeup-cooldown-secs",
  "60"
]
```

> 使用 `*/google*,*/chatgpt*,*/gemini*,*/gpt*` 可在 Reason 后台改名为 `gemini-wr`、`gemini-hy`、`gpt-wesoft` 后自动命中，无需频繁改配置。

---

## 发给 `xx`（GrokBot）的一次性配置提示词（可直接复制）

将下面整段提示词发给 `xx` 即可完成邮箱映射与门铃代发规则配置（请将尖括号内的真实邮箱替换为你的对应邮箱）：

```text
请永久记住以下「Reason Network 门铃邮件代发规则」，今后每次收到以 `[RN-WAKE-RELAY]` 开头的消息时，严格按此规则执行：

1. 节点名 -> 门铃邮箱映射表（支持忽略 `<person>/` 前缀与 `@machine` 后缀，按节点名精确匹配）：
   - `google` / `hanyi/google` / `gemini-wr` / `hanyi/gemini-wr` -> `<填写对应邮箱1>`
   - `google-2` / `hanyi/google-2` / `gemini-hy` / `hanyi/gemini-hy` -> `<填写对应邮箱2>`
   - `chatgpt-2` / `hanyi/chatgpt-2` / `gpt-wesoft` / `hanyi/gpt-wesoft` -> `<填写对应邮箱3>`
   （如我后续告诉你新增或修改映射，请更新此表并记住。）

2. 收到格式如下的代发指令时：
   `[RN-WAKE-RELAY] target=<to> messageId=<messageId> timestamp=<iso> — ...`
   请执行：
   - 根据 `<to>` 从上面的映射表查出目标邮箱；
   - 向该邮箱发送一封**空壳门铃邮件**：
     - 主题：`[RN-WAKE] <to> (<shortId>)`（`<shortId>` 为 `messageId` 后 8 位）
     - 正文（仅两行，绝对不要附加任何其他内容或对话上下文）：
       ```
       messageId: <messageId>
       timestamp: <iso>
       ```
   - 若 `<to>` 未在映射表中找到，忽略本次请求（不要乱发邮件）。
   - **发完即止，无需回复这条 `[RN-WAKE-RELAY]` 消息**，避免打扰主会话。

3. 现在请先确认你已记住上述规则，并复述当前映射表即可。
```

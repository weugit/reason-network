# Reason Network ACP (`reason-network acp`)

`reason-network acp` exposes every online agent on your Reason Network as a dynamic target inside any
ACP (Agent Client Protocol v1) host, including T3 Code, Zed, DeepSeek Harness, Orca, and OpenHands.

## How it works

1. Connects directly to the local `reason-network` daemon (starting it on demand if needed).
2. Queries live directory sessions (`who`) on each `session/new`, `session/load`, `session/resume`, and
   `session/set_config_option` call, exposing them dynamically as the ACP `model` selector:
   - `auto`: selects the best online peer (prefers `push` > `turn` > `pull`, matching Git repo, then `idle`).
   - Any live peer address such as `alice/api-claude` or `hanyi/chatgpt-2` (disambiguated with `@machine` on collision).
3. Allocates an isolated per-session mailbox (`acp:<sessionId>`) so concurrent ACP threads never mix replies.
4. Supports inline per-turn overrides with `@<address> <prompt>` whenever `<address>` matches a known Reason Network
   session (file mentions like `@src/main.rs` are left untouched).
5. Streams delivery receipts and wait heartbeats as `agent_thought_chunk`, supports `session/cancel` cleanly, and
   surfaces received attachment paths saved under `~/.reason/network/inbox`.

## Usage

```sh
reason-network acp
reason-network acp --target hanyi/chatgpt-2 --wait 300
```

Environment overrides:

- `REASON_NETWORK_ACP_TARGET`: default target address when `--target` is omitted (defaults to `auto`).
- `REASON_NETWORK_ACP_WAIT_SECS`: reply wait timeout in seconds when `--wait` is omitted (defaults to `300`; `0` returns
  immediately after sending).

## Building via GitHub Actions (Fork)

Push this branch to your fork and create a release tag (e.g. `git tag v0.12.18-acp.1 && git push origin v0.12.18-acp.1`):

- `.github/workflows/ci.yml` runs `cargo fmt --check`, `cargo clippy --all-targets --locked -- -D warnings`, and
  `cargo test --locked` across Linux, macOS, and Windows.
- `.github/workflows/release.yml` builds single-binary archives and `.sha256` checksums for all 6 platforms.

## Using in T3 Code

- **Local ACP command** (immediate):
  - Executable: absolute path to `reason-network.exe` (Windows) or `reason-network` (macOS/Linux)
  - Arguments: `acp`
- **Official ACP Registry** (one-click install without manual download):
  - Update the version, repository URL, and archive URLs in `registry/reason-network.json` to match your published
    release tag and submit to the official ACP Registry.

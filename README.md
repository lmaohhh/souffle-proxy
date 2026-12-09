# souffle_proxy

A local Rust reverse proxy for Chat Completions, native Responses, and native Messages APIs. Put it between your client and an upstream provider to enforce a preset's model and request parameters, handle retryable failures, and keep long-lived streams moving.

HTTP/2 is the default; HTTP/3 and Zstandard uploads are opt-in. Request logs go to stdout/stderr, not files. The proxy enforces the JSON you configure—it cannot make a provider honor an unsupported reasoning knob.

**Need the knobs, not the tour?** See the [configuration matrices and when to use each option](CONFIGURATION.md). That reference is best-effort and may lag the code.

## Quickstart

### 1. Build

Install Rust, then build from the repository root:

```bash
cargo build --release
```

On Windows, install Visual Studio Build Tools with **Desktop development with C++**, then use the wrapper from Command Prompt:

```bat
scripts\build.bat build --release
```

The wrapper loads the MSVC/Windows SDK environment before running Cargo. Source builds use `target-cpu=native`, including your CPU's SIMD/AVX2/AVX-512 support where available. Build on the machine you will run on; for a different compatible target, override `RUSTFLAGS="-C target-cpu=x86-64-v3"` as appropriate. There are no prebuilt binaries to install here.

### 2. Put configuration beside the executable

Not beside your shell's working directory. For an in-tree release build:

```text
target/release/
  souffle_proxy(.exe)
  config.json
  .env
```

Create `config.json` there with this minimal Chat Completions preset. Replace the example upstream URL and model ID with your provider's actual values:

```json
{
  "default": "chat",
  "presets": {
    "chat": {
      "model": "your-provider-model-id",
      "key_env": "SOUFFLE_API_KEY",
      "upstream_bases": ["https://api.example.com/v1"],
      "inject": {}
    }
  }
}
```

Create `.env` in the same directory, using your real upstream key:

```dotenv
SOUFFLE_API_KEY=replace-with-your-upstream-key
```

Keep key values out of `config.json` and version control. A nonempty process environment variable takes precedence over the matching `.env` entry. Other runtime overrides must be set in the launching process environment; this `.env` reader resolves secrets, not every tunable.

The [example config](config.json.example) shows additional combinations, but its upstream addresses and model IDs are examples, not ready-to-use provider credentials or endpoints.

### 3. Launch a preset

From the repository root, on Linux/macOS:

```bash
./target/release/souffle_proxy --headless --preset chat
```

On Windows:

```bat
.\target\release\souffle_proxy.exe --headless --preset chat
```

Omit the flags in an interactive terminal for the preset menu. With no config, interactive startup can create the first preset. For unattended use, always supply `--headless` and a valid `--preset`; do not rely on a menu or implicit default.

Check the startup preset/model and upstream lines before connecting your client. Configuration changes require a restart; there is no hot reload.

### 4. Connect your client

The default local API base is **`http://127.0.0.1:8799/v1`**. For the preset above, select Chat Completions and use `deepseek-souffle` as the client's model ID; the preset replaces it with the upstream model.

```bash
curl http://127.0.0.1:8799/health
curl http://127.0.0.1:8799/stats
```

Health confirms the listener is alive, not that your upstream key or model works. Send a normal request through your client to verify those. `/v1/models` exposes fixed compatibility IDs, not an inventory of the currently served upstream models.

**Keep the listener private.** It has no inbound client authentication. Anyone who can reach it can consume your configured upstream quota. Leave it on loopback unless you have an authenticated gateway or otherwise restricted access in front of it.

## Choose the right API

There is **no protocol conversion**. The client's endpoint, preset mode, and upstream API must agree.

| Client speaks | Preset `api_mode` | Local POST endpoint |
|---|---|---|
| OpenAI-style Chat Completions | `"chat_completions"` (default) | `/v1/chat/completions` |
| Native Responses | `"responses"` | `/v1/responses` |
| Native Anthropic-style Messages | `"messages"` | `/v1/messages` |

Responses also forwards `/v1/responses/compact` and `/v1/responses/input_tokens` when the upstream supports them. Unversioned endpoint aliases work too. The native endpoints here are HTTP/JSON and SSE, not WebSocket transport.

**Responses is stateless.** The client must replay complete history, including returned encrypted reasoning and tool-call items. Create requests force `store: false`, request detailed reasoning summaries, and include encrypted reasoning. Stored-ID continuation (`previous_response_id`, `conversation`, `item_reference`), background execution, and stored-response operations are not supported. Compact/token-count requests do not inherit create-only injection.

Responses requires **one model and one upstream base per preset**; `key_env` accepts a string or an array of key-variable names and rotates keys on every upstream attempt, including retries, just like Chat Completions. Use keys that can replay the same encrypted history; the proxy does not pin a conversation to a key. Messages still requires one model, one key, and one base. Messages requires `max_tokens` from either the client or `inject`. Chat-only folding, repetition detection, and message splicing are bypassed on native paths. See the [protocol matrix](CONFIGURATION.md#protocol-matrix) for the differences.

### Two presets, one listener

Repeat `--preset` to load two presets; two is the maximum:

```bash
./target/release/souffle_proxy --headless --preset chat --preset second
```

Add a preset named `second` before using that command. With two Chat Completions presets, `deepseek-souffle` selects the first and `deepseek-sol` the second; other IDs fall back to the first. These are local routing IDs, not upstream model names.

With two Responses presets, the exact client model ID selects the slot: `deepseek-souffle` selects the first and `deepseek-sol` the second. Missing, empty, invalid, or unknown IDs return a local HTTP 400 instead of guessing. This applies to create, compact, and input-token requests, including unversioned endpoint aliases. The selected preset still forces its own upstream model.

With mixed API modes, chat selects a chat-capable slot. A native endpoint with only one eligible preset selects it regardless of the caller's model field. Two Messages presets remain ambiguous and are rejected.

## Behavior worth knowing

- **Presets win, within protocol rules.** Chat/Messages `inject` overwrites whole top-level values, not individual nested fields. It cannot replace `messages`, `stream`, or the forced `model`. Responses has its own protected fields and reasoning/include merge rules. Session filtering, when enabled, runs after injection and can remove configured fields.
- **Retries are bounded, not magic.** The default is 15 total attempts with exponential backoff and jitter for HTTP 429, 500–504, 522, 524, and 529. Chat also has a capped budget of eight immediate reconnects for selected transport resets. Native 400s remain terminal, even in a `retry-400` build.
- **Native replay has a firm boundary.** Responses streaming can retry `response.failed` before its first generated delta, while still holding the bounded initial prefix. Ambiguous native transport failures/timeouts and failures after output has been forwarded are not automatically replayed. A broken stream is not silently presented as a complete reply.
- **Timeouts are not a total generation deadline.** `SOUFFLE_READ_TIMEOUT` bounds individual upstream waits/idle reads; lower it carefully for slow-thinking models. Request bodies are capped at 64 MiB by default; upstream diagnostic previews are bounded too.
- **Headers and JSON are different knobs.** `extra_headers` controls allowed outbound metadata; `inject` controls the body. Native caller credentials are replaced by the preset's upstream bearer credential. Protected authentication/framing headers cannot be overridden through `extra_headers`.
- **No persistent request logging.** Output stays on stdout/stderr. Do not redirect request logs to disk. `SOUFFLE_LOG_LEVEL=verbose` adds diagnostic detail; it does not enable a file sink.

## Optional features: enable for a reason

Start with the minimal preset, then add only what your client and upstream need:

- `http3`: use QUIC only with an HTTPS upstream that supports HTTP/3 and a network that permits UDP.
- `zstd`: compress outbound uploads only if the upstream accepts Zstandard request bodies. Small, non-shrinking, or failed encodes stay raw.
- `souffle_pout` / `degen_repeat`: chat-only compatibility folding and verbatim repetition protection.
- `session_filter`: deliberate metadata stripping or request-counted identity rotation—not a generic performance switch or a promise to bypass provider limits.

The [use-case matrix](CONFIGURATION.md#which-configuration-should-i-use) covers the tradeoffs, defaults, and combinations. Keep provider-specific reasoning parameters in `inject`; the proxy does not pick them for you.

## Troubleshooting and upgrades

| Symptom | First check |
|---|---|
| Missing config or wrong preset | Files must be beside the executable you actually launched; verify startup output. |
| Missing secret or upstream 401 | Check `key_env`, the adjacent `.env`, and any older process environment value shadowing it. |
| Protocol mismatch or ambiguous native endpoint | Match `api_mode` to the endpoint. With two Responses presets, send an exact slot model ID; Messages requires a sole eligible preset. |
| Requests fail after enabling an option | Disable that option and verify upstream support; inspect verbose console diagnostics. |
| Startup rejects legacy `brotli` | Follow the [Zstandard migration steps](CONFIGURATION.md#upgrading-from-brotli). There is no legacy field alias. |

Changing `config.json`, rebuilding a binary, and replacing a running deployment are separate operations. Check which executable you are serving before assuming a rebuild changed the live proxy.

## License

[GNU General Public License v3.0](LICENSE) (`GPL-3.0-only`).

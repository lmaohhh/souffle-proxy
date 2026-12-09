# Configuration matrices

[Back to the quickstart](README.md#quickstart)

> **Best-effort reference:** This page may be outdated or lazily updated. Check the current source and startup diagnostics before relying on a setting. Provider-specific model IDs, reasoning parameters, transport support, and accepted headers must be verified with your provider; these tables are not a compatibility guarantee.

## Which configuration should I use?

Start from the [minimal preset](README.md#2-put-configuration-beside-the-executable). Rows below are changes to that baseline, not complete config files.

| You need | Configure | Use it when / watch out for |
|---|---|---|
| Ordinary OpenAI-style chat | Default `api_mode`; one model/key/base; `inject: {}` | Best starting point. Establish a working request before adding knobs. |
| Force provider-specific reasoning settings | Put the provider's supported fields in `inject` | You want preset values to override the client. Unsupported fields do not become supported by passing through a proxy. |
| A Responses client with client-owned history | `api_mode: "responses"` | Your upstream speaks native Responses. Keep one model/base and replay complete returned history; keys may rotate. |
| A Messages client | `api_mode: "messages"` | Your upstream speaks native Messages and accepts the proxy's preset bearer authentication. Supply `max_tokens` via the client or `inject`. |
| Two independently selected chat presets | Launch with two `--preset` flags | Client model IDs select local slots. This is different from rotating upstream models inside one preset. |
| Upstream model/key rotation | Arrays in `model` and/or `key_env` | Model rotation is Chat only; key rotation supports Chat and Responses. Resolve every configured key at startup. |
| HTTP/3 upstream transport | `http3: true` | The HTTPS origin supports H3 and UDP is usable. Leave off for HTTP/2 or when troubleshooting QUIC connectivity. |
| Smaller request uploads | `zstd: true` | The origin accepts `Content-Encoding: zstd`; especially worth evaluating on upload-constrained paths. No universal latency or memory saving is promised. |
| Reasoning in the normal text channel | `souffle_pout: true` | A chat client cannot display `reasoning_content`. Leave off if it already handles reasoning separately. |
| Stop exact repetition loops | `degen_repeat: true` | A chat model exhibits verbatim runaway output. It is not a general semantic-quality detector. |
| Fixed conversation instructions | `prepend_messages` / `append_messages` | Chat only. These modify the conversation; append applies only when the final client message is a user message. |
| Custom outbound identity/routing metadata | `extra_headers` | The upstream requires an allowed `User-Agent` or custom header. Not for secrets or protected protocol headers. |
| Remove session metadata | `session_filter: true` | You deliberately want the filter's blacklist, including removal of some non-identity settings. Do not enable blindly. |
| Rotate existing correlation identifiers | `session_filter: {"mode":"rotate","rotate_every":88}` | You want request-counted replacement of existing carriers. Not a guarantee about a provider's session accounting or limits. |

## Protocol matrix

| Capability | Chat Completions | Responses | Messages |
|---|---|---|---|
| `api_mode` | `"chat_completions"` (default) | `"responses"` | `"messages"` |
| Main POST endpoint | `/v1/chat/completions` | `/v1/responses` | `/v1/messages` |
| JSON and SSE | Yes | Yes for create | Yes |
| Multiple models, keys, or bases in a preset | Supported | Multiple keys only; one model/base | Rejected |
| Preset model forced | Yes | Yes | Yes |
| Body injection | Whole top-level values; protect `messages`, `stream`, `model` | Create only; protect `input`, `model`, `stream`, `store`; special reasoning/include merges | Whole top-level values; protect `messages`, `stream`, `model` |
| Message prepend/append, folding, repetition guard | Available | Bypassed | Bypassed |
| HTTP/3, Zstandard, extra headers, session filter | Available | Available | Available |
| Native caller metadata/query forwarding | Not the native forwarding path | Yes, subject to protected headers/filter | Yes, subject to protected headers/filter |
| Extra operations | — | `/v1/responses/compact`, `/v1/responses/input_tokens`, if upstream supports them | No additional Messages operation here |

All listed endpoints have unversioned aliases. No API-family conversion or WebSocket transport is supplied.

Responses create merges preset `reasoning` fields with the client's object, forces `summary: "detailed"`, merges `include`, adds `reasoning.encrypted_content`, and forces `store: false`. Auxiliary operations skip generation-only injection. Non-null `previous_response_id`/`conversation`, item references, background execution, and stored-response operations are unsupported.

With two Responses presets, exact client IDs `deepseek-souffle` and `deepseek-sol` select slots 1 and 2 respectively; missing, empty, non-string, or unknown IDs are rejected locally with HTTP 400 before either upstream is contacted. The rule covers create, compact, input-token, and unversioned routes. A sole native preset is still selected by API mode regardless of the caller model; multiple Messages presets remain ambiguous. For two chat presets, `deepseek-sol` selects slot 2 and other model IDs select slot 1. A mixed-mode deployment routes chat only to an eligible chat slot. The selected preset always supplies the actual upstream model.

## Preset fields

The root config contains `presets`, an object keyed by preset name, and optionally `default`, a preset name. The map key is authoritative; a separate `name` field is not required. Settings below go **inside a preset**, not at the root. Changes take effect after restart.

| Field | Shape / default | What it controls and when to change it |
|---|---|---|
| `api_mode` | String; `"chat_completions"` | Select the client's wire protocol, not the model family. See the protocol matrix. |
| `model` | Required nonempty string or array | Actual upstream model ID(s), not local slot IDs. Multiple entries rotate in chat; retries can advance to an alternative model. |
| `models` | Alternate spelling of `model` | Takes precedence if both are present. Prefer one spelling. |
| `alias`, `aliases`, `model_alias`, `model_aliases` | String or array; absent | Compatibility inputs that append upstream model candidates—not client-side display names. Only the first present alias field is consulted; avoid mixing them. |
| `key_env` | String or array; `"SOUFFLE_API_KEY"` | Environment variable name(s), never key values. Multiple keys rotate per upstream attempt in Chat and Responses, including retries; all must resolve at startup. |
| `upstream_bases` | Nonempty URL array; a string is also accepted | Provider API base(s), e.g. `https://api.example.com/v1`. Chat failover handles connection failures; a reachable host's HTTP error is not an instruction to rotate bases. |
| `inject` | Object; `{}` | Force top-level body values. Nested objects are replaced whole in Chat/Messages; Responses has special rules above. |
| `prepend_messages` | Array; `[]` | Chat messages inserted before the client's conversation. |
| `append_messages` | Array; `[]` | Chat messages inserted after a final user message; otherwise not appended. |
| `degen_repeat` | Boolean; `false` | Chat verbatim repetition guard. No environment override. Buffered failures can retry; an already-forwarded runaway stream is aborted, not invisibly regenerated. |
| `http3` | Boolean; `false` | Opt into upstream HTTP/3. Requires HTTPS; supports IPv4 and IPv6 upstreams. |
| `zstd` | Boolean; `false` | Opt into fixed level-10 Zstandard uploads; no quality/level knob. Default compression threshold is 1,024 bytes; only smaller encoded bodies are used. Encoding failures fall back to raw bytes. |
| `souffle_pout` | Boolean; `false` | Fold chat assistant reasoning into a `<think>` block in `content`. Changes the content representation; native paths bypass it. |
| `extra_headers` | Object of string values; `{}` | Case-insensitive replacement of allowed outbound headers after built-in/native headers. Session filtering runs afterward. |
| `session_filter` | `false`, `true`, or mode object; off | Strip/rotate blacklisted metadata. See the interaction warnings below. |

Unknown fields are not a reliable validation mechanism: a misspelled option may be ignored. Check current source and startup diagnostics rather than assuming the presence of a JSON key means it took effect.

## Environment overrides

Set these in the shell, service, or launcher environment that starts the proxy. Putting a tunable in the adjacent `.env` does **not** load it as a runtime override; that file is searched for `key_env` secrets. Environment overrides apply across loaded presets where relevant.

| Variable | Default / accepted setting | When to change it |
|---|---|---|
| `SOUFFLE_PROXY_HOST` | `127.0.0.1` | Change the listener address only with access controls in place; the proxy has no inbound authentication. |
| `SOUFFLE_PROXY_PORT` | `8799` | Avoid a port conflict or match your client setup. |
| `SOUFFLE_MAX_CONCURRENCY` | `20`; positive integer | Bound in-flight upstream work; more is not automatically faster. |
| `SOUFFLE_CONNECT_TIMEOUT` | `30.0` seconds | Adjust connection establishment allowance. |
| `SOUFFLE_READ_TIMEOUT` | `600.0` seconds | Bound upstream response/individual body waits. This is not a total generation or TTFT deadline. |
| `SOUFFLE_MAX_RETRY` | `15`; positive integer | Total attempt budget, including the first attempt—not 15 additional retries. |
| `SOUFFLE_MAX_BODY_BYTES` | `67108864` (64 MiB) | Bound request bodies; raise only for a real payload need. |
| `SOUFFLE_KEEPALIVE_EXPIRY` | `60.0` seconds; `0` disables | Set the HTTP/2 PING keepalive interval, despite the variable's name. Not the HTTP/3 idle-timeout knob. |
| `SOUFFLE_HTTP3` | Unset: preset; `1`/`true` on, `0`/`false` off | Force transport across presets, typically for comparison/troubleshooting. |
| `SOUFFLE_ZSTD` | Unset: preset; exact `1` on, `0` off | Force upload compression on/off. Other values defer to the preset. |
| `SOUFFLE_ZSTD_MIN` | `1024` bytes | Change the minimum body size eligible for compression. No level variable exists. |
| `SOUFFLE_POUT` | Unset: preset; `1`/`true` on, `0`/`false` off | Force chat reasoning folding across presets; still bypassed on native paths. |
| `SOUFFLE_LOG_LEVEL` | Normal; `verbose` adds detail | Troubleshoot with more stdout/stderr detail, never file logging. |
| `SOUFFLE_INSECURE_TLS` | Off; `1` enables | Self-signed test environments only. Do not use to paper over production certificate failures. |
| `SOUFFLE_WRITE_TIMEOUT` | Deprecated and ignored | Remove it; use `SOUFFLE_READ_TIMEOUT`. |

A nonempty process environment secret takes precedence over `.env`. If a freshly edited key appears not to work, check for a stale inherited value before changing the preset.

## Combinations and sharp edges

| Combination / decision | What to expect |
|---|---|
| `inject` plus `session_filter` | Filtering runs after injection; blacklisted settings can disappear even when forced by the preset. |
| Session filtering plus reasoning settings | Top-level `reasoning_effort` and `service_tier` are removed. Nested `reasoning.effort` and `reasoning.summary` survive. Opt in only if that matches your intended request. |
| `extra_headers` plus `session_filter` | Final filtering wins over header overrides. A stripped identity cannot be restored through `extra_headers`. |
| Native mode plus chat-only guards | Folding, repetition detection, prepend/append are bypassed, not protocol-converted. Startup labels the bypass. |
| HTTP/3 plus Zstandard | Independent opt-ins: require both transport support and acceptance of compressed request bodies. Neither is a universal speed switch. |
| Model/key rotation plus native continuation | Responses permits key rotation, not model/base rotation. Use keys compatible with the same encrypted history; there is no conversation-to-key pinning. Messages still requires one model/key/base. |
| Compression retention versus process memory | There is no fixed RSS/Working Set promise. Payload size, codec work, concurrency, and buffering still matter. |

### Session filtering modes

| Setting | Effect | Use when |
|---|---|---|
| `false` or absent | No filtering | Default; retain client metadata and configured knobs. |
| `true` or `{"mode":"strip"}` | Remove blacklisted body/header/query metadata | You explicitly want stripping and accept removal of blacklisted non-identity fields too. |
| `{"mode":"rotate","rotate_every":88}` | General stripping plus replacement of existing recognized correlation carriers | You need a consistent replacement identity for a bounded number of logical requests. |

In rotate mode the interval defaults to 88 and must be a positive integer. Each logical forwarded request reserves once, including native compact/token-count requests; retries reuse that reservation. Failed/cancelled requests may consume reservations. State is bounded, in-memory, and idle-expiring; restart/eviction resets it. No missing carrier is invented and unidentified requests do not share a global fallback identity.

`input`, `messages`, `tools`, `functions`, `text`, and `response_format` are opaque protected subtrees. Filtering does not authorize stored-ID continuation or rewrite history. It adapts Nayumi-compatible stripping, but cannot prove how a provider counts sessions or applies limits.

### Header overrides

Use `extra_headers` for allowed metadata such as `User-Agent` or a custom routing header. Values must be strings; invalid names/values, case-colliding names, and protected names fail startup. Replacement is case-insensitive and does not append a duplicate value.

Protected names are `host`, `authorization`, `proxy-authorization`, `proxy-authenticate`, `www-authenticate`, `x-api-key`, `api-key`, `cookie`, `set-cookie`, `content-length`, `content-type`, `content-encoding`, `accept`, `accept-encoding`, `connection`, `transfer-encoding`, `keep-alive`, `te`, `trailer`, `upgrade`, `cache-control`, `pragma`, `expires`, `cdn-cache-control`, `cloudflare-cdn-cache-control`, and `x-accel-buffering`.

## Launch and retry choices

The executable accepts `--headless` and `--preset NAME` (also `--preset=NAME`). Repeat `--preset` up to twice. Unknown flags are ignored; there is no `--help` or `--version` contract. Check spelling and the startup summary.

| Situation | Choice / boundary |
|---|---|
| Interactive setup | Run with no flags in a terminal for menu/first-run setup. |
| Unattended use | Always pass `--headless --preset NAME`; `default` does not excuse a missing headless preset. |
| Two chat presets | Pass two names; local `deepseek-sol` selects slot 2, other IDs slot 1. |
| Retryable HTTP failures | 429, 500–504, 522, 524, 529 use the configured attempt budget and exponential backoff with jitter. |
| Chat HTTP 400 from a flaky relay | `cargo build --release --features retry-400` is an explicit compile-time opt-in. Default builds do not retry 400; genuinely bad requests will not improve by repetition. |
| Native HTTP 400 | Always terminal, including with `retry-400`. Native errors retain upstream status/body/relevant headers rather than Chat's edge-error translation. |
| Responses SSE `response.failed` before output | Can retry before the first generated delta while holding the bounded initial prefix (32 KiB guard); retries keep the same model/body/session reservation; configured keys advance round-robin on each attempt. |
| Ambiguous native transport failure, timeout, or failure after forwarding | No automatic replay. The client decides whether another generation is appropriate. |
| Chat stream fails after output | The transfer breaks rather than silently succeeding; the client owns recovery. Selected pre-output resets have a separate capped eight-reconnect budget. |

## Upgrading from Brotli

Legacy preset `brotli` is rejected; there is no alias. Rename it to `zstd`, preserving the boolean. Remove `SOUFFLE_BROTLI`, `SOUFFLE_BROTLI_MIN`, and `SOUFFLE_BROTLI_LEVEL` from launchers/services; use `SOUFFLE_ZSTD` and `SOUFFLE_ZSTD_MIN` instead. There is no replacement level knob.

Use an offline config copy and stop other writers. From the repository root:

```bash
python scripts/migrate_zstd_config.py --config path/to/staged-config.json
python scripts/migrate_zstd_config.py --config path/to/staged-config.json --write
```

The first command is dry-run; only the full `--write` flag writes. The helper changes preset key tokens, not unrelated JSON or environment files. Invalid/ambiguous schemas, duplicate keys, conflicting fields, and symlink/reparse-point inputs are rejected. Exit 0 means validation succeeded, including a no-op; exit 2 means failure. Concurrent-writer checks are optimistic, not a lock. Migration does not install a binary or restart a process.

## Check the source when this page lags

- [Preset parsing, runtime defaults, launch flags, and retry dispatch](src/main.rs)
- [Native protocol validation and streaming](src/responses.rs)
- [Session filter policy](src/session_filter.rs)
- [Example presets](config.json.example)

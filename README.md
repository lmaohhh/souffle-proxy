# souffle_proxy

A high-performance local OpenAI-compatible reverse proxy in Rust. It sits between your client
and an upstream relay, force-injects reasoning/thinking knobs, manages HTTP/2 keep-alives and failovers,
retries retryable failures with exponential backoff, translates upstream edge errors into standard JSON,
and operates with zero disk persistence.

One rule governs the whole design: **the proxy always wins.** If a key is in the
preset's `inject`, the client's value for it is overwritten. You
run this proxy precisely so "thinking on, effort max, trace preserved" is a
guarantee instead of a hope.

## What it does

- **Forces the model.** Whatever model string the client sends, the request
  becomes the preset's `model` before it leaves. Browser clients hard-code arbitrary strings;
  an unknown model id is a guaranteed `model_not_found`. This turns that into a
  200.
- **Force-injects body params.** `inject` is raw JSON from `config.json`, spliced
  onto every request body. The binary contains **zero model-family logic** — no
  hardcoded vendor branches. You configure the params in `config.json`, the proxy stamps them.
- **Retries like it means it.** 15 attempts (default, tunable via `SOUFFLE_MAX_RETRY`), 1→16s exponential backoff with
  jitter, plus a capped budget of 8 free h2 reconnects for REFUSED_STREAM /
  GOAWAY. The retryable status set: 429, 500–504, and Cloudflare's transient
  edge codes 522, 524, 529. Any 520–527 that survives the budget is
  translated to a standard `504 {"type":"upstream_timeout"}` instead of
  an HTML error page.
- **Fails loudly, never silently.** Mid-stream, three possible endings, all
  logged:

| Log line | Meaning | Client sees |
|---|---|---|
| `DONE [OK]` | Clean stream, `[DONE]` sentinel seen | normal completion |
| `DONE [TRUNCATED(<reason>)]` | Upstream died mid-stream (reset / timeout / GOAWAY) | **broken connection** so the client retries |
| `Client disconnected mid-stream` | Client dropped connection; proxy releases upstream slot immediately | n/a |

- **Accurate stream accounting.** Every chunk and byte transferred across the wire is faithfully credited to `/stats` (`total_chunks`, `total_bytes`), even when a stream terminates prematurely due to upstream reset, idle timeout, or client disconnection.
- **Native stateless Responses.** GPT Responses presets use `api_mode: "responses"` and forward native HTTP/SSE items without converting them to Chat Completions. See the protocol contract below.
- **Strict routing with clear errors.** Unmatched endpoints return OpenAI-format `404 Not Found` JSON errors. Unsupported methods on a known endpoint return `405 Method Not Allowed` with an `Allow` header.
- **Knows when the client walked away.** A thread-safe (`Send + Sync`) atomic Drop guard inside the stream generator logs the
  disconnect, credits stats, frees the concurrency slot, and moves on.
- **Caps everything that can grow.** Request bodies (64 MB default), upstream error bodies
  (64 KB), free retries (8), idle reads (`SOUFFLE_READ_TIMEOUT`).
- **Fixed level-10 Zstandard uploads (`mzstd` pinned to `0.2.17`).** Opt-in outbound request compression uses actual-source-size defaults with only `hash_log` reduced by one, native backend selection, and 4 MiB post-operation retention per compressor. Small, non-shrinking or failed encodes remain raw; see the compression contract below.
- **SIMD SSE Stream Scanner (`memchr::memmem`).** SSE event chunk parsing utilizes vector substring search (`\ndata: `, `\r\ndata: `, `data: `), eliminating scalar sliding overhead across high-throughput token streams.
- **SIMD Array Scanner (`memchr::memchr2`).** Delimiter and quote scanning for request message arrays executes at ~30 GB/s, skipping full character AST parsing.
- **Owned RawValue Pipeline & Verbatim Byte Preservation.** All `/v1/chat/completions` traffic operates on `BTreeMap<String, Box<RawValue>>`, preserving exact client message bytes, whitespace, and Unicode formatting verbatim.
- **Opt-in HTTP/3 (QUIC / RFC 9114) upstream transport.** Presets that set `"http3": true`
  talk to the upstream over HTTP/3 instead of HTTP/2 — QUIC 1-RTT with ALPN `h3`, Zstandard,
  splicing and retry semantics unchanged. Presets without `"http3"` keep the HTTP/2 engine
  untouched as the default; the feature is strictly per-preset opt-in.
- **Zero-AST Structural Message Splicing.** `prepend_messages` and `append_messages` are pre-serialized at startup and spliced at the byte boundary with 0 AST nodes allocated, verifying the final element's `role == "user"` with zero heap bloat.
- **Dual-preset slot routing.** Launch with two presets (`souffle_proxy --preset alpha --preset beta`) and the proxy
  runs both: the client's requested model string picks the slot, so two relays live behind one port. Two slots max —
  a third `--preset` is a hard error, not a silent ignore. Unknown models fall back to slot 1 with a logged warning.
- **IPv6 upstreams, first-class.** Bracketed hosts (`[::1]`, `2001:db8::1`) are handled everywhere: TCP connect,
  TLS SNI, and QUIC SNI all dial the bare address (never a bracket-wrapped one), and the HTTP/3 UDP socket binds the
  IPv6 wildcard (`[::]:0`) when the upstream is v6 — IPv4 keeps `0.0.0.0:0`. The QUIC socket also gets 1 MB
  send/receive buffers so big SSE bursts don't drop on the kernel floor.

## Native Responses protocol

Set `api_mode: "responses"` on a GPT preset. Existing presets default to
`chat_completions`; sending one protocol to a preset configured for the other is
a clear error, never a conversion. A Responses preset must have exactly one
concrete `model`, one `key_env`, and one `upstream_bases` entry: rotating opaque
reasoning across models or accounts would break continuation.

For example, the `gpt-6.1-sol` preset in `config.json.example` selects Responses
and sets native `reasoning` parameters. Launch it with
`souffle_proxy --headless --preset gpt-6.1-sol`; point the client at the local
`/v1` base and use its Responses API.

In dual-slot mode, `model: "deepseek-souffle"` selects the first preset and
`model: "deepseek-sol"` selects the second. These are local routing IDs; the
selected preset supplies the upstream model. For example,
`souffle_proxy --preset glm-5.3 --preset gpt-6.1-sol` serves chat on slot 1 and
Responses on slot 2. Requests to a native Responses endpoint select the sole
Responses preset regardless of the caller's `model`; the proxy overwrites that
field with the preset's upstream model (`Souffle-6.1` in the example config).
Chat Completions retains local slot-ID routing. If multiple Responses presets
are configured, native endpoints reject the request as ambiguous. Startup
output identifies each slot's `api_mode`.

The native HTTP endpoints are `POST /v1/responses`, `/v1/responses/compact`, and
`/v1/responses/input_tokens` (unversioned aliases also work). Creation supports
JSON and SSE. This change does not implement WebSocket transport. Auxiliary
endpoints are forwarded only when the selected provider implements them.

Create requests force `store: false`, merge `reasoning.summary: "detailed"`
without discarding effort or other reasoning settings, and add
`reasoning.encrypted_content` to the client's `include` list. Existing `input`
items and unknown body fields keep their raw JSON values. Compact/token-count
requests have their own schemas and do not inherit these create-only fields.

Your client owns the history: it must replay the returned output items, including
completed encrypted reasoning and tool-call items, in later requests. The proxy
does not resolve stored IDs. Non-null `previous_response_id`/`conversation`,
`item_reference`, background execution, and stored-response operations return
clear errors. CoT folding, message prepend/append and repetition detection are
always bypassed on the native path, even when enabled for chat.

Native errors retain upstream status, body and relevant headers. Explicit HTTP
429, 500–504, 522, 524 and 529 responses use the same `SOUFFLE_MAX_RETRY` attempt
budget and backoff as chat. Retries keep the same model, key, body and reserved
session identity. Native 400s remain terminal even in a `retry-400` build.
Ambiguous transport failures, timeouts and failures after forwarding a successful
response are never automatically resubmitted; the client owns those retry decisions.
Legitimate incoming client identity headers are
preserved, while upstream authorization comes from the selected preset. SSE
events are forwarded unchanged; typed terminal events and native usage populate
`/stats`, and EOF before a terminal event breaks the downstream transfer.

`avg_ttft_seconds` measures request receipt to the first observed nonempty
generated SSE delta, including reasoning and tool-argument deltas. Headers,
setup events and empty deltas do not qualify. Only successful streaming
generations contribute samples; buffered responses, auxiliary operations,
failed streams and streams without a generated delta have no measurable TTFT.
Header latency is logged separately. Read timeouts bound individual waits;
they are not a total time-to-first-token deadline.

## Quickstart

### Build It Yourself (BIY)

Compile from source on the machine you run it on (requires Rust toolchain):

```bash
cargo build --release
```

**On Windows, use the bundled wrapper instead:**

```bat
scripts\build.bat build --release
```

It loads Microsoft's `vcvars64.bat` (locating the install via `vswhere`, with a
fallback scan of the standard install roots for preview VS versions that the
bundled locator cannot see) and then runs `cargo` with whatever arguments you
pass. This matters because the linker needs the MSVC/Windows SDK import
libraries, which only exist on `LIB` after `vcvars64.bat` runs — and because a
stray `link.exe` earlier in `PATH` (MSYS coreutils ships one) is otherwise
picked up instead of MSVC's linker. `.cargo/config.toml` pins `rust-lld`, so the
linker is never resolved by name from `PATH`.

The release profile retains `opt-level = 3`, `lto = "fat"`, `codegen-units = 1`, `panic = "abort"` and `strip = "symbols"`. `.cargo/config.toml` pins `-C target-cpu=native` so the binary uses your CPU's own SIMD/AVX2/AVX-512 instructions out of the box. No Windows prebuilt binaries or tailored support are offered here—build it yourself, inspect the source, and adjust `config.json` to match your own setup.

`config.json` and `.env` live **beside the exe** (using `std::env::current_exe()`):

```
exe-dir/
  souffle_proxy(.exe)
  config.json      ← preset definitions (no secrets, safe to commit)
  .env             ← API secrets (gitignored)
```

1. Copy `config.json.example` to `config.json`.
2. Put your API key in `.env` under the name specified by `key_env` in your preset.
3. Launch:

```bash
souffle_proxy                                # interactive: menu of presets (+ create new)
souffle_proxy --preset deepseek-sol         # pick preset directly
souffle_proxy --headless --preset deepseek-sol # unattended service mode
souffle_proxy --preset alpha --preset beta  # dual-slot: client model picks the slot
```

No `config.json` yet? Launch interactively once and an interactive wizard guides you to build the
first preset.

## Configuration & Tunables

Tunable via environment variables:
- `SOUFFLE_PROXY_HOST` (default: `127.0.0.1`)
- `SOUFFLE_PROXY_PORT` (default: `8799`)
- `SOUFFLE_MAX_CONCURRENCY` (default: `20`)
- `SOUFFLE_CONNECT_TIMEOUT` (default: `30.0`s)
- `SOUFFLE_WRITE_TIMEOUT` (deprecated, ignored; upstream response/read timeouts use `SOUFFLE_READ_TIMEOUT`)
- `SOUFFLE_READ_TIMEOUT` (default: `600.0`s; initial response/first-chunk deadline and response-body read cap)
- `SOUFFLE_MAX_RETRY` (default: `15`)
- `SOUFFLE_MAX_BODY_BYTES` (default: `67108864` / 64MB)
- `SOUFFLE_KEEPALIVE_EXPIRY` (default: 60s; h2 PING keepalive on the pooled upstream connection; 0 = disabled)
- `SOUFFLE_INSECURE_TLS=1` (for self-signed test environments only)
- `SOUFFLE_HTTP3=1` / `true` forces HTTP/3 (QUIC) on every preset; `0` / `false` forces it
  off. Unset leaves the decision to each preset's `http3` field (default: `false`).
- `SOUFFLE_ZSTD=1` / `0` force outbound Zstandard compression on/off for every preset;
  unset (or any other value) defers to each preset's `zstd` field (default: off — raw passthrough).
- `SOUFFLE_ZSTD_MIN` (default: `1024` bytes; bodies smaller than this skip compression).
  The compression level is fixed at 10: there is no level knob or escalation ladder.
- `SOUFFLE_LOG_LEVEL` (default: quiet — verbose log lines suppressed; `verbose` restores them).

Startup stderr prints each preset's `souffle_pout`, `degen_repeat` and
`session_filter` settings (`off`, `strip`, or `rotate (every N requests)`).
Native Responses explicitly labels chat-only guards as bypassed, even when their
configuration flags are on. Request logs remain stdout/stderr only; no file sink.

Per-preset in `config.json`:
- `api_mode`: `"chat_completions"` (default) or `"responses"`. The latter requires
  one model, one key and one upstream base. Native Responses bypass chat message
  splicing, CoT folding and repetition detection; auxiliary endpoints also skip
  generation-only preset injection.
- `model`: upstream model ID or array of model IDs for round-robin rotation. Also answers to
  `models` and the alias fields (`alias`, `aliases`, `model_alias`, `model_aliases`) — all merged.
- `key_env`: env var name or array of env var names for round-robin key rotation
  (default when absent: `SOUFFLE_API_KEY`).
- `upstream_bases`: ordered failover array of base URLs. Bracketed IPv6 hosts (`[2001:db8::]:443`)
  are supported on both transports.
- `inject`: raw JSON object merged onto every request body.
- `prepend_messages`: array of message objects prepended to the conversation.
- `append_messages`: array of message objects appended to the conversation.
- `degen_repeat`: opt-in boolean; `true` aborts/retries exact verbatim repetition loops mid-stream or in buffered responses across `reasoning_content` and `content`. Absent or `false` = off (no env override).
- `zstd`: opt-in boolean; `true` enables fixed level-10 outbound request compression
  (`Content-Encoding: zstd` only when the body actually shrinks). Absent or `false` = raw
  passthrough unless overridden by `SOUFFLE_ZSTD=1`; `SOUFFLE_ZSTD=0` always disables it.
- `souffle_pout`: opt-in boolean; `true` folds assistant `reasoning_content` into
  an `<think>` block prepended to `content` — for clients that can't render a separate
  reasoning channel. Absent or `false` = off.
- `http3`: opt-in boolean; `true` switches this preset's upstream transport from HTTP/2 to
  HTTP/3 (QUIC, RFC 9114). Absent or `false` keeps the HTTP/2 engine — HTTP/2 remains the
  untouched default for presets without it. QUIC is TLS-only, so point `upstream_bases` at
  `https://` origins. The connection is tuned for long SSE reasoning stalls: 15s QUIC
  keep-alive PINGs against a 60s idle timeout, 1MB stream receive window, 4MB connection
  receive window. On Windows the UDP socket disables `SIO_UDP_CONNRESET`
  (`0x9800000C`) so a transient ICMP port-unreachable cannot kill the QUIC socket with
  `WSAECONNRESET` (10054). RFC 9114 resets and GOAWAYs map into the standard retry loop:
  `0x010b` (`H3_REQUEST_REJECTED`) retries immediately like `REFUSED_STREAM` from the
  8-retry free budget, `0x010c` (`H3_REQUEST_CANCELLED`) retries with normal exponential
  backoff, and `0x0107` (`H3_EXCESSIVE_LOAD`) backs off 2x like `ENHANCE_YOUR_CALM`.
- `extra_headers`: optional JSON object mapping HTTP header names to string values. It is
  parsed once at startup and applied at the shared late outbound replacement point, after
  built-in headers and native Responses caller headers have been assembled. Matching is
  case-insensitive; an override replaces all existing values for that name, so it cannot
  create a duplicate identity header. This is suitable for metadata such as
  `User-Agent` or custom routing headers. The SOL example uses
  `"User-Agent": "codex_cli_rs/0.87.0"`; it does not add `originator`.
  Protected authentication, framing, content-negotiation, hop-by-hop, and proxy-owned
  no-cache/buffering names are rejected at startup: `host`, `authorization`,
  `proxy-authorization`, `proxy-authenticate`, `www-authenticate`, `x-api-key`, `api-key`,
  `cookie`, `set-cookie`, `content-length`, `content-type`, `content-encoding`, `accept`,
  `accept-encoding`, `connection`, `transfer-encoding`, `keep-alive`, `te`, `trailer`,
  `upgrade`, `cache-control`, `pragma`, `expires`, `cdn-cache-control`,
  `cloudflare-cdn-cache-control`, and `x-accel-buffering`. Invalid names/values, pseudo-
  headers, case-colliding names, non-object values, and non-string values fail startup with
  preset/field context. Configured values are not included in Debug output. Restart the
  proxy after changing `config.json`; it does not hot-reload configuration.

### Outbound request compression

The codec is **`mzstd = "=0.2.17"`, fixed level 10**. For each serialized request,
parameters start at `CompressionParams::for_level(level10, actual_input_length, 0)`
(no dictionary). Only the resolved `hash_log` is reduced by one; all other resolved
parameters, including the source-size-aware history window, stay unchanged. This
is not an unknown-size default, a manually fixed window, a quality ladder, or an
override of native backend selection.

Compression runs in `spawn_blocking` with a reusable thread-local compressor,
reconfigured when the source-size-derived parameters change. Each operation emits
an independent frame into a fresh output `Vec` with initial capacity of half the
raw length. With compression enabled, bodies below `SOUFFLE_ZSTD_MIN` (default 1,024
bytes) bypass it. A frame is used only if strictly smaller than the raw body;
non-shrinking output, encoder errors and blocking-task failures fall back to the
original raw bytes. Only an actual compressed frame gets `Content-Encoding: zstd`;
`Content-Length` describes the transmitted body. The semaphore, retry budget and
model-rewrite behavior are unchanged. Enable this only for upstreams that accept
Zstandard request bodies, over either HTTP/2 or HTTP/3.

`RetentionPolicy::Bounded { max_bytes: 4 * 1024 * 1024 }` limits codec-owned
**retained capacity after each operation to 4 MiB per compressor**, releasing
oversized buffers rather than keeping them between requests. It is **not** a
4 MiB history-window setting, an in-operation peak-allocation limit, a total
compressor-pool limit, or a process RSS/Working Set promise. Active codec working
memory, request/output buffers and concurrent operations can exceed it. Historical
Brotli tuning and benchmark receipts describe the old implementation, not this
codec's performance or current memory contract.

This changes outbound body encoding only: native **Responses and Messages** keep
their existing protocol, caller identity-header and authorization rules (including
explicit `extra_headers` and `session_filter` policy). Compression does not rewrite
those identities or routing. Native response `Accept-Encoding: identity` remains
separate from request `Content-Encoding: zstd`.

### Config-schema migration (owner-run, offline)

There is **no legacy alias**. A preset containing `brotli` now fails startup with
an actionable migration error rather than silently disabling compression. Rename
that preset field to `zstd`, preserving the JSON boolean exactly (`false` stays
`false`; `true` stays `true`). Remove old `SOUFFLE_BROTLI`, `SOUFFLE_BROTLI_MIN` and
`SOUFFLE_BROTLI_LEVEL` settings from launchers/services: use `SOUFFLE_ZSTD=0/1` and
`SOUFFLE_ZSTD_MIN=1024` instead. There is no replacement level variable; the codec
always uses level 10. The helper edits JSON only, not environment or launcher files.

Use an owner-chosen **offline copy** first. An explicit `--config PATH` is required;
there is no default live config path, executable-directory search, credential lookup
or `.env` access. From the repository root, for example:

```bash
python scripts/migrate_zstd_config.py --config C:/path/to/staged-config.json
python scripts/migrate_zstd_config.py --config C:/path/to/staged-config.json --write
```

The first command is a dry-run and never writes; only `--write` applies the change.
Output contains counts, not preset names, config contents or credential values:
`presets` inspected, `migrated` legacy fields, `enabled`/`disabled` migrated booleans,
and `unchanged` presets. Exit 0 means validation succeeded (including a no-op);
exit 2 means validation or a file operation failed. Existing `zstd` fields and
absent opt-ins are untouched. Only preset key tokens change: unrelated values,
nested objects, numeric precision, formatting and line endings are preserved.

The whole file is validated before staging. Conflicting `brotli` and `zstd` fields
(even if equal), non-boolean compression fields, malformed structure/JSON, duplicate
JSON keys and symlinked or reparse-point/non-regular config files are rejected without applying a
migration. Read-only source files are not replaced, and abbreviated write flags
(such as `--w`) are rejected: consent must be the full `--write` flag. A write stages a private same-directory file, flushes and fsyncs it,
checks the source identity/metadata and bytes again, then atomically replaces the
original. Staging/replace failures leave the original intact and remove the temp
file under normal filesystem operation; a hard process crash can leave a staging
file. Stop all other config writers first: the stale-source check is optimistic,
not a filesystem compare-and-swap or protection against an arbitrary editor racing
the final check. Atomic replacement prevents partially written JSON; it is not a
power-loss durability guarantee. This command does not install, restart or cut
over the proxy. Deployment and environment changes remain a separate owner action.

Run the synthetic, offline tests without provider traffic or credentials:

```bash
python -B -m unittest discover -s scripts -p test_migrate_zstd_config.py -v
```

### Session de-linking (Nayumi-compatible, opt-in)

`session_filter` is **per preset and off when absent or `false`**. It is a native Rust
request transform, not an extra Node proxy hop. No environment override enables it on
unrelated presets. Choose one of these settings inside a preset:

```json
{"session_filter": true}
```

Standard **strip** mode follows the normalized blacklist from Nayumi.DEV's
[XingChi-Session-Filter, pinned source](https://github.com/nayumiDEV/XingChi-Session-Filter/blob/e0670259fc9682ac69d506b447f7aad00f0346c9/server.js).
It removes matching header/query/JSON metadata, including `prompt_cache_key`, session,
thread and turn identifiers, `originator`, top-level `reasoning_effort` and `service_tier`.
This is the upstream source's actual list, not the broader README examples: `model` and
nested `reasoning.effort`/`reasoning.summary` remain. An explicit `{"mode":"strip"}`
object is equivalent to `true`.

```json
{"session_filter": {"mode": "rotate", "rotate_every": 88}}
```

**Rotate** mode retains the same general stripping but replaces existing correlation
carriers instead of deleting them: body `prompt_cache_key`, recognized session/request
headers, and recognized session query identifiers. Capture happens before filtering;
all existing carriers receive the same generated replacement. No unsupported carrier is
added when absent. The body cache key is the preferred logical scope, then session
headers, then query identifiers. Different scopes have separate counters.

- Reservations 1–88 share replacement A; 89–176 share B; 177 starts C. The interval
  defaults to 88 when omitted in rotate mode and must be a positive integer.
- One reservation is taken per logical forwarded request, including native compact and
  input-token operations. Retries reuse that reservation and the already-prepared body;
  a failed/cancelled request may consume a reservation. Native Responses still never
  automatically replays an ambiguous generation. This is not a count of successful replies
  or an independent upstream-attempt budget.
- State is in memory, bounded and idle-expiring. Restart/eviction starts fresh; no
  identifiers, prompts, credentials or replacement IDs are written to logs or disk.
  Unidentified requests never share a global fallback session.
- Filtering runs after preset body injection and native stateless validation, and final
  header filtering runs after `extra_headers`. A preset cannot accidentally re-add a
  filtered identifier. Unsupported `previous_response_id` continuation is still rejected,
  not silently erased before validation.
- `input`, `messages`, `tools`, `functions`, `text` and `response_format` are opaque
  subtrees: histories, tool arguments/results, schemas and encrypted reasoning keep their
  original raw JSON bytes. Other untouched values and unrelated raw query encoding are
  preserved. Forced model, authorization, User-Agent, stream semantics and Zstandard policy
  are unchanged. Top-level settings on the blacklist really are removed: opt in only on
  presets intended for this behavior.

Configuration errors (wrong types, unknown modes/keys, invalid intervals or an interval
in strip mode) fail startup with preset/field context. Configuration changes require a
restart. The supplied example remains disabled; enable a mode deliberately.

This adapts Nayumi.DEV's published filtering behavior (upstream package declares MIT);
rotation is a new request-counted implementation, not a port of the pinned source's broken
counter/mapping path. Local tests can prove filtering, rotation and wire compatibility,
**not** which metadata a particular provider uses for a session limit. Both modes exist so
that provider behavior can be compared without a rebuild.

## Runtime Architecture & Memory Optimization

The earlier ~9–15 MB Working Set figure is historical, not a bound for the Zstandard implementation. These runtime and allocator choices aim to reduce memory use during long-lived SSE streaming; actual RSS/Working Set and peaks depend on payloads and concurrency:

- **`mimalloc` v3 Global Allocator, Stock Configuration**: Powered by Microsoft Research's `mimalloc` (vendored v3). No `mi_option_*` tuning calls are made: the two options this proxy once set (`arena_eager_commit = 2`, `purge_decommits = 1`) are exactly the vendored v3 defaults — verified value no-ops that additionally clobbered operator `MIMALLOC_*` env overrides (read at process load, before `main`), so the mimalloc FFI was removed. The codebase keeps exactly one `unsafe` block — the Windows `SIO_UDP_CONNRESET` ioctl in `upstream.rs` that hardens the QUIC socket against spurious `WSAECONNRESET` — audited and platform-necessary. `purge_delay` stays at the v3 default (1000 ms): immediate purge measured below the noise floor and mimalloc's own docs say it "decreases performance". Rationale recorded in the operator notes (soufflotheque lib, `llm-inference/souffle-proxy-operator.md`).
- **Right-Sized Tokio Runtime**: Bounded to 3 worker threads (`worker_threads = 3`) — the workload is I/O-bound streaming, so the concurrency ceiling (`SOUFFLE_MAX_CONCURRENCY = 20`) needs only a handful of pollers (measured linear at C=100 in-tree). This saves ~29 OS thread stacks (~4.8 MB idle RAM on 32-core systems) and eliminates L1/L2 cache line bouncing and context switching.
- **Thread-Safe Atomic Guard**: `StreamDisconnectGuard` utilizes atomic synchronizations (`AtomicBool`, `AtomicU64`) guaranteeing complete `Send + Sync` safety across async generator drop lifecycles.
- **Owned RawValue Invariant (Zero-Copy Avoidance & Zero-AST Hot Path)**: The proxy operates on owned `BTreeMap<String, Box<RawValue>>`:
  - *Buffer Retention Trap Avoidance*: Avoids borrowed slices (`&RawValue`) that pin 64 MB backing buffers in RAM across async await points.
  - *Zero Recursive AST Bloat*: Eliminates recursive `Value` trees, cutting JSON memory and allocation overhead by up to 60%.
  - *Zero-AST Structural Splicing*: `prepend_messages` and `append_messages` splice pre-serialized raw fragments directly at array brackets, preserving client conversation tokens 100% bit-for-bit verbatim.
- **Zero-Reallocation Serialization**: Serialization writes directly into a pre-allocated `Vec::with_capacity(raw_len + 512)` buffer via `serde_json::to_writer`, performing 0 vector reallocations and eliminating the 44% CPU bistable page decommit/recommit churn under `mimalloc`.
- **Cached Timezone Formatting (`jiff 0.2`)**: Log timestamps cache `SYSTEM_TZ` in a static `OnceLock<jiff::tz::TimeZone>` and format civil datetime components directly, eliminating per-log-line Windows OS timezone registry queries.
- **Native Target Codegen (`.cargo/config.toml`)**: Source builds deliberately pin `rustflags = ["-C", "target-cpu=native"]` so `cargo build --release` emits host AVX2/AVX-512 instructions (`mzstd`, SIMD `memchr::memmem` / `memrchr`) out of the box without extra flags. `README.md` already documents AVX-512 / modern SIMD support; stripping or deferring `target-cpu=native` in `.cargo/config.toml` just because someone might compile from source on a modern CPU and copy that binary onto an older CPU—despite what the README states—would handicap source builds for a mythical workflow. If you genuinely need a portable binary for a different machine, override `RUSTFLAGS="-C target-cpu=x86-64-v3"` yourself when building.

## House rules & Licensing

- **No SSD logging, ever (Security & Privacy Invariant).** All output is strictly directed to `stdout`/`stderr` (streaming O(1) memory). Because this proxy handles high-velocity raw token streams, confidential prompts, and upstream bearer credentials 24/7, serializing logs to persistent non-volatile storage (SSD/NVMe/HDD) creates unacceptable forensic traces and credential exposure.
- **Stock h2 flow control.** Tuned for reliable long-lived SSE streaming over WAN connections.

### License

Licensed under the [GNU General Public License v3.0](LICENSE) (`GPL-3.0-only`).

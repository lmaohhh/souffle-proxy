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
| Maximal Responses folding and bounded Codex recovery | `api_mode: "responses"`, `"souffle-codex": true`, `session_filter: false` | Use the implemented Codex mode for request-side folding/aliases; local fresh-chat recovery also needs a compatible native Codex installation and selected home. See [mode configuration](#souffle-codex). |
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
| Chat-only prepend/append, CoT folding, repetition guard | Available | Bypassed | Bypassed |
| HTTP/3, Zstandard, extra headers, session filter | Available | Available | Available |
| `souffle-codex` folding, aliases, and bounded recovery | Not supported | Opt-in for Create; mutually exclusive with classic session filtering | Not supported |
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
| `models` | Alternate spelling of `model` | Use one spelling only; providing both is rejected as ambiguous routing. |
| `alias`, `aliases`, `model_alias`, `model_aliases` | String or array; absent | Compatibility inputs that append upstream model candidates—not client-side display names. Use at most one alias spelling; multiple spellings are rejected. |
| `key_env` | String or array; `"SOUFFLE_API_KEY"` | Environment variable name(s), never key values. Multiple keys rotate per upstream attempt in Chat and Responses, including retries; all must resolve at startup. |
| `upstream_bases` | Nonempty URL array; a string is also accepted | Provider API base(s), e.g. `https://api.example.com/v1`. Chat failover handles connection failures; a reachable host's HTTP error is not an instruction to rotate bases. |
| `inject` | Object; `{}` | Force top-level body values. Nested objects are replaced whole in Chat/Messages; Responses has special rules above. |
| `prepend_messages` | Array; `[]` | Chat messages inserted before the client's conversation. |
| `append_messages` | Array; `[]` | Chat messages inserted after a final user message; otherwise not appended. |
| `degen_repeat` | Boolean; `false` | Chat verbatim repetition guard. No environment override. Buffered failures can retry; an already-forwarded runaway stream is aborted, not invisibly regenerated. |
| `souffle_stubborn` | Boolean; `false` | Use a [30-minute sleep budget](#launch-and-retry-choices) instead of `SOUFFLE_MAX_RETRY` for this preset. |
| `http3` | Boolean; `false` | Opt into upstream HTTP/3. Requires HTTPS; supports IPv4 and IPv6 upstreams. |
| `zstd` | Boolean; `false` | Opt into fixed level-10 Zstandard uploads; no quality/level knob. Default compression threshold is 1,024 bytes; only smaller encoded bodies are used. Encoding failures fall back to raw bytes. |
| `souffle_pout` | Boolean; `false` | Fold chat assistant reasoning into a `<think>` block in `content`. Changes the content representation; native paths bypass it. |
| `extra_headers` | Object of string values; `{}` | Case-insensitive replacement of allowed outbound headers after built-in/native headers. Session filtering runs afterward. |
| `session_filter` | `false`, `true`, or mode object; off | Strip/rotate blacklisted metadata. See the interaction warnings below. |
| `souffle_session_isolation` | Boolean; `false` | Native Responses Create: content-disambiguated affinity and one exact history-guard re-key. See [scope and bypasses](#responses-session-isolation). |

Unrelated unknown fields can still be ignored and preserved, so an arbitrary JSON
key is not proof a setting took effect. Recognized preset fields and routing
containers are duplicate-checked across **all presets**, even when the new mode is
off. Multiple `model`/`models` or alias spellings are rejected. Feature-like
misspellings, misplaced controls and case-colliding extra headers fail validation;
this is a shared config-admission tightening, not a silent old-config migration.
Unrelated opaque values/bytes are preserved by the writer; invalid input is never
repaired. Check source and startup diagnostics for any other option.

## Responses session isolation

`souffle_session_isolation` is a strict per-preset boolean, default `false`.
Enable it only on a native Responses preset. It does **not** require Codex,
classic `session_filter`, a local Codex installation, or history folding.
For example, this saved-config fragment is parser-tested (merge it into the
chosen preset; it is not a launch-time override):

```json
{
  "presets": {
    "responses-example": {
      "api_mode": "responses",
      "model": "provider-model",
      "key_env": "PROVIDER_KEY",
      "upstream_bases": ["https://provider.example/v1"],
      "souffle_session_isolation": true,
      "souffle-codex": false,
      "session_filter": false,
      "inject": {}
    }
  }
}
```

This is a compatibility **workaround**, not a recovered provider algorithm or a
promise of production availability. Create requests get a versioned SHA-256
identity from original ingress identity **and the complete first-user content**.
JSON whitespace, object-key order and Unicode-escape spelling do not change its
semantic digest. Later turns do not participate. A changed first-user compaction
summary deliberately starts a cold cache. Effective API/slot/preset, upstream,
model and selected authentication/organization/project are separate namespaces;
only fingerprints, never credentials or history, are retained in session state.

Ingress precedence: `session_id`, `x-session-id`, `session-id`,
`x-codex-session-id`, `x-session-affinity` headers; body `session_id`,
`conversation_id`, then `prompt_cache_key`; otherwise a namespaced first-user
identity. Every supported request still includes the first-user digest, even
with an explicit shared session header. Outbound `prompt_cache_key`, present body
`session_id`/`conversation_id`, and those recognized headers coordinate to one
`sp-si-v1-...` identity. A `session_id` header is introduced. Arbitrary metadata,
including `x-client-request-id`, is not repurposed.

Only a complete, bounded HTTP **400 JSON** structured error with code
`session_turn_limit_exceeded` **and the exact observed history-regression /
sliding-window diagnostic** authorizes the one re-key recovery. The existing SSE
inspector also accepts equivalent direct `error` and nested `response.failed`
envelopes at HTTP 400 or successful status, before output and at clean error-only
EOF. Unknown/malformed/truncated/oversize envelopes, mixed diagnostics,
substantive text/reasoning/tool output and ambiguous transport failures never
allow this feature's replay. Numeric 100/105-turn caps and the code alone do not
qualify. Ordinary transient-status policy and the separate narrow upstream-loop
exception keep their existing shared-budget boundaries.

The single retry pins the selected upstream, credential and model; it patches
only affinity bytes in the already serialized request. History, instructions,
tools, call IDs, encrypted reasoning and settings are not rewritten by isolation.
It consumes the existing physical-send/backoff allowance, including rejected
400 submissions. `SOUFFLE_MAX_RETRY=1` allows no retry. Stubborn mode does not
create another guard allowance. A second rejection is forwarded intact. Concurrent
failures of one generation join the already advanced generation instead of
rotating it again; no state lock crosses network I/O.

Only rotated generations occupy the RAM table: at most **2,048 entries**, with
**24-hour idle expiry**. There is no disk state or background session task. Eviction
or restart restores the deterministic base and may cost another bounded recovery.
Identical first-user content under identical shared client IDs cannot be
disambiguated by this heuristic. One re-key may still fail; the error is returned,
not hidden behind provider/key/model fallback or invented history.

No meaningful first-user content, unsupported media/controls, duplicate transform
controls, malformed affinity carriers, stored `previous_response_id`/`conversation`
continuations and item references do not acquire an isolation identity. Existing
native admission/rejection wins. Supported content anchors are nonblank strings
(including string-form `input`) or nonempty standard input-text/image/file/audio
content-part arrays. Affinity query parameters are deliberately outside this
header/body grammar and bypass isolation, including percent-encoded names. Compact,
InputTokens, Chat and Messages retain their existing behavior; true is invalid on
non-Responses presets. Missing/false branches out before hashing or state lookup.

If `souffle-codex` is also explicitly enabled, its existing history folding runs
**once** before submission. Isolation then owns the final alias and precommit
recovery: no second legacy alias rotation/recovery loop, proactive rotate-after,
or transport replay is layered over it. Retry history is the exact prepared
history, not a new fold. Keep Codex false when byte-exact original history is the
goal. Classic filtering, when explicitly selected without Codex, runs before the
final isolation alias; keeping it false is the straightforward configuration.
No live configuration or serving executable is changed by building this option.

## souffle-codex

**Implemented and tested.** Enable `"souffle-codex": true` inside a Responses preset
for maximal history folding, coordinated session aliases and bounded pre-output
retries. Keep `session_filter` false or absent in that preset. Automatic local
fresh-chat recovery additionally needs a compatible native Codex app-server,
selected Codex home and private recovery store.

The mode is off by default because it changes history representation and recovery
behavior, not because implementation or PGO qualification is unfinished. The
[completed verification and its limits](README.md#build-and-verification) distinguish
source tests, exact-binary synthetic checks and deployment-specific compatibility.
The settings below describe the available mode, its prerequisites and its safety
boundaries.

| Preset control | Type / default | Boundary |
|---|---|---|
| `souffle-codex` | Boolean; missing/false off | True requires `api_mode:"responses"`; preset scope only. |
| `souffle-codex-fold-policy` | `"maximal"` only; default maximal | `windowed` is rejected, not a hidden recovery stage. |
| `souffle-codex-keep-turns` | Absent, or exactly the JSON integer `100`; ignored | No implicit threshold/target. Other numbers, strings, null and fractional spellings are invalid, even with the mode off. |
| `souffle-codex-rotate-after` | JSON integer `0..9007199254740991`; default `0` | Reactive-only default. Positive deliberate K counts actual admitted attempt preparations; K+1 rotates, retries count. No provider cap is assumed. |

`SOUFFLE_MAX_RETRY` is a **launch environment variable**, not a preset JSON control.
It defaults to 15, accepts positive platform-representable integers above 15, and
uses the existing fallback 15 for unset/zero/negative/nonnumeric/overflow input.
By default, enabled Create shares one physical-send allowance across HTTP,
transport and session failures, including the first send. With `souffle_stubborn`,
each admitted wait after a submission permits one more send. Connection readiness
waits share the same sleep budget. Neither mode grants free reconnects.
Alias preparations are distinct from physical submissions; a committed
preparation is not rolled back by a later local serialization/connection failure.
No new preparation/credential/rotation may be allocated after allowance exhaustion.
The subsidiary fold/keep/rotate controls are validated even when the switch is off.

Classic strip or rotate plus new true in the **same preset** is fatal, including
unused/default presets. Normal Windows CMD displays the exact text
`turn off either the stripping or nayumi`, large/bold/red for 10 seconds, then exits
only the proxy nonzero. Explicit `--headless` exits immediately with no new window.
Separate valid presets can use different modes. No auto-migration/disable/precedence.
Feature controls are duplicate-aware; root/misplaced/lookalike keys and ambiguous
routing containers are not a way to enable a mode. Invalid config is never repaired
or rewritten, and diagnostics must not echo secrets.

| Operation | New-mode work |
|---|---|
| Admitted `/v1/responses` or `/responses` Create | Maximal fold, source-compatible alias preparation and bounded precommit recovery. Existing shape/stateless/slot admission wins. |
| Caller compact/input_tokens, versioned or not | Existing native validation/injection/retry boundary, no new fold/alias/event checkpoint work. |
| Chat Completions / Messages | New true is invalid for these presets; ordinary/classic operation unchanged. |
| Health/models/stats/rejected/stored routes | No new recovery send/state creation. `/stats` schema stays unchanged. |

Maximal protects the latest exact lowercase user **group**, not the whole following
suffix; eligible trailing completed groups may fold. Linked calls/results merge;
unsafe/opaque/authority/unsupported media remain native under source rules. Added
worker `agent_message`, `author`, `namespace` and
`internal_chat_message_metadata_passthrough` are recognized only with the existing
plain-metadata restrictions; encrypted/signed/binary-bearing metadata stays native.
Literal archive recognition, source media limits, fallback collisions and supported
raw-value rules are compatibility limits, not a universal losslessness guarantee.
Fold cache 64 entries/32MiB/24h and alias state 2048 entries/24h stay RAM-only. Restart
loses them; no disk cache, new estimate headers or history-metrics subsystem.

Supported seed precedence: `session_id`, `x-session-id`, `session-id`,
`x-codex-session-id` headers, body `session_id`, body `conversation_id`, then nonempty
`prompt_cache_key`, then first exact user JSON. Explicit strings use JS UTF-16 length
<=4096. No seed means no anonymous bucket. Effective selected auth/model/base scopes
aliases; caller credentials do not own them. Equal supported carriers coordinate;
independent cache routing is unchanged. Retry preparations and physical sends are
distinct. Five reactive rotations are a **sublimit**, not five extra sends.
The default policy uses 1/2/4/8/16-second centers and ±25% jitter. Both policies
cap the center **before** jitter, not the final delay.
`Retry-After` does not schedule retries (it may still be forwarded in a final
response). There is no automatic compact endpoint/trigger/Chat summary.

For enabled Create, charged transport failures and response-header timeouts may
be retried **before downstream commitment**, within the selected retry budget. Such
ambiguous POST retries can repeat billed or upstream work; the allowance is not
exactly-once delivery. This differs from app-server recovery: an uncertain
`thread/start` or `turn/start` stays reserved and is never automatically resent.
Accepted downstream response head (even with zero body) or substantive output
closes HTTP replay. Safe complete-event inspection examines at most 256 KiB (or the
smaller configured body cap) before forwarding; unknown/malformed/substantive
frames and inspection limits may close recovery earlier. Original prefix,
overflow chunk and remainder are retained, not reserialized or spliced from a new
generation. Failed/incomplete HTTP 200 and sticky stream errors are not success;
EOF/reset must not invent completed/DONE. Native successful response encoding
remains identity-only; capsules do not enable compressed-success SSE.

### Observer, paths and current-state storage

An enabled active mode watches **all local chats in the selected Codex home**, not
only this preset's traffic. Exact trigger:

```text
stream disconnected before completion: Encrypted function output content could not be decrypted or decoded
```

It must be a matching WARN/ERROR row in the selected home's `logs_2.sqlite`, under
`codex_core::responses_retry%` or `codex_core::session%`. Text in a client request
or generated response is not incident authority; there is no generic context/
429/session-error trigger. New/replaced database cursors baseline current MAX(id),
so old incidents are not replayed to reconstruct cleaned history. Latest failed turn,
ancestry/no-newer-work, active descendants, goals/archive/Stop and current source
permission checks remain mandatory. Automatic continuation requires supported
`never` plus saved plaintext requests. Interactive approvals/input, unsupported
settings, missing IDs or uncertain effects remain **review**, never auto-approval.
**Local-account trust.** Recovery launches your separately installed native Codex
`app-server --stdio` as an owned child. You trust your local OS account and the
operator-selected installation. Absolute-path/type/canonicalization, compatible
reparse and best-effort boundary identity checks remain, with private recovery-store
ACLs and atomicity. Selected-home snapshots do not hold restrictive lifetime
home/ancestry deny-write/delete pins, and launch does not require the former full
execution-volume-root ACL predicate. Writable ancestors can change paths between
validation and native opens; these checks are not continuous home/image binding
or hostile-local-user isolation. No fork, embedded Codex, VM or broker is supplied.
No wrapper `.cmd`/`.ps1`, helper extraction, Node/Python worker/service/autostart.
Preparation and continuation are real model turns and Codex-owned history writes;
preparation's requested no-tools behavior is not enforced tool isolation. A single
completed preparation turn, not a verified exact marker/tool ban, is the source
readiness rule. Source provider/model/effort/cwd/supported permission settings are
checked again against the **new destination**; no provider fallback, source
resume/fork/decryption or full Desktop/plugin/connector/goal clone is promised.
Default app-server limits are 2 MiB/frame, 8 queued frames, 60 seconds per RPC/
turn-wait and a 2-second owned-child shutdown grace. A timeout closes send
authority; it does not establish that external work stopped. Compatibility depends
on the installed native app-server schema and provider; unsupported combinations
make recovery unavailable rather than authorizing a fallback.

| Launch environment | Resolution / explicit failure |
|---|---|
| `SOUFFLE_CODEX_HOME` | Takes precedence over standard `CODEX_HOME`, then current OS user's `.codex`. Selected home's all-chat scope is deliberate. |
| `SOUFFLE_CODEX_EXECUTABLE` | Native executable override; explicit bad path means recovery unavailable, not fallback to another install. Otherwise bounded verified native candidates/PATH only. |
| `SOUFFLE_CODEX_STORE` | Replaces store root; canonical-home fingerprint is still appended. Empty/malformed overrides fail recovery config, never become CWD-relative. |

Windows default root: `%LOCALAPPDATA%\souffle-proxy\codex-recovery`. macOS rule:
`$HOME/Library/Application Support/souffle-proxy/codex-recovery`; Linux rule:
`$XDG_STATE_HOME/souffle-proxy/codex-recovery` or
`$HOME/.local/state/souffle-proxy/codex-recovery`. Rules are not cross-platform
execution certification. Validate ownership/reparse/home-store separation before
automatic work. Process environment wins; no registry polling/discovery writeback.
The verified Windows npm-native tail under `%APPDATA%` is
`npm/node_modules/@openai/codex/node_modules/@openai/codex-win32-x64/vendor/x86_64-pc-windows-msvc/bin/codex.exe`;
do not substitute the adjacent launcher.

```powershell
# Current launch environment only; choose your reviewed native CLI.
$env:SOUFFLE_CODEX_HOME = Join-Path $HOME '.codex'
$env:SOUFFLE_CODEX_EXECUTABLE = 'C:\PATH\TO\NATIVE\codex.exe'
$env:SOUFFLE_CODEX_STORE = Join-Path $env:LOCALAPPDATA 'souffle-proxy\codex-recovery'
```

Persistent Windows users may set these exact names with
`[Environment]::SetEnvironmentVariable(name,value,'User')`, verify via
`[Environment]::GetEnvironmentVariable(name,'User')`, then use a refreshed launcher.
Do not change PATH with `setx`, embed API keys or overwrite unrelated clients'
`CODEX_HOME`. No live restart is implied.

```bash
export SOUFFLE_CODEX_HOME="$HOME/.codex"
export SOUFFLE_CODEX_EXECUTABLE='/ABSOLUTE/PATH/TO/VERIFIED/native-codex'
export SOUFFLE_CODEX_STORE="$HOME/.local/state/souffle-proxy/codex-recovery"
```

Unset the three feature overrides to restore compiled defaults. Missing CLI or
unsupported schema makes recovery unavailable while valid HTTP traffic may remain.

**No disk logs**; stdout/stderr only. Exception: currently necessary immutable
checkpoint at Zstd21 (<=2MiB compressed/4MiB decoded), tiny current receipt at 10
(<=16KiB compressed/64KiB decoded). Decoder window 8MiB; active store 64MiB/1024 units;
pending queue 256; at most 4 workers/home and one elected volatile controller.
The service polls about every 5 seconds; queue, worker and capsule ceilings are
fixed implementation bounds, not new tuning knobs or a total process-RAM promise.
Home identity, not port/preset/store choice, owns election: a standby serves HTTP
without a second recovery controller. A mutex transfers ownership, not cleaned
completed-event memory. The two-claims/root/hour limit uses live RAM and necessary
active-session facts; cleanup plus restart does not preserve the whole window.
Export retains at most 8 source chats, 6,000 characters/item and 48,000 context
characters, subject to source prioritization/redaction. Decoder window is not the
Zstd21 encoder's working-memory bound; encoder cost remains to be measured.
Static checkpoint is sealed once/incident in RAM, never saved per normal turn/poll/
heartbeat; ordinary HTTP/fold/alias/cache/status work causes no recovery writes.
Receipts replace only essential current authority, no append journal. Finished,
resolved or explicitly abandoned work with no dependencies is cleaned, without
terminal tombstones. Unknown outcome is not deletion/resend authority. No plaintext
spill/extraction; Zstd is not encryption. Export remains bounded/redacted, not a full
transcript or exhaustive secret detector. Codex still owns its own history writes.

For review: use the bounded console reason/known destination ID to inspect the
**new destination** in Codex; do not repeat uncertain creates/turns. To stop new
recovery, stage all relevant `souffle-codex:false` and restart only an owned proxy
when safe; shutting it down does not prove accepted external work stopped. There
is no review HTTP endpoint, operator CLI, review web UI or automatic approval in
this implementation. Storage has explicit resolved/abandoned cleanup dispositions,
but no exposed operator command invokes them: unresolved manual abandonment needs
a separately reviewed maintenance path, not an invented command or deleting files
to force retry. Completed-history cleanup+restart loses past dedupe/rate/chain
memory; active sealed reservations can be reconciled, but permanent exactly-once
is not promised.

For rollback stage a **binary+compatible config+arguments** pair: disable/remove new
controls, retain old classic choices, preserve `.env`. An old binary ignoring new
keys is not new recovery support. Never replace a serving/agent-hosting proxy merely
to refresh environment variables; activation remains operator-controlled.

## Environment overrides

Set these in the shell, service, or launcher environment that starts the proxy. Putting a tunable in the adjacent `.env` does **not** load it as a runtime override; that file is searched for `key_env` secrets. Environment overrides apply across loaded presets where relevant.

| Variable | Default / accepted setting | When to change it |
|---|---|---|
| `SOUFFLE_PROXY_HOST` | `127.0.0.1` | Change the listener address only with access controls in place; the proxy has no inbound authentication. |
| `SOUFFLE_PROXY_PORT` | `8799` | Avoid a port conflict or match your client setup. |
| `SOUFFLE_MAX_CONCURRENCY` | `40`; positive integer | Bound in-flight upstream work; more is not automatically faster. |
| `SOUFFLE_CONNECT_TIMEOUT` | `30.0` seconds | Adjust connection establishment allowance. |
| `SOUFFLE_READ_TIMEOUT` | `600.0` seconds | Bound upstream response/individual body waits. This is not a total generation or TTFT deadline. |
| `SOUFFLE_MAX_RETRY` | `15`; positive platform-representable integer | Ignored for presets with `souffle_stubborn: true`. Otherwise total attempts including first; >15 supported, invalid/zero falls back to 15. Enabled Create counts physical submissions inside one allowance, without ordinary/chat free reconnects. |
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

**For an unreliable provider**, set `"souffle_stubborn": true` in that preset,
next to `model`, not inside `inject`. The other slot can keep its default policy.
Each request starts with an immediate send and its own **1,800 seconds of backoff**
instead of an attempt limit. The nominal waits are 0.35, 0.70, 1.40, 2.80, then
3.85 seconds repeatedly. Each wait gets independent uniform jitter from −50% to
+15% **after** the nominal cap, so ordinary capped waits range from 1.925 to
4.4275 seconds. Transport overloads that already double the wait still do so.

The proxy counts the exact scheduled delay, including jitter and any doubling.
A total of exactly 1,800 seconds is allowed. If the next delay would go over,
the proxy stops without shortening it or sending another request. This is **not
a wall-clock deadline**: upstream work and timeouts add time. Existing status,
replay and special-case limits still apply. A persistent failure can cause hundreds
of requests, so enable this only where the traffic and billing risk are acceptable.

| Situation | Choice / boundary |
|---|---|
| Interactive setup | Run with no flags in a terminal for menu/first-run setup. |
| Unattended use | Always pass `--headless --preset NAME`; `default` does not excuse a missing headless preset. |
| Two chat presets | Pass two names; local `deepseek-sol` selects slot 2, other IDs slot 1. |
| Retryable HTTP failures | 429, 500–504, 522, 524, 529 use the selected retry budget and exponential backoff with jitter. |
| Chat HTTP 400/401 from a flaky relay | `cargo build --release --locked --features retry-400` is an explicit compile-time opt-in. Default builds do not retry Chat 400/401s. |
| Native API HTTP 403 | The same `retry-400` feature opts into status-only 403 retries under the selected retry policy. Each retry logs the upstream status and a bounded error-body preview with its request ID. Default builds forward 403 without retry; native HTTP 400 remains governed by its separate exact-response rule. |
| Responses Create HTTP 400 | With or without `souffle-codex`, an exact upstream-loop diagnostic can retry at most twice **inside** the selected retry budget. The Chat flag has no effect. See below. |
| Other native HTTP 400 | Terminal, including `This conversation has reached 100 model turns.` Existing Codex Create recovery for selected structured session/request-limit errors is separate. Compact, input tokens and Messages do not use the loop exception. |
| Responses SSE `response.failed` before output | Ordinary/classic native path can retry while holding its bounded 32 KiB prefix; body/model/classic reservation stay stable and configured keys advance. Codex-mode recovery instead uses its shared physical-send allowance and source-compatible per-attempt alias preparation; see the [mode configuration](#souffle-codex) above. |
| Ambiguous native transport failure/timeout | Ordinary/classic native paths do not replay. Enabled Codex Create may retry charged precommit HTTP failures within the selected retry budget, with duplicate-work risk; uncertain recovery RPCs never resend. |
| Downstream native head/output already committed | No automatic replay, including a committed head with zero body. The client decides whether another generation is appropriate. |
| Chat stream fails after output | The transfer breaks rather than silently succeeding; the client owns recovery. Selected pre-output resets have a separate capped eight-reconnect budget. |

The loop exception requires an actual HTTP 400. The entire plain diagnostic or
error message must match `loop detected: request looped back from upstream ext-channel#26(zoowyoo.xyz)`
(the decimal channel and domain may vary; an `HTTP 400: ` prefix is optional).
Recognized JSON locations are `error.message`, `response.error.message` and the
`message` of a `type: "error"` object. An SSE error must be in a complete,
error-only stream through EOF. A mention in generated text does not count.
The proxy retries the same logical request before commitment, without asking for
a session rotation or a fresh chat. On exhaustion it forwards the last upstream
status, bounded body and relevant headers, including `Retry-After` if supplied.

## Build and verification scope

The `souffle-codex` implementation, source checks and selected Windows `retry-400`
PGO qualification are complete. See [build and verification](README.md#build-and-verification)
for the included test commands, recorded results and remaining testing limits.
Ordinary optimized builds can use the feature without PGO.

Qualification used authored synthetic loopback/native peers, not real conversation
histories. It does not establish compatibility with every installed Codex schema,
provider or non-Windows platform, production performance, extended continuity, or
exhaustive privacy/filesystem behavior. A changed executable needs its own checks;
old results do not certify a different build.

Console-only output and current-state storage bounds also apply during testing.
Zstd is not encryption, and Codex still writes its own history. Configuration
changes take effect after restarting the instance being managed; they do not
hot-reload or install a different binary.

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

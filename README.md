# souffle_proxy

A local Rust reverse proxy for Chat Completions, native Responses, and native Messages APIs. Put it between your client and an upstream provider to enforce a preset's model and request parameters, handle retryable failures, and keep long-lived streams moving.

HTTP/2 is the default; HTTP/3 and Zstandard uploads are opt-in. Request logs go to stdout/stderr, not files. The proxy enforces the JSON you configure—it cannot make a provider honor an unsupported reasoning knob.

**Need the knobs, not the tour?** See the [configuration matrices and when to use each option](CONFIGURATION.md). That reference is best-effort and may lag the code.

## Quickstart

### 1. Build

Install Rust, then build from the repository root:

```bash
cargo build --release --locked
```

On Windows, install Visual Studio Build Tools with **Desktop development with C++**, then use the wrapper from Command Prompt:

```bat
scripts\build.bat build --release --locked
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
- **Retries are bounded, not magic.** The default is 15 total attempts with exponential backoff and jitter for HTTP 429, 500–504, 522, 524, and 529. Chat also has a capped budget of eight immediate reconnects for selected transport resets.
- **Responses Create has one upstream-loop exception.** In both ordinary and `souffle-codex` mode, an HTTP 400 with the exact `loop detected: request looped back from upstream ext-channel#26(zoowyoo.xyz)` diagnostic (channel and domain vary) can retry twice before output or commitment. These retries use the same request, backoff and total allowance; they do not start a new session. Other 400s, including the 100-model-turn limit, remain final unless the existing Codex session/request-limit policy applies. See [retry choices](CONFIGURATION.md#launch-and-retry-choices).
- **Native replay has a firm boundary.** Ordinary/classic Responses can retry `response.failed` while holding its initial prefix; ambiguous native transport failures/timeouts are terminal on that path. Enabled Codex Create has its own charged precommit HTTP retries (which can repeat upstream work), never after downstream head/output commitment. A broken stream is not silently presented as a complete reply; see the new-mode limits below.
- **Timeouts are not a total generation deadline.** `SOUFFLE_READ_TIMEOUT` bounds individual upstream waits/idle reads; lower it carefully for slow-thinking models. Request bodies are capped at 64 MiB by default; upstream diagnostic previews are bounded too.
- **Headers and JSON are different knobs.** `extra_headers` controls allowed outbound metadata; `inject` controls the body. Native caller credentials are replaced by the preset's upstream bearer credential. Protected authentication/framing headers cannot be overridden through `extra_headers`.
- **No persistent request logging.** Output stays on stdout/stderr. Do not redirect request logs to disk. `SOUFFLE_LOG_LEVEL=verbose` adds diagnostic detail; it does not enable a file sink.

## Optional features: enable for a reason

Start with the minimal preset, then add only what your client and upstream need:

- `http3`: use QUIC only with an HTTPS upstream that supports HTTP/3 and a network that permits UDP.
- `zstd`: compress outbound uploads only if the upstream accepts Zstandard request bodies. Small, non-shrinking, or failed encodes stay raw.
- `souffle_pout` / `degen_repeat`: chat-only compatibility folding and verbatim repetition protection.
- `souffle_stubborn`: set to `true` for a flaky provider to replace the attempt limit with [30 minutes of scheduled backoff per request](CONFIGURATION.md#launch-and-retry-choices). Off by default. This is not a wall-clock timeout.
- `session_filter`: deliberate metadata stripping or request-counted identity rotation—not a generic performance switch or a promise to bypass provider limits.
- `souffle-codex`: maximal Responses history folding, coordinated session aliases, and bounded local Codex recovery. Do not combine it with `session_filter` in the same preset.

The [use-case matrix](CONFIGURATION.md#which-configuration-should-i-use) covers the tradeoffs, defaults, and combinations. Keep provider-specific reasoning parameters in `inject`; the proxy does not pick them for you.

## souffle-codex: source code is not an optional DLC

**Implemented and tested: Codex-oriented Responses with Rust-owned recovery.**
Set `"souffle-codex": true` on a Responses preset to enable maximal history folding,
coordinated session aliases, and bounded pre-output retries. For eligible local
Codex failures, the Rust recovery service can prepare a fresh chat and continue
through a separately installed native Codex app-server.

Request-side folding works on native Responses traffic; local chat recovery is
specific to the selected Codex home, not a general recovery mechanism for every
HTTP client. The feature is opt-in so that ordinary and classic-filter presets keep
their existing behavior. See [verification scope](#build-and-verification) for the
completed checks and the limits of those results.

Nayumi's inspected Hybrid1.2.1 public tree at
`8ffd8d675dbab442bde46096a8ed9627f4bbacd8` contains binaries, documentation,
checksums and images—not its application/test/build source.[2] We unpacked the
pinned Windows payload to study its useful behavior. Reading a proxy should not
need an unpacking expedition. Souffle remains **GPL-3.0-only**: inspect it, rebuild
it, change it. This is an independently modified, source-derived Rust adaptation,
not clean-room work.[1] This comparison is limited to the archived pin, not a
claim about the source availability of current upstream releases.

```json
"codex-example": {
  "api_mode": "responses",
  "model": "your-provider-model-id",
  "key_env": "SOUFFLE_API_KEY",
  "upstream_bases": ["https://api.example.com/v1"],
  "inject": {},
  "session_filter": false,
  "souffle-codex": true,
  "souffle-codex-fold-policy": "maximal",
  "souffle-codex-rotate-after": 0
}
```

Put this inside `presets`, not at the root. **Choose one mode per preset.** Classic
`session_filter` strip/rotate remains supported, including its 81-name predicate,
88-logical-request default and retry-stable reservation. New mode is boolean,
Responses Create only (`/v1/responses` or `/responses`); it is not an extra blacklist.
Caller-requested compact/input-token routes keep their existing native behavior.
Chat and Messages do not get this mode. A different preset may use classic.

An overlap in **any preset, selected or not**, is fatal before serving or observer
startup. Normal Windows CMD displays **`turn off either the stripping or nayumi`**
large/bold/red for ten seconds, then only this process exits nonzero. Explicit
`--headless` exits nonzero immediately, without a window or delay. There is no
precedence, migration or automatic disabling.

- **Maximal only.** Eligible completed groups become quoted historical user-role
  archives, not model summaries. Latest user group/authority/unsafe tool suffixes,
  opaque signed/encrypted content and unfamiliar media remain native under the
  folding rules. Native opaque reasoning is retained verbatim, never decrypted,
  summarized, or converted into archive text. Worker `agent_message`/plain metadata
  is recognized. Archive markers
  are literal, not unforgeable provenance. This does not promise fewer tokens or
  universal losslessness. `souffle-codex-keep-turns` may be omitted or exactly the
  JSON integer `100`; it is inert, not a threshold. `maximal` is the sole policy.
- **Aliases are not quota-reset credentials.** Default rotate-after 0 is reactive
  only; an explicit interval must be a JSON integer in `0..9007199254740991`.
  No unverified periodic cap is recommended. Existing supported carriers,
  cache-key/first-user fallback and actual selected key/model/base define source
  scopes. RAM-only fold/alias caches disappear on restart.
- **One allowance per Create.** `SOUFFLE_MAX_RETRY` defaults to 15 total physical
  submissions including the initial send; positive values above 15 are honored.
  With `souffle_stubborn: true`, each admitted wait after a submission permits one more send instead.
  At most five reactive rotations fit inside that same allowance. Local jittered
  waits ignore `Retry-After`. Charged HTTP transport/header-timeout retries before
  downstream commitment can repeat billed/upstream work; this is not exactly-once
  delivery. Downstream head/output commitment closes HTTP replay. Uncertain native
  app-server create/turn results remain reserved, never automatically resent.
  Failed/incomplete HTTP 200 and sticky stream failures are not success.
- **No automatic provider compaction.** No generated `/responses/compact`,
  `compaction_trigger` or Chat summary. Local fresh-chat recovery is separate.
- **One watched home, all its local chats.** The Rust observer is not limited to
  chats routed through the enabled preset. Its specific encrypted-output decode
  failure trigger is not a generic 429/context-full/fresh-chat rule. Eligibility,
  latest-turn/ancestry/goal/Stop and source permission checks still apply. Automatic
  continuation needs supported `never` permissions plus plaintext requests; input,
  approval, unsupported settings and uncertain sends go to review, not escalation.
- **Your installed native Codex, under local-account trust.** Recovery runs
  `app-server --stdio` as an owned child. You trust your local OS account and the
  selected installation. No fork, embedded Codex, VM, broker, bundled Node/Python/
  PowerShell recovery workers, star gate, services or helper extraction.
  Absolute-path/type/canonicalization and compatible reparse checks, private-store
  protections and best-effort boundary identity checks remain. The home is not
  lifetime deny-write/delete pinned; native launch does not certify the full
  execution-volume-root ACL. Writable ancestors can change paths between checks
  and native opens: no continuous home/image binding or hostile-local-user isolation.
  A fresh chat has preparation and continuation model turns: token cost and normal
  Codex history writes are real. The preparation prompt requests no tools, but
  does not enforce tool isolation. Accepted continuation is not completed work.

**No disk logs.** Proxy stdout/stderr stays console-only. The only recovery disk
exception is currently needed session state: one immutable Zstd21 checkpoint
(<=2MiB compressed/4MiB decoded) and tiny changing Zstd10 receipt (<=16KiB/64KiB),
restored directly into bounded RAM. Conclusively finished state is removed when no
active dependency remains; timeout, missing rows or owner loss do not prove that.
No plaintext spill, routine-turn saves, disk fold cache, terminal tombstones or
history ledger. Zstd is not encryption; bounded/redacted export is not exhaustive
secret detection. These proxy recovery limits are not a whole-system no-write or
privacy guarantee: Codex still writes its own history. Unknown-send state must be
reconciled or explicitly abandoned, never reset by timeout. After cleanup plus restart, past
completed-event dedupe/chain/rate history is lost; no permanent exactly-once claim.
`/stats` keeps its existing fields: no recovery dashboard, metrics endpoint or
history-cost headers.

Set feature paths in the **launching process** before enabling. See
[configuration and recovery limits](CONFIGURATION.md#souffle-codex)
for defaults, precedence, review/disable and rollback. Missing/unsupported CLI or
schema makes recovery unavailable while valid HTTP traffic may remain available.
There is no operator recovery/abandonment command or review web UI; unknown work
must not be made retryable by deleting its files. No installed app-server/provider
compatibility or non-Windows protocol/platform parity is certified here.

## Build and verification

An ordinary `cargo build --release --locked` produces a usable optimized binary;
PGO is optional, not a prerequisite for using `souffle-codex`. Add
`--features retry-400` opts into Chat HTTP 400/401 retries and native API HTTP 403
status retries. Default builds do neither. Each native 403 retry logs the upstream
status and a bounded error-body preview under the request ID. The flag does not
make native HTTP 400 retryable without its separate exact-response proof, or
increase the Codex send allowance.

The public source includes Rust unit and regression tests. On Windows, run:

```bat
scripts\build.bat test --locked
scripts\build.bat test --locked --features retry-400
scripts\build.bat clippy --locked --all-targets -- -D warnings
scripts\build.bat clippy --locked --all-targets --features retry-400 -- -D warnings
```

On other build hosts, run the same Cargo arguments directly. Release settings are
native CPU, fat LTO, one codegen unit and panic-abort. Successful compilation on a
platform is not a claim that native recovery has been exercised there.

### Completed verification

At [source revision `85a4ae5`](https://github.com/lmaohhh/souffle-proxy/tree/85a4ae59267e92cb28ac445fa151b953d05aa9dd),
both default and `retry-400` variants passed **527/527 source tests** and strict
all-target Clippy. The Windows `retry-400` PGO build also completed separate
synthetic loopback/native-peer qualification:

| Check | Recorded result |
|---|---|
| Authored PGO training | **210/210 cases**, **44 phase profiles** |
| Profile audit | Exact counter sums across **13,786 function/hash records**; **0 profile-use mismatches** |
| Exact-binary fast workload | **205/205 passed** |
| Retained compatibility checks | **7/7 passed** |
| Finality / conflict-console / startup checks | **8/8**, **2/2**, **3/3 passed** |

The profile-use build retained two cold-zero sleep/exit warnings; it was not
warning-free. These completed checks cover the recorded authored cases, not every
provider, installed Codex version, inlined optimization branch, or operating
system. The additional artifact/PGO test infrastructure is not shipped in this
public source tree; the Rust commands above do not reproduce that entire run.

**Testing limits:** five full-delay retry-exhaustion cases were not rerun on the
selected image. Eight-hour/20,000-submission continuity, extended H2/H3 slot-swap
and compatibility windows, installed-client/provider integration, exhaustive
privacy/crash/power-loss/filesystem-ACL coverage, and console pixel capture were
not established. Console checks used timing and screen-buffer evidence. Synthetic
results are not production latency, throughput, or RSS measurements.

### PGO and custom builds

PGO training uses fresh instrumentation for the exact source, dependencies,
feature variant and toolchain. Instrumented builds with
`--cfg=souffle_profile_generate` cap retry sleeps at 1 ms without changing retry
counts or alias decisions. Ordinary and profile-use builds retain normal backoff
and jitter; there is no runtime acceleration switch. Accelerated training is not
full real-delay retry qualification.

Changing executable-affecting inputs requires fresh profiles and exact-binary
checks. A prior test result does not certify an arbitrary rebuild or establish
bit-for-bit reproducibility. Public source tests can be run without provider
credentials, captured histories, or recovered upstream executables.

### Redistributing binaries

When distributing a binary, provide its matching Corresponding Source, required
build/control inputs, and applicable license notices under GPLv3. Keep the binary,
source revision, feature selection, build settings, and any PGO inputs traceable
to one another. A repository URL alone is not a substitute for missing build
inputs. Never include credentials, private conversation histories, or raw request
logs in a source or verification bundle.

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

[GNU General Public License v3.0](LICENSE) (`GPL-3.0-only`). Retained third-party
terms are in [THIRD_PARTY_NOTICES.txt](THIRD_PARTY_NOTICES.txt), alongside immutable
pins/hashes, the component map and prominent dated modification notices.

Credit where it belongs: the distinct classic blacklist/normalization/protected-
subtree behavior comes from Nayumi.DEV's `e0670259fc9682ac69d506b447f7aad00f0346c9`
source; its upstream rotation implementation was not used.[3] The new mode adapts
selected Hybrid1.2.1 behavior at `8ffd8d675dbab442bde46096a8ed9627f4bbacd8`, from
Windows artifact SHA-256
`3b5b1ddacf0a45981e294fe51e0e3e9b6f88de10c3d8b8f1a79bbb40304341c3`.
The notices preserve **MIT © Nayumi.DEV** from both pinned READMEs, with the complete
standard MIT permission, condition and no-warranty text; they do not pretend that
body was recovered as a pin-attached upstream LICENSE file.[1][3] This includes narrow
hash/no-progress helpers, classifiers/SSE, observer/protocol behavior and copied
preparation/continuation prompts—not just the obvious folding module.

Product GPL does not relicense upstream itself, certify compatibility or settle
every dependency's terms. No upstream binary or complete helper runtime is bundled.
Binary redistributors must supply matching Corresponding Source/build inputs and
the notices applicable to their locked target and feature set. Attribution records
are provenance, not a blanket legal-clearance claim.

## Sources

[1] https://github.com/nayumiDEV/Codex-Session-Filter/blob/8ffd8d675dbab442bde46096a8ed9627f4bbacd8/README.md
[2] https://api.github.com/repos/nayumiDEV/Codex-Session-Filter/git/trees/8ffd8d675dbab442bde46096a8ed9627f4bbacd8?recursive=1
[3] https://raw.githubusercontent.com/nayumiDEV/Codex-Session-Filter/e0670259fc9682ac69d506b447f7aad00f0346c9/README.md

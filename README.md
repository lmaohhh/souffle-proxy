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

**PGO training is not a retry-delay endurance test.** Instrumented builds using `--cfg=souffle_profile_generate` cap only retry sleeps at 1 ms; retry counts, alias decisions, and protocol work stay real. Ordinary and profile-use builds keep normal exponential backoff and jitter, with no runtime switch for the training cap. Fast local PGO qualification and full wall-clock retry qualification are separate claims.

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
- **Retries are bounded, not magic.** The default is 15 total attempts with exponential backoff and jitter for HTTP 429, 500–504, 522, 524, and 529. Chat also has a capped budget of eight immediate reconnects for selected transport resets. Ordinary/classic native 400s remain terminal even in a `retry-400` build; new Codex mode has a narrow structured precommit session-error path.
- **Native replay has a firm boundary.** Ordinary/classic Responses can retry `response.failed` while holding its initial prefix; ambiguous native transport failures/timeouts are terminal on that path. Enabled Codex Create has its own charged precommit HTTP retries (which can repeat upstream work), never after downstream head/output commitment. A broken stream is not silently presented as a complete reply; see the new-mode limits below.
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

## souffle-codex: source code is not an optional DLC

**Codex-oriented Responses, with Rust-owned recovery.** `"souffle-codex": true`
selects maximal folding, coordinated aliases and local fresh-chat recovery through
your installed native Codex app-server. The original `0947d9c` handoff completed
fresh two-variant PGO, exact-hash authored H2/H3/legacy checks and bounded native
console timing/screen-buffer checks. That receipt belongs to those images, not
a later source build. Current source also has training-only fast retry waits;
its fresh accelerated PGO qualification is separate. Pixel capture was unavailable.
Authored loopback/native-peer cases are synthetic mechanism evidence, not
installed-client/provider compatibility, uninterrupted eight-hour operation or
exhaustive privacy acceptance.

Nayumi's inspected Hybrid1.2.1 public tree at
`8ffd8d675dbab442bde46096a8ed9627f4bbacd8` contains binaries, documentation,
checksums and images—not its application/test/build source.[2] We unpacked the
pinned Windows payload to study its useful behavior. Reading a proxy should not
need an unpacking expedition. Souffle remains **GPL-3.0-only**: inspect it, rebuild
it, change it. This is an independently modified, source-derived Rust adaptation,
not clean-room work.[1] The comparison concerns that archived pin, not today's
upstream publication state; recheck the release wording before distribution.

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
  opaque signed/encrypted content and unfamiliar media remain native under source
  rules. 1.2.1 worker `agent_message`/plain metadata is recognized. Archive markers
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
  At most five reactive rotations fit inside that same allowance. Local jittered
  waits ignore `Retry-After`. Charged HTTP transport/header-timeout retries before
  downstream commitment can repeat billed/upstream work; this is not exactly-once
  delivery. Downstream head/output commitment closes HTTP replay. Uncertain native
  app-server create/turn results remain reserved, never automatically resent.
  Failed/incomplete HTTP 200 and sticky stream failures are not success.
- **No automatic provider compaction.** No generated `/responses/compact`,
  `compaction_trigger` or Chat summary. The local recovery handoff below is separate.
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
[configuration and recovery limits](CONFIGURATION.md#souffle-codex-development-contract)
for defaults, precedence, review/disable and rollback. Missing/unsupported CLI or
schema makes recovery unavailable while valid HTTP traffic may remain available.
There is no operator recovery/abandonment command or review web UI; unknown work
must not be made retryable by deleting its files. No installed app-server/provider
compatibility or non-Windows protocol/platform parity is certified here.

## Build, verification and release evidence

The quickstart builds an ordinary optimized source binary, **not** a PGO-trained or
accepted release. Use locked inputs. From the repository root, the Windows CMD
source-check commands are:

```bat
scripts\build.bat test --locked
scripts\build.bat test --locked --features retry-400
scripts\build.bat clippy --locked --all-targets -- -D warnings
scripts\build.bat clippy --locked --all-targets --features retry-400 -- -D warnings
```

Use the same Cargo arguments on supported non-Windows build hosts; that is not a
claim that this feature has passed native cross-platform execution. The wrapper's
MSVC environment is local to its invocation, not a persistent fix for another
shell. Release defaults remain native CPU, fat LTO, one codegen unit and
panic-abort. `retry-400` is a separate variant for Chat HTTP 400; it does not make
ordinary/classic native 400s retryable or grant extra Codex sends.

Maintainer-only synthetic control checks (kept local, **not included in the public
product-source tree**; no provider credentials or real histories):

```bash
python -m unittest scripts.test_codex_acceptance_controls
python scripts/prepare_codex_pgo.py
```

The second command reports **PREPARED_NOT_TRAINED**, not a training result. These
commands describe available controls; this documentation pass did not run them.
The artifact runner requires `--binary` and `--expected-sha256`, refuses a hash
mismatch and uses authored TLS H2/QUIC H3 fixtures. Its request-wire inventory is
not observer/capsule/protocol/native-version/long-run certification. The exact
harness interpreter needs its verified H2/H3/codec dependencies; a missing one is
a blocker, not a skipped PASS. No harvested session corpus, raw stream log or
upstream helper belongs in training/evidence.

Fresh PGO still means instrument the same clean revision/variant/toolchain, train
all retained and new declared phases, use distinct profiles per phase/process,
merge only the matching inventory, audit instrumentation/coverage and build
profile-use with zero mismatch diagnostics. Repeat final-hash acceptance after
executable-affecting changes; a plain build or old profile does not satisfy this.

Extended evidence is separately pending: 30-minute warmup, **one same-final-hash
process continuously for eight hours**, at least **20,000 actual generation
submissions**, then ten-minute drain; separate 60-minute H2/H3 slot-swap and
30-minute Chat/Messages/classic/off compatibility stages. Duration and traffic
minimum both count. A short suite or restarted segments cannot replace the soak;
run only within an explicitly granted suitable window. Installed app-server
compatibility and real provider hard-limit behavior are not proved by mocks.

### Per-build final release binding

**Template for a new build: `PENDING_FINAL_ARTIFACT_BINDING`.** The original
`0947d9c` local handoff has an immutable `PASS_WITH_DECLARED_LIMITS` binding; that
is not provenance for an executable rebuilt from newer source. Before distributing
a new binary, attach its filled receipt beside the exact image and matching
Corresponding Source/control bundle:

| Binding field | Required value before distribution |
|---|---|
| Binary | PENDING: filename, size, SHA-256 and intended default/retry-400 variant |
| Source | PENDING: full commit/tree, dirty/untracked scope, source-bundle hash and recipient-accessible location |
| Build | PENDING: Cargo.lock/control hashes, target, features, rustc/MSVC/SDK/LLVM versions and effective CPU/LTO/codegen/panic flags |
| PGO/control inputs | PENDING: actual recipe/phase inventory, authored generator/seed/input hashes, profile/merge/audit/profile-use binding and any required build inputs |
| Verification | PENDING: same-hash short-suite inventories, console/observer/storage/protocol/compatibility receipts, measurements and extended-window status |
| Distribution | PENDING: chosen applicable GPLv3 source-delivery route, LICENSE/third-party notices, locked target/feature dependency inventory and source/control completeness check |

A repository link is not the completed binding. Supply what is needed to build
and modify the delivered variant, not secrets, private histories, recovered EXEs/
full helpers or raw runtime logs. This is not a bit-for-bit reproducible-build
claim. No source publication, binary installation, provider call or owner cutover
is performed by these instructions.

## Authored acceptance and PGO controls

The maintainer's private callable controls use deterministic, newly authored RAM
fixtures, not captured sessions. They are separate from the public build-it-yourself
product source and must be supplied locally before these commands can run.
They launch only owned loopback peers and disposable test instances.
New-mode tests explicitly bind a synthetic Codex home, recovery store and authored
native console peer; they never discover or launch your installed Codex CLI.

```powershell
py -3.12 -m unittest scripts.test_authored_pgo -v
py -3.12 scripts/test_codex_acceptance_controls.py -v
$revision = git rev-parse HEAD
py -3.12 scripts/run_authored_pgo.py plan --revision $revision --run-name authored-plan --features retry-400
```

`plan` requires a clean exact full commit and prints a hash-bound
`PREPARED_NOT_TRAINED` inventory. The reviewed source-only local legacy controls
must be supplied with their recorded hashes; a missing required control fails,
never skips. The separate `cycle` entrypoint instruments, trains, audits exact
counter sums, merges, profile-use builds and rechecks the exact artifact. It
requires an explicit fresh run root/name and production feature variant; it does
not run from `plan`, resume old profiles, activate a deployment or certify the
separately scheduled continuity/visual/filesystem gates. Default and `retry-400`
variants use distinct target/profile roots. Instrumented training retains the full
210-case workload and 44 phase profiles, with retry sleeps capped at 1 ms. Default
`--final-checks fast` runs 205 final-image workload cases, ordinary first-retry
witnesses, retained checks and closure checks; five full-budget cases are explicitly
deferred, not counted as passed. `--final-checks full` opts into their real waits.
The independent schema-3 verifier reads hash-bound receipts by default rather than
running the same slow corpus again. **Prepared controls are not a final product or
performance PASS.**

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
Final artifact-to-Corresponding-Source/control delivery and locked target/feature
notice inventory remain pending; any specific pin-attached notice contradiction
must be reconciled before distribution. This is provenance, not legal clearance.

## Sources

[1] https://github.com/nayumiDEV/Codex-Session-Filter/blob/8ffd8d675dbab442bde46096a8ed9627f4bbacd8/README.md
[2] https://api.github.com/repos/nayumiDEV/Codex-Session-Filter/git/trees/8ffd8d675dbab442bde46096a8ed9627f4bbacd8?recursive=1
[3] https://raw.githubusercontent.com/nayumiDEV/Codex-Session-Filter/e0670259fc9682ac69d506b447f7aad00f0346c9/README.md

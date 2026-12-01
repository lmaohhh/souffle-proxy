# souffle_proxy — PGO Harness Path-Coverage Checklist

Purpose: every production code path in `src/main.rs` / `src/upstream.rs` that the
instrumented PGO run must exercise, what covers it, and what is still missing.
Dataset rationale with the size math, and the coverage audit command for the owner.

Status legend: COVERED (harness drives it) / PARTIAL (reached but thin) / MISSING
(owner or sibling action needed).

## Key wiring finding: the scenario channel

The proxy builds the upstream request headers from scratch (Authorization,
Content-Type, Accept, User-Agent, cache-busting headers only — `(?i)mock`
matches nothing in `src/main.rs`). Client headers are never forwarded, so the
`X-Mock-Scenario` / `X-Mock-TTFT` headers sent by the runner die at the proxy:
**the mock always served `stream_short`, and none of the fault injections
(error_502, error_503, stream_reset_midway) ever fired in the captured
82-request profile.** The 502/503 pre-stream retry branch, the exponential
backoff, and the RST_STREAM mid-stream path are all unsampled in
`merged.profdata`.

Fix (harness side, no Rust change): non-structural body keys pass through the
proxy's inject merge verbatim, so the runner now carries the scenario in the
request body as `mock_scenario` (+ `mock_ttft`), in ADDITION to the pinned
headers. The mock must read `parsed_body["mock_scenario"]` with the header as
fallback — REQUIRED for fault/degen scenarios to fire through the proxy.
When a client points straight at the mock (debugging), the header works.

## Production path-coverage matrix

| # | Production path (src) | Covered by | Status |
|---|---|---|---|
| 1 | TLS record path upstream — `upstream.rs` rustls ClientConfig + TlsConnector, ALPN h2 | All 4 presets point at `https://127.0.0.1:19000/v1`; run_pgo_cycle passes `MOCK_TLS=1` to the mock (self-signed cert auto-generated at `docs/pgo-harness/mock_cert.pem` + `mock_key.pem`) and `SOUFFLE_INSECURE_TLS=1` to the proxy (its documented flag for self-signed test envs) | COVERED (fallback: `MOCK_TLS=0` -> plain http) |
| 2 | Degenerate-output repetition guard, streaming branch — `main.rs` [`RepeatWatch`](src/main.rs) (`degen_repeat: true` gate, chunk-1 retry + mid-stream `BrokenPipe` abort) | `mock` + `mock-multi` + `mock-h3` presets carry `degen_repeat: true`; phases `mock` and `h3` drive `degen_stream` (chunk-1 verbatim loop -> retry -> `degenerate_output_error` 502) and `degen_midstream` (mid-stream verbatim loop -> `BrokenPipe` abort -> runner recovers with `stream_short`) | COVERED — mock emits >=256B word loops (`console` / `i need `) |
| 3 | Healthy stream pass under active repetition guard (`RepeatWatch` on non-looping text) | Every `stream_short` / `stream_long_30k` reply under `degen_repeat: true` runs `scan_sse_json_into_watch` + `detect_periodic_suffix` without false-triggering | COVERED |
| 4 | Degenerate-output classifier, buffered branch — `BufferedResponse::detect_repetition` (non-stream) | `degen_nonstream` (stream=false): mock serves buffered JSON with normal prefix + verbatim word loop (`console` * 60) -> classifier vetoes -> retry -> `degenerate_output_error` 502; healthy replies cover the non-looping pass | COVERED |
| 5 | /responses API path — `handle_responses` | Removed per owner ruling (2026-10-11); proxy route deleted | PRUNED |
| 6 | messages->input splice for responses presets | Removed per owner ruling (2026-10-11); proxy route deleted | PRUNED |
| 7 | Multi-model round-robin + full-body re-serialize — `dispatch_upstream` (`fetch_add % models.len()`, `serde_json::to_vec` per retry) | `mock-multi` preset has 2 models; phase `multi` drives `error_502`/`error_503` with giant bodies so every retry rotates the model and re-serializes the whole body | COVERED |
| 8 | prepend/append_messages splices, chat branch — zero-AST `splice_messages_raw` on `BTreeMap<String, Box<RawValue>>` | `mock-prepend` preset carries multi-message prepend and assistant prefill; phase `prepend` fires normal append, `append_skip_last_assistant` (skip-branch), and `empty_messages` (empty-array boundary `[]`) | COVERED |
| 9 | prepend/append_messages splices, responses branch | Removed per owner ruling (2026-10-11); proxy route deleted | PRUNED |
| 10 | Failover rotation on connect-time transport failure — `upstream.rs` get_connection -> `rotate_target` | `mock-failover` preset: DEAD first base (nothing on 19001) -> connect refused -> rotate -> live 19000 serves; each phase starts a fresh proxy (active_idx=0) so the first request rotates | COVERED (config-driven; HTTP 5xx from a reachable base does NOT rotate, by design) |
| 11 | Fault injection: 502/503 pre-stream retryable branch + exponential backoff | `error_502`/`error_503` via the scenario channel; the proxy retries (capped `SOUFFLE_MAX_RETRY=3` for the training run), the runner recovers | COVERED — once the mock reads the body marker |
| 12 | RST_STREAM mid-stream handling (`stream_reset_midway`, mock cancels with CANCEL at chunk 4) | Proxy mid-stream error path + runner reconnect | COVERED — once the mock reads the body marker |
| 13 | REFUSED_STREAM (code 7) / H3 REQUEST_REJECTED (0x010b) free-retry branches (MAX_FREE_RETRIES=8) | `stream_reset_refused` scenario sends immediate reset before chunks (RST_STREAM 7 on H2, 0x010b on H3) -> proxy takes `is_refused_or_rejected()` immediate retry loop -> runner recovers | COVERED |
| 14 | Concurrency mix — semaphore `acquire_owned` (capacity C=20), permit held across stream lifetime | Burst entries at C=20 (saturates the proxy semaphore, queuing path) + steady C=2 | COVERED |
| 15 | 30k-token streams (`stream_long_30k` / `non_stream_long_30k`) | Kept from the original mix, now paired with big prompt bodies (giant tier) | COVERED |
| 16 | Body-size limits — Content-Length reject + bounded read (64 MB default) | Giant tier up to 4 MB stays under the cap | PARTIAL — optional: an oversize-reject (>64 MB) scenario |
| 17 | Empty-stream guard (`Ok(None)` after the first chunk -> `empty_stream_error` 502) | `empty_stream` scenario sends 200 headers then ends stream with 0 chunks -> proxy triggers `is_empty` retry loop -> exhausts to 502 `empty_stream_error` -> runner recovers | COVERED |
| 18 | HTTP/3 Quinn transport — `upstream.rs` `H3Client` (Quinn connection pooling, ALPN h3, 1MB UDP socket buffer tuning via SockRef, QUIC frame processing) | `mock-h3` preset + `h3` runner phase: drives full H3 streaming, 30k tokens, degen sniff, faults, and C=20 Quinn burst | COVERED |
| 19 | In-Content CoT folding — `main.rs` `fold_in_content_cot` (`souffle_pout: true`) | `mock-h3-pout` preset + `h3_pout` runner phase: authentic multi-turn Hermes sessions with real reasoning history (1-16KB short, 30-240KB medium, 260KB-2.7MB giant) | COVERED |
| 20 | Dual-slot multi-preset routing — `main.rs` slot dispatch | `mock+mock-multi` preset + `dual` runner phase: tests `deepseek-souffle` (slot 1), `deepseek-sol` (slot 2), and unknown fallback | COVERED |

## Dataset rationale (hermes_dataset.py) — size math

The extractor carries SIZES AND SHAPES ONLY (`body_bytes`, `approx_tokens`,
`msg_count`, `role_counts`, `tool_call_msgs`, `has_stream_flag`, `tier`) —
never verbatim prompt/note text; samples handed to the runner are SYNTHESIZED
from the recorded shape metadata with synthetic filler. Offline cache:
`dataset_stats_cache.json` beside this file (sizes only; 179 sessions extracted
from 182 dumps; refreshed on every live run, loaded when the live dir is
absent so re-runs work without it).

Tier buckets by REQUEST BODY BYTES (production reality: bodies 1 KB - 4 MB):

| tier | body range | ~tokens | live shapes (measured) |
|---|---|---|---|
| short | 1 KB - 8 KB | < ~2k | 5 (1.2 - 6.4 KB) |
| medium | 8 KB - 256 KB | ~2k - 64k | 70 (11.0 - 245.2 KB) |
| giant | 256 KB - 4 MB | ~64k - 1M | 104 (271.8 KB - 2.8 MB) |

The live mix skews GIANT (104/179 shapes >= 256 KB, max 2.8 MB) — the old
harness's problem was the PLAN (4 giant reps out of 46, at C=2) and
verbatim-content copying, not the underlying data. At 4 MB the serde_json
parse/serialize costs a measured 23-42 ms of JSON CPU; the giant tier now gets
8 reps per mock-phase iteration (stream + non-stream + 30k) plus 4 giant
`error_502` reps in the multi phase (each retry re-serializes the whole body),
so the JSON paths get ~30+ large-body samples per cycle. Giant fallback sizes
(no real giant found): {1, 2, 4, 4} MB — 50% chance 4 MB.

## Harness run order (per cycle)

1. Instrument build (`-Cprofile-generate=%c...souffle.profraw`)
2. Mock upstream on 19000 — TLS by default (`MOCK_TLS=1`; `MOCK_TLS=0` for the
   plain-HTTP debugging fallback)
3. For each preset phase (mock, mock-multi, mock-prepend,
   mock-failover): fresh instrumented proxy (`--headless --preset <name>`,
   `SOUFFLE_INSECURE_TLS=1`, `SOUFFLE_MAX_RETRY=3`), /health check, then
   client_runner.py with `SOUFFLE_RUNNER_PHASE=<phase>`; graceful CTRL_BREAK
   shutdown. %c continuous mode persists counters across process restarts, so
   every phase's samples land in the same .profraw.
4. `llvm-profdata merge` -> merged.profdata
5. Final PGO build (`-Cprofile-use=merged.profdata`)

Runner dry-run (no requests sent, no httpx, no sessions dir needed):
`SOUFFLE_RUNNER_DRY_RUN=1 python client_runner.py` (per-phase table via
`SOUFFLE_RUNNER_PHASE=<phase>`; unknown phase exits 1 listing valid names).

## Coverage audit command (owner)

`llvm-tools-preview` is NOT installed — the install is yours:
`rustup component add llvm-tools-preview`

Then rebuild with the merged profile plus the missing-function warning and list
every function with zero profile samples:

~~~bash
RUSTFLAGS="-Cprofile-use=C:/Users/souffle/pgo-data/merged.profdata -Cllvm-args=-pgo-warn-missing-function" \
  cargo build --release 2>&1 | grep -i "no profile data"
~~~

Cross-check the warned list against the matrix above. Anything in a row marked
COVERED that still warns means the scenario did not actually fire — most likely
cause: the mock not reading the `mock_scenario` body marker (see the channel
finding), or `degen_stream` / `degen_midstream` not emitting a >=256B verbatim
word/phrase loop to trip `RepeatWatch` under `degen_repeat: true`.

## Messages wire (10th phase) and the honesty gates

Added after the native Anthropic Messages passthrough landed (`api_mode: messages`).

**Phase `mock-native-messages` / runner phase `messages`.** Preset carries
`api_mode: messages`, the preset's `model`, and `inject.system` (the relay gates
non-Claude-Code clients on a top-level `system` block, so training that inject path
is the point, not an extra). Plan covers streaming + buffered at all three tiers,
`messages_retry_400` (400 twice, then serve), terminal `messages_error_400` /
`messages_error_500`, and a C=20 burst.

**Why per-path wire counters, not symbol inspection.** An earlier version of this
harness answered "was the Messages path trained?" by looking for function names in
the profile. That is unsound twice over: instrumentation emits counters for every
block and atexit flushes the whole array, so a never-executed function has *zero
counts rather than a missing record*; and Rust v0-mangled symbols defeat
substring matching (`responses::raw_path` appears only as a drop-glue shim, while
`fold_in_content_cot` does not appear at all). The mock therefore counts the
requests it actually received (`/__pgo/stats`), and `assert_wire_coverage()`
fails a phase whose required upstream path saw no traffic. The counters are also
archived to `runs/<date>-<rev>-<intent>/wire_coverage.json`.

**Byte identity is per VALUE, not per span.** The proxy keeps the body as a
key -> `RawValue` map, so every value crosses byte-for-byte while key ORDER is
re-sorted (BTreeMap). An assertion on one contiguous span across two keys fails
on a correct proxy; the harness asserts each value independently (raw `\u0041`
escape, `1.0e2` exponent spelling, significant whitespace).

**Provenance is recorded, not inferred.** `pgo_manifest.json` now carries
`profile_use_rustflags` (and `run_dir` / `required_paths`).
`verify_responses_artifact.py` refuses a manifest without a `-Cprofile-use` flag
string, because otherwise a plain `cargo build --release` copied into the deploy
folder is indistinguishable from a PGO artifact. That is not hypothetical: the
deployed `proxy.exe` at the time of writing matches no run manifest.

**Other guards added in the same pass.**
- `verify_instrumented_binary()` fails the cycle when the "instrumented" build has
  no `__llvm_profile` / `__profc_` symbols (a silent RUSTFLAGS miss otherwise
  surfaces much later as a confusing merge error).
- `setup_mock_config()` refuses to silently overwrite an operator's
  `target/release/config.json`; it preserves it as `config.json.pre-pgo`. The
  cycle writes into the same directory `proxy-update.bat` copies from, so a mock
  config could otherwise be deployed into the live relay folder.
- `clean_pgo_data()` announces discarded profile data explicitly rather than
  relying on a "looks stale" heuristic; merging another revision's `.profraw`
  produces counters for symbols that no longer exist and llvm-profdata accepts it.
- Every cycle now archives into `runs/<date>-<rev>-<intent>/`
  (`SOUFFLE_PGO_RUN_INTENT`), including per-phase `.profraw`, the manifest, the
  profile-use warning log and wire counters, so `audit_responses_profiles.py`
  has a run directory to point at instead of a stale hardcoded one.

**Acceptance for this wire.** `tests/e2e/native_messages_smoke.py` runs the shipped
binary against a synthetic loopback mock and asserts: route selection, model
force-overwrite, `max_tokens`, injected `system`, per-value byte identity,
Anthropic event order (`message_start` .. `message_stop`), brotli upload
inflation, and that a transient 400 is retried only in a `retry-400` build.
`verify_responses_artifact.py` runs it, passing `--retry400` only when the
manifest's `cargo_args` say the feature was compiled in.

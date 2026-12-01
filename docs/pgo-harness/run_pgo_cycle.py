"""
run_pgo_cycle.py - Automated End-to-End PGO Compilation & Training Pipeline
============================================================================
Orchestrates:
  Step 1: Instrument compilation (-Cprofile-generate, standard atexit mode)
  Step 2: Start Native HTTP/2 Mock Upstream (127.0.0.1:19000, TLS by default)
  Step 3: Start Instrumented Proxy on 127.0.0.1:$PGO_PROXY_PORT (default
          18798; avoiding live proxy on 18799) - once PER PRESET
          PHASE
  Step 4: Execute authentic Hermes workload suite (client_runner.py), one
          phase per preset: workhorse (TLS + degen sniff + faults + burst),
          multi-model round-robin retry, prepend/append splices, failover
  Step 5: Clean shutdown (CTRL_BREAK first — the atexit profile flush needs a
          graceful exit; kill fallbacks lose it)
  Step 6: Merge profile data with llvm-profdata
  Step 7: Final PGO release compilation (-Cprofile-use)

TLS upstream leg (the structural fix for the profile's TLS record-path samples):
the mock serves https when MOCK_TLS=1 (self-signed cert auto-generated at
docs/pgo-harness/mock_cert.pem + mock_key.pem) and the proxy runs with
SOUFFLE_INSECURE_TLS=1 (its documented flag for self-signed test envs). Set
MOCK_TLS=0 for the plain-HTTP fallback when debugging the harness itself.
"""

import glob
import hashlib
import json
import os
import re
import shutil
import signal
import shlex
import ssl
import subprocess
import sys
import time
import urllib.request

LLVM_PROFDATA = None  # resolved by find_llvm_profdata() in check_prerequisites()
PGO_DATA_DIR = os.path.abspath(os.environ.get("SOUFFLE_PGO_DATA_DIR", r"C:\Users\souffle\pgo-data"))
REPO_DIR = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
TARGET_RELEASE_DIR = os.path.join(REPO_DIR, "target", "release")
PROXY_EXE = os.path.join(TARGET_RELEASE_DIR, "souffle_proxy.exe")
BENCH_DIR = os.path.dirname(os.path.abspath(__file__))
ARTIFACT_DIR = os.path.abspath(os.environ.get("SOUFFLE_PGO_ARTIFACT_DIR", BENCH_DIR))
HARNESS_FILES = ('run_pgo_cycle.py', 'run_responses_pgo.py', 'client_runner.py', 'mock_upstream.py', 'hermes_dataset.py', 'audit_responses_profiles.py', 'verify_responses_artifact.py', 'verify_preset_headers.py', 'test_header_training.py', 'test_synthetic_dataset.py', 'verify_live_compressor.py')

# PGO_PROXY_PORT overrides the proxy port for the training run. Defaults to
# 18798 so it NEVER collides with the LIVE production proxy (18799) on this box.
PROXY_PORT = int(os.environ.get("PGO_PROXY_PORT", "18798"))
UPSTREAM_PORT = 19000

# TLS upstream leg: MOCK_TLS=1 is the default (set MOCK_TLS=0 for plain HTTP
# when debugging). The harness passes MOCK_TLS=1 to the mock process and
# SOUFFLE_INSECURE_TLS=1 to the proxy, and the presets point at
# https://127.0.0.1:19000/v1 so the profile gets TLS record-path samples.
MOCK_TLS_ENABLED = os.environ.get("MOCK_TLS", "1") == "1"
UPSTREAM_SCHEME = "https" if MOCK_TLS_ENABLED else "http"

# One proxy process PER preset phase: the proxy serves exactly one --preset
# per process, so preset-dependent code paths (degen sniff, multi-model
# round-robin, prepend/append) need one phase each. Each phase's proxy writes
# its own .profraw files at graceful exit (standard atexit mode); they all
# merge into one profile in Step 6. Phases run strictly sequentially
# (previous proxy shut down before the next starts).
PRESET_PHASES = [
    # (preset name, runner phase, purpose)
    ("mock", "mock", "workhorse: H2 TLS + degen sniff + fault injections + C=20 burst"),
    ("mock-multi", "multi", "multi-model round-robin retry + full-body re-serialize"),
    ("mock-prepend", "prepend", "prepend/append message splices"),
    ("mock-failover", "failover", "connect-time failover rotation (dead first base)"),
    ("mock-h3", "h3", "HTTP/3 Quinn: streaming, Brotli upload, 1MB UDP socket buffers, degen sniff, C=20 burst"),
    ("mock-h3-pout", "h3_pout", "HTTP/3 + In-Content CoT folding (souffle_pout: true)"),
    ("mock+mock-multi", "dual", "Dual-slot routing: deepseek-souffle -> slot 1, deepseek-sol -> slot 2"),
    ("mock+mock-native-h2", "native_h2", "Responses H2 TLS in slot 2: raw input, SSE, auxiliary operations, HTTP retries and terminal 400"),
    ("mock-native-h3+mock-h3", "native_h3", "Responses H3 in slot 1: raw input, SSE, auxiliary operations, HTTP retries and terminal 400"),
    ("mock-native-messages", "messages", "Anthropic Messages passthrough: SSE event order, buffered replies, retry-400, terminal 4xx/5xx, C=20 burst"),
]

# Cap proxy-side retries during the training run. Production default is 15
# (1s->16s backoff), which would make one fully-exhausted fault/degen request
# burn ~3 minutes. The retry-loop code is identical at any cap (max_retry is a
# runtime config value, not a compile-time constant), so capping bounds the
# run time without changing which branches the profile samples.
# Upstream paths each phase MUST have produced, checked against the mock's own
# counters (never inferred from profile contents).
REQUIRED_PATHS = {
    "mock": ["/v1/chat/completions"],
    "multi": ["/v1/chat/completions"],
    "prepend": ["/v1/chat/completions"],
    "failover": ["/v1/chat/completions"],
    "h3": ["/v1/chat/completions"],
    "h3_pout": ["/v1/chat/completions"],
    "dual": ["/v1/chat/completions"],
    "native_h2": ["/v1/responses"],
    "native_h3": ["/v1/responses"],
    # The phase exists to train the Messages wire; if the proxy answered locally
    # (guard, bad preset) the mock sees nothing and this fails loudly.
    "messages": ["/v1/messages"],
}

TRAINING_MAX_RETRY = "3"

# Wall-clock guards (audit fix 2026-10-15): a wedged cargo build or hung runner
# phase must not stall an unattended cycle silently forever. Env-overridable.
BUILD_TIMEOUT = int(os.environ.get("PGO_BUILD_TIMEOUT", "1800"))
PHASE_TIMEOUT = int(os.environ.get("PGO_PHASE_TIMEOUT", "1200"))


def log(msg):
    print(f"\n[PGO-CYCLE] {msg}", flush=True)


def make_run_dir(intent="pgo"):
    """runs/<YYYY-MM-DD>-<short-rev>-<intent>/ next to the harness, for evidence."""
    def _run(cmd):
        return subprocess.run(cmd, cwd=REPO_DIR, capture_output=True, text=True).stdout.strip()
    rev = (_run(["git", "rev-parse", "--short", "HEAD"]) or "unknown").strip()
    runs = os.path.join(BENCH_DIR, "runs")
    name = f"{time.strftime('%Y-%m-%d')}-{rev}-{intent}"
    path = os.path.join(runs, name)
    suffix = 2
    while os.path.exists(path):
        path = os.path.join(runs, f"{name}-{suffix}")
        suffix += 1
    os.makedirs(path, exist_ok=True)
    return path


def capture_revision():
    """Record the source revision the profile is trained against. PGO data is
    only valid for the exact code that generated it (audit fix 2026-10-15)."""
    def _run(cmd):
        return subprocess.run(cmd, cwd=REPO_DIR, capture_output=True, text=True).stdout.strip()

    try:
        head = _run(["git", "rev-parse", "HEAD"])
        dirty = _run(["git", "status", "--porcelain"])
    except Exception as exc:  # provenance must never block the cycle
        head, dirty = f"unavailable ({exc})", ""
    return {
        "head": head,
        "dirty": bool(dirty),
        "dirty_entries": dirty.splitlines()[:20],
        "rustc": _run(["rustc", "--version"]),
        "started": time.strftime("%Y-%m-%d %H:%M:%S"),
    }


def write_manifest(revision, profraw_files, merged_file, build_stats):
    """Provenance record tying every artifact to the trained revision."""
    def _sha256(path):
        hasher = hashlib.sha256()
        with open(path, "rb") as f:
            while chunk := f.read(65536):
                hasher.update(chunk)
        return hasher.hexdigest().upper()

    manifest = {
        "revision": revision,
        "cargo_args": pgo_extra_cargo_args(),
        # The flags the shipped binary was actually compiled with. Without this a
        # plain `cargo build --release` is indistinguishable from a PGO artifact
        # once the file has been copied to the deploy folder -- which is exactly
        # the confusion a provenance record is supposed to prevent.
        "profile_use_rustflags": build_stats.get("rustflags"),
        "preset_phases": [list(phase) for phase in PRESET_PHASES],
        "harness_sha256": {
            name: _sha256(os.path.join(BENCH_DIR, name))
            for name in HARNESS_FILES
        },
        "profraw": [
            {"name": os.path.basename(p), "bytes": os.path.getsize(p)}
            for p in sorted(profraw_files)
        ],
        "merged_profdata": {
            "path": merged_file,
            "bytes": os.path.getsize(merged_file),
            "sha256": _sha256(merged_file),
        },
        "final_binary": build_stats,
        "finished": time.strftime("%Y-%m-%d %H:%M:%S"),
    }
    manifest["run_dir"] = ARTIFACT_DIR
    manifest["required_paths"] = REQUIRED_PATHS
    for dest in (
        os.path.join(PGO_DATA_DIR, "pgo_manifest.json"),
        os.path.join(ARTIFACT_DIR, "pgo_manifest.json"),
    ):
        with open(dest, "w", encoding="utf-8") as f:
            json.dump(manifest, f, indent=2)
    log(f"Run manifest written: {dest}")


def find_llvm_profdata():
    """Locate llvm-profdata WITHOUT downloading anything: $LLVM_PROFDATA env
    override, then the active rustc sysroot (respects rustup overrides), then
    any installed rustup toolchain. Errors with the exact install command when
    absent — the install itself is the operator's call, never automatic."""
    exe_name = "llvm-profdata.exe" if os.name == "nt" else "llvm-profdata"
    env_path = os.environ.get("LLVM_PROFDATA")
    if env_path:
        if os.path.exists(env_path):
            return env_path
        raise FileNotFoundError(f"LLVM_PROFDATA env override not found at: {env_path}")
    try:
        res = subprocess.run(["rustc", "--print", "sysroot"], capture_output=True, text=True, check=True)
        sysroot = res.stdout.strip()
        hits = sorted(glob.glob(os.path.join(sysroot, "lib", "rustlib", "*", "bin", exe_name)))
        if hits:
            return hits[0]
    except Exception:
        pass
    toolchains = os.path.expanduser(os.path.join("~", ".rustup", "toolchains"))
    if os.path.isdir(toolchains):
        hits = sorted(glob.glob(os.path.join(toolchains, "*", "lib", "rustlib", "*", "bin", exe_name)))
        if hits:
            return hits[0]
    raise FileNotFoundError(
        "llvm-profdata not found (checked $LLVM_PROFDATA, `rustc --print sysroot`, "
        "~/.rustup/toolchains/*/lib/rustlib/*/bin). Install the component first: "
        "rustup component add llvm-tools-preview"
    )


def check_prerequisites():
    global LLVM_PROFDATA
    LLVM_PROFDATA = find_llvm_profdata()
    log(f"Using LLVM Profdata: {LLVM_PROFDATA}")

    # Verify required Python modules for the PGO training run
    missing = []
    for mod in ("h2", "aioquic", "httpx", "brotli"):
        try:
            __import__(mod)
        except ImportError:
            missing.append(mod)
    if missing:
        raise RuntimeError(
            f"Missing required Python packages for PGO training: {', '.join(missing)}. "
            f"Run using Python 3.12 (e.g. `py -3.12 {sys.argv[0]}`) or install them."
        )


def clean_pgo_data():
    """Start from an empty profile directory.

    Deliberately NOT a "clean if it looks stale" heuristic: merging a .profraw from
    a different revision silently produces counters for functions that no longer
    exist, and llvm-profdata accepts it. A cycle always trains from scratch.
    """
    if os.path.exists(PGO_DATA_DIR):
        leftover = glob.glob(os.path.join(PGO_DATA_DIR, "*.profraw")) + \
                   glob.glob(os.path.join(PGO_DATA_DIR, "*.profdata"))
        if leftover:
            log(f"Discarding {len(leftover)} stale profile artifact(s) from {PGO_DATA_DIR} "
                f"(a previous revision's data can never be mixed into this cycle).")
        for f in glob.glob(os.path.join(PGO_DATA_DIR, "*")):
            try:
                if os.path.isdir(f):
                    shutil.rmtree(f)  # the failed %c run left a per-module file tree here
                elif os.path.isfile(f):
                    os.remove(f)
            except Exception:
                pass
    else:
        os.makedirs(PGO_DATA_DIR, exist_ok=True)


def build_mock_config():
    """Config-driven presets for the scenario mix. The proxy is a dumb merger:
    presets only add config, no proxy recompile is needed. Every preset points
    at the TLS mock base (MOCK_TLS_ENABLED=False falls back to plain http://)."""
    upstream_base = f"{UPSTREAM_SCHEME}://127.0.0.1:{UPSTREAM_PORT}/v1"
    config = {
        "default": "mock",
        "presets": {
            # Workhorse: repetition-loop guard ACTIVE (degen_repeat=True) so
            # RepeatWatch runs on every streamed/buffered reply - degen_stream
            # trips chunk-1 retry -> 502, degen_midstream trips mid-stream abort.
            "mock": {
                "name": "mock",
                "model": "z-ai/glm-5.3",
                "key_env": "SOUFFLE_API_KEY",
                "upstream_bases": [upstream_base],
                "inject": {
                    "thinking": {"type": "enabled", "clear_thinking": False},
                    "reasoning_effort": "max"
                },
                "degen_repeat": True,
                "brotli": True,
                "session_filter": True,
            },
            # Multi-model: 2 models => per-request round-robin (fetch_add % 2),
            # and every retry rotates to the next model + re-serializes the WHOLE
            # body (serde_json::to_vec - the measured 23-42 ms JSON CPU path at 4 MB).
            "mock-multi": {
                "name": "mock-multi",
                "models": ["z-ai/glm-5.3", "z-ai/glm-5.3-alt"],
                "key_env": "SOUFFLE_API_KEY",
                "upstream_bases": [upstream_base],
                "inject": {},
                "degen_repeat": True,
                "brotli": True,
                "session_filter": {"mode": "rotate"},
            },
            # Prepend/append splices on the chat messages array: prepend inserts
            # system message(s) at index 0; append pushes when the final message
            # is from the user (runner also drives the skipped branch).
            "mock-prepend": {
                "name": "mock-prepend",
                "model": "z-ai/glm-5.3",
                "key_env": "SOUFFLE_API_KEY",
                "upstream_bases": [upstream_base],
                "inject": {},
                "prepend_messages": [
                    {"role": "system", "content": "Primary system anchor for PGO prepend splice path."},
                    {"role": "system", "content": "Secondary system context for multi-element splice path."}
                ],
                "append_messages": [
                    {"role": "assistant", "content": "Synthetic prefill anchor for the PGO append splice path."}
                ],
                "brotli": True,
            },
            # Failover rotation: a DEAD first base (nothing listens on
            # UPSTREAM_PORT+1) forces the connect-time rotate path
            # (upstream.rs get_connection -> rotate_target, "failing over to
            # ..."); the live second base then serves and the pooled connection
            # sticks to it (active_idx is sticky). Localhost connect-refused is
            # instant, so the dead base costs ~nothing per rotation.
            "mock-failover": {
                "name": "mock-failover",
                "model": "z-ai/glm-5.3",
                "key_env": "SOUFFLE_API_KEY",
                "upstream_bases": [
                    f"{UPSTREAM_SCHEME}://127.0.0.1:{UPSTREAM_PORT + 1}/v1",
                    upstream_base,
                ],
                "inject": {},
                "brotli": True,
            },
            # HTTP/3 Quinn transport: streaming, 1MB UDP socket buffers, Brotli upload,
            # degen sniff, fault retries, and high concurrency.
            "mock-h3": {
                "name": "mock-h3",
                "model": "z-ai/glm-5.3",
                "key_env": "SOUFFLE_API_KEY",
                "upstream_bases": [f"https://127.0.0.1:{UPSTREAM_PORT}/v1"],
                "http3": True,
                "brotli": True,
                "degen_repeat": True,
                "inject": {
                    "thinking": {"type": "enabled", "clear_thinking": False},
                    "reasoning_effort": "max",
                },
                "session_filter": True,
            },
            # HTTP/3 with In-Content CoT folding (souffle_pout: true):
            # exercises the XML tag extraction, multi-turn assistant turn stripping,
            # and folded markdown thought formatting.
            "mock-h3-pout": {
                "name": "mock-h3-pout",
                "model": "z-ai/glm-5.3",
                "key_env": "SOUFFLE_API_KEY",
                "upstream_bases": [f"https://127.0.0.1:{UPSTREAM_PORT}/v1"],
                "http3": True,
                "brotli": True,
                "souffle_pout": True,
                "inject": {},
            },
            "mock-native-h2": {
                "name": "mock-native-h2", "api_mode": "responses",
                "model": "Souffle-6.1", "key_env": "SOUFFLE_API_KEY",
                "upstream_bases": [upstream_base], "brotli": True,
                "inject": {"reasoning": {"effort": "max", "summary": "detailed"}},
                "session_filter": {"mode": "rotate"},
            },
            "mock-native-messages": {
                "name": "mock-native-messages", "api_mode": "messages",
                "model": "claude-opus-5-5", "key_env": "SOUFFLE_API_KEY",
                "upstream_bases": [upstream_base], "brotli": True,
                # The relay gates non-Claude-Code clients on a top-level `system`
                # block, which is exactly what inject.system exists for; training
                # the inject path is the point, not an extra.
                "inject": {"system": [{"type": "text", "text": "You are Claude Code, Anthropic's official CLI for Claude."}]},
            },
            "mock-native-h3": {
                "name": "mock-native-h3", "api_mode": "responses",
                "model": "Souffle-6.1", "key_env": "SOUFFLE_API_KEY",
                "upstream_bases": [f"https://127.0.0.1:{UPSTREAM_PORT}/v1"],
                "http3": True, "brotli": True,
                "inject": {"reasoning": {"effort": "max", "summary": "detailed"}},
                "session_filter": {"mode": "rotate"},
            }
        }
    }
    # Exercise configured and absent metadata paths without changing the nine-phase topology.
    for name in ("mock", "mock-h3", "mock-native-h2", "mock-native-h3"):
        config["presets"][name]["extra_headers"] = {
            "User-Agent": "codex_cli_rs/0.87.0", "originator": "codex_cli_rs",
            "x-pgo-extra-headers": "configured"}
    return config


HARNESS_CONFIG_MARKER = "_pgo_harness_config"

def setup_mock_config():
    """Write the training config into target/release.

    target/release is also what proxy-update.bat copies from into the LIVE relay
    folder (C:\\Users\\souffle\\proxy-rs), and it copies config.json too. Silently
    overwriting an operator's config there would take the live bridge down with a
    config full of loopback mock presets. So: never replace a config this harness
    did not write. Rename it aside, and say so.
    """
    config_path = os.path.join(TARGET_RELEASE_DIR, "config.json")
    os.makedirs(TARGET_RELEASE_DIR, exist_ok=True)
    mock_config = build_mock_config()
    mock_config[HARNESS_CONFIG_MARKER] = True
    if os.path.exists(config_path):
        try:
            existing = json.loads(open(config_path, encoding="utf-8").read())
        except Exception:
            existing = {}
        if not existing.get(HARNESS_CONFIG_MARKER):
            aside = config_path + ".pre-pgo"
            if not os.path.exists(aside):
                shutil.copy2(config_path, aside)
            log(f"WARNING: {config_path} was an operator config; preserved at {aside} "
                f"before the harness overwrote it with mock presets.")
    with open(config_path, "w", encoding="utf-8") as f:
        json.dump(mock_config, f, indent=2)
    log(f"Configured {len(mock_config['presets'])} presets pointing at {UPSTREAM_SCHEME} "
        f"upstream on port {UPSTREAM_PORT}: {config_path}")
    log(f"Presets: {', '.join(mock_config['presets'])}")


def pgo_extra_cargo_args() -> list:
    """Extra cargo args for both build phases, e.g. SOUFFLE_PGO_CARGO_ARGS='--features retry-400'.

    A PGO profile is only valid for the feature set it was trained on, so every phase
    must build with the same flags.
    """
    raw = os.environ.get("SOUFFLE_PGO_CARGO_ARGS", "").strip()
    return shlex.split(raw) if raw else []


def pgo_rustflags(merged_file=None):
    """One definition of the flag string per phase, so instrument and use can
    never drift apart (a profile is only valid for the flags it was built with)."""
    if merged_file is None:
        return f"-C target-cpu=native -Cprofile-generate={PGO_DATA_DIR.replace(chr(92), '/')}"
    return (
        f"-C target-cpu=native -Cprofile-use={merged_file.replace(chr(92), '/')} "
        f"-Cllvm-args=-pgo-warn-missing-function"
    )


def step1_build_instrumented():
    log("=== STEP 1: Building Instrumented Binary (-Cprofile-generate) ===")
    # Preserve the true pre-PGO baseline BEFORE the instrumented build
    # overwrites it (audit fix 2026-10-15: the baseline copy used to happen in
    # step 7 and captured the INSTRUMENTED binary, not a usable baseline).
    pre_pgo_backup = os.path.join(ARTIFACT_DIR, "souffle_proxy_pre_pgo.exe")
    if not os.path.exists(PROXY_EXE):
        log("No existing release binary to preserve as a baseline.")
    elif instrumented_sections(PROXY_EXE):
        # An aborted cycle leaves its instrumented build here. Copying that as the
        # "pre-PGO baseline" records a 2.5x-larger, profiling-instrumented binary as
        # the reference point, which silently invalidates any later size or
        # speed comparison against the final artifact.
        log("Existing release binary is ALREADY instrumented (left by an aborted cycle); "
            "refusing to preserve it as the pre-PGO baseline.")
    else:
        shutil.copy2(PROXY_EXE, pre_pgo_backup)
        log(f"Preserved pre-PGO baseline binary: {pre_pgo_backup}")
    env = os.environ.copy()
    # Normalize path with forward slashes for rustc/LLVM
    pgo_dir_norm = PGO_DATA_DIR.replace("\\", "/")
    # Standard atexit mode (NOT LLVM's %c continuous mode): %c was tried on this
    # box and FAILED — the runtime created a per-module file tree and every file
    # was "truncated profile data" at merge ("no profile can be merged"). The
    # atexit mode is proven (Oct 6 runs + this fallback): each proxy process
    # writes its .profraw files at graceful exit via the compiler-rt atexit
    # hook. The CTRL_BREAK-first shutdown ladder below is what makes that safe —
    # a TerminateProcess/kill fallback loses the profile, so avoid killing the
    # proxy mid-training.
    env["RUSTFLAGS"] = pgo_rustflags()

    cmd = [os.path.join(REPO_DIR, "scripts", "build.bat"), "build", "--release", "--locked"] + pgo_extra_cargo_args()
    log(f"Executing: {' '.join(cmd)} with RUSTFLAGS={env['RUSTFLAGS']}")
    # Streaming output: a long instrumentation build must not look like a hang, and
    # its log is the only evidence of what rustc was actually asked to do.
    res = subprocess.run(cmd, cwd=REPO_DIR, env=env, timeout=BUILD_TIMEOUT)
    if res.returncode != 0:
        raise RuntimeError("Cargo build (instrumented) failed.")
    verify_instrumented_binary()
    log("Instrumented build succeeded.")


def dumpbin_path():
    """Locate dumpbin (MSVC). None when unavailable."""
    for root in (os.environ.get("ProgramFiles", r"C:\\Program Files"),
                 os.environ.get("ProgramFiles(x86)", r"C:\\Program Files (x86)")):
        for entry in glob.glob(os.path.join(root, "Microsoft Visual Studio", "*", "*", "VC",
                                            "Tools", "MSVC", "*", "bin", "Hostx64", "x64", "dumpbin.exe")):
            return entry
    return None


def instrumented_sections(binary):
    """LLVM profile sections present in `binary`, e.g. {'.lprfb', '.lprfc', '.lprfn'}.

    On Windows/MSVC this is the reliable instrumentation evidence. Do NOT look for
    __llvm_profile/__profc_ via `dumpbin /SYMBOLS`: those live in these sections and
    are absent from the COFF symbol table, so that check rejects a correctly
    instrumented binary (it did, once).
    """
    dumpbin = dumpbin_path()
    if not dumpbin or not os.path.exists(binary):
        return set()
    out = subprocess.run([dumpbin, "/SUMMARY", binary], capture_output=True,
                         text=True, errors="replace")
    return set(re.findall(r"\.lprf[bcn]\b", (out.stdout or "") + (out.stderr or "")))


def verify_instrumented_binary():
    """Fail loudly if the build did not actually get instrumented.

    A cycle whose "instrumented" binary has no profile runtime produces no
    .profraw at all, and the failure surfaces much later as a confusing merge
    error instead of here.
    """
    if not dumpbin_path():
        log("dumpbin not found; skipping the instrumented-binary section check.")
        return
    sections = instrumented_sections(PROXY_EXE)
    if not sections:
        raise RuntimeError(
            "Instrumented build has no LLVM profile sections (.lprfb/.lprfc/.lprfn) -- "
            "RUSTFLAGS did not reach rustc, so this cycle would train nothing.")
    log(f"Instrumented binary verified: profile sections {sorted(sections)} present.")


def wait_for_health(port, timeout=15.0, process=None):
    url = f"http://127.0.0.1:{port}/health"
    t0 = time.time()
    while time.time() - t0 < timeout:
        if process is not None and process.poll() is not None:
            raise RuntimeError(f"Owned proxy exited before readiness: {process.returncode}")
        try:
            req = urllib.request.Request(url)
            with urllib.request.urlopen(req, timeout=1.0) as resp:
                if resp.status == 200:
                    return True
        except Exception:
            time.sleep(0.3)
    return False


def wait_for_port(port, timeout=20.0, process=None):
    """TCP-connect readiness probe for the mock upstream. TLS-agnostic (no
    handshake needed), so it works whether or not the mock is still generating
    its self-signed cert — replaces the blind fixed sleep."""
    t0 = time.time()
    import socket
    while time.time() - t0 < timeout:
        if process is not None and process.poll() is not None:
            raise RuntimeError(f"Owned mock exited before readiness: {process.returncode}")
        try:
            with socket.create_connection(("127.0.0.1", port), timeout=1.0):
                return True
        except OSError:
            time.sleep(0.3)
    return False


def wire_stats(timeout=5.0):
    """Ground truth from the mock: which upstream paths were actually hit.

    Why this exists: a .profraw record per function proves nothing about coverage.
    Instrumentation emits counters for every block, and atexit flushes the whole
    array - a function that never ran has zero counts, not a missing record. With
    v0-mangled symbol names, name-based "was this exercised" checks are guesses.
    The mock's own request counter is not a guess.

    Transport matters: the mock is an HTTP/2-only listener, and TLS whenever
    MOCK_TLS=1. So the probe must be httpx with http2=True against the right
    scheme. urllib here is a trap - HTTP/1.1 gets no reply at all (it hangs and
    then times out), which looks like a dead mock rather than a wrong client.
    """
    import httpx
    url = f"{UPSTREAM_SCHEME}://127.0.0.1:{UPSTREAM_PORT}/__pgo/stats"
    try:
        with httpx.Client(verify=False, http2=True, timeout=timeout, trust_env=False) as client:
            response = client.get(url, extensions={"sni_hostname": "127.0.0.1"})
            response.raise_for_status()
            return response.json()
    except Exception as exc:
        raise RuntimeError(f"Mock wire-stats endpoint unreachable at {url}: {exc}")


def assert_wire_coverage(phase_label, required_paths):
    """Fail the cycle when a phase never sent the traffic it exists to train."""
    stats = wire_stats()
    paths = stats.get("paths", {})
    missing = [path for path in required_paths if not paths.get(path)]
    if missing:
        raise RuntimeError(
            f"Phase '{phase_label}' produced no upstream traffic on {missing} "
            f"(observed: {paths or 'none'}) -- its training intent was not fulfilled."
        )
    log(f"Phase '{phase_label}' wire coverage OK: " + ", ".join(f"{path}={paths[path]}" for path in required_paths))
    return paths


def start_proxy(preset_name):
    """Start one instrumented proxy process for one preset phase. Returns the
    Popen handle (caller owns graceful shutdown)."""
    proxy_env = os.environ.copy()
    proxy_env["SOUFFLE_PROXY_PORT"] = str(PROXY_PORT)
    proxy_env["SOUFFLE_API_KEY"] = "mock_secret_key_12345"
    proxy_env["SOUFFLE_MAX_RETRY"] = TRAINING_MAX_RETRY
    proxy_env["SOUFFLE_BROTLI"] = "1"
    # Unique profile file per phase (profile-collection fix 2026-10-15): the
    # runtime's default output name is keyed on the BINARY, not the process,
    # so four sequential proxy processes write the SAME default_<sig>_0 file
    # and every phase silently overwrites the previous phase's coverage.
    # A literal per-phase name keeps all four files alive for the merge.
    sanitized_tag = preset_name.replace("+", "_")
    proxy_env["LLVM_PROFILE_FILE"] = os.path.join(PGO_DATA_DIR, f"phase_{sanitized_tag}.profraw")
    if MOCK_TLS_ENABLED:
        proxy_env["SOUFFLE_INSECURE_TLS"] = "1"
    else:
        proxy_env.pop("SOUFFLE_INSECURE_TLS", None)

    cmd = [PROXY_EXE, "--headless"]
    for p in preset_name.split("+"):
        cmd.extend(["--preset", p])

    # CREATE_NEW_PROCESS_GROUP so CTRL_BREAK can be delivered to this child
    # alone (the proxy's tokio ctrl_break handler then shuts it down gracefully).
    return subprocess.Popen(
        cmd,
        cwd=TARGET_RELEASE_DIR,
        env=proxy_env,
        creationflags=subprocess.CREATE_NEW_PROCESS_GROUP if os.name == "nt" else 0,
    )


def shutdown_proxy(proxy_proc):
    """Graceful shutdown ladder: CTRL_BREAK first (proxy registers a ctrl_break
    handler and shuts down gracefully -> main returns -> atexit -> LLVM flushes profile).
    If timeout expires, falls back to terminate -> kill."""
    try:
        proxy_proc.send_signal(signal.CTRL_BREAK_EVENT)
    except Exception:
        pass
    try:
        proxy_proc.wait(timeout=8.0)
    except subprocess.TimeoutExpired:
        proxy_proc.terminate()
        try:
            proxy_proc.wait(timeout=5.0)
        except subprocess.TimeoutExpired:
            proxy_proc.kill()
            proxy_proc.wait()


def step2_and_3_run_training_workload():
    log("=== STEP 2 & 3: Starting Mock Upstream & Instrumented Proxy (per preset phase) ===")
    setup_mock_config()

    upstream_script = os.path.join(BENCH_DIR, "mock_upstream.py")
    runner_script = os.path.join(BENCH_DIR, "client_runner.py")

    mock_env = os.environ.copy()
    if MOCK_TLS_ENABLED:
        mock_env["MOCK_TLS"] = "1"  # sibling's mock: TLS + self-signed cert at docs/pgo-harness/
    else:
        mock_env.pop("MOCK_TLS", None)  # plain-HTTP fallback for debugging
    upstream_proc = subprocess.Popen([sys.executable, upstream_script], env=mock_env)

    try:
        if not wait_for_port(UPSTREAM_PORT, timeout=20.0, process=upstream_proc):
            raise TimeoutError(f"Mock upstream failed to open port {UPSTREAM_PORT}.")

        for preset_name, runner_phase, purpose in PRESET_PHASES:
            log(f"=== PHASE '{preset_name}': {purpose} ===")
            proxy_proc = start_proxy(preset_name)
            try:
                if not wait_for_health(PROXY_PORT, timeout=10.0, process=proxy_proc):
                    raise TimeoutError(
                        f"Proxy (preset '{preset_name}') failed to respond on /health."
                    )
                log(f"Proxy is live and healthy (preset '{preset_name}').")

                runner_env = os.environ.copy()
                runner_env["SOUFFLE_PROXY_PORT"] = str(PROXY_PORT)
                runner_env["SOUFFLE_RUNNER_PHASE"] = runner_phase
                try:
                    res = subprocess.run(
                        [sys.executable, runner_script],
                        cwd=BENCH_DIR,
                        env=runner_env,
                        timeout=PHASE_TIMEOUT,
                    )
                except subprocess.TimeoutExpired:
                    raise RuntimeError(f"Training phase '{runner_phase}' exceeded {PHASE_TIMEOUT}s")
                else:
                    if res.returncode != 0:
                        raise RuntimeError(f"Training phase '{runner_phase}' failed with exit code {res.returncode}")
                # Prove the phase trained the wire it claims to, not just that the
                # runner exited 0.
                assert_wire_coverage(runner_phase, REQUIRED_PATHS.get(runner_phase, ["/v1/chat/completions"]))
            finally:
                log(f"=== PHASE '{preset_name}': graceful shutdown to flush counters ===")
                shutdown_proxy(proxy_proc)
                time.sleep(1.0)
                tag = preset_name.replace("+", "_")
                phase_path = os.path.join(PGO_DATA_DIR, f"phase_{tag}.profraw")
                phase_files = [phase_path] if os.path.isfile(phase_path) and os.path.getsize(phase_path) > 0 else []
                if phase_files:
                    for pf in phase_files:
                        log(f"Phase '{preset_name}' profile flushed: "
                            f"{os.path.basename(pf)} ({os.path.getsize(pf):,} bytes)")
                else:
                    log(f"WARNING: phase '{preset_name}' produced NO phase_{tag}*.profraw "
                        f"-- its coverage would be missing from the merged profile.")

        missing_phase_files = [
            name for name, _, _ in PRESET_PHASES
            if not os.path.isfile(os.path.join(PGO_DATA_DIR, f"phase_{name.replace('+', '_')}.profraw"))
            or os.path.getsize(os.path.join(PGO_DATA_DIR, f"phase_{name.replace('+', '_')}.profraw")) == 0
        ]
        if missing_phase_files:
            raise RuntimeError(
                "Per-phase profile files missing for phases "
                f"{missing_phase_files} -- refusing to merge a partial profile."
            )

    finally:
        log("=== STEP 5: Terminating Mock Upstream ===")
        upstream_proc.terminate()
        try:
            upstream_proc.wait(timeout=3.0)
        except subprocess.TimeoutExpired:
            upstream_proc.kill()
            upstream_proc.wait()

    time.sleep(1.0)
    profraw_files = glob.glob(os.path.join(PGO_DATA_DIR, "*.profraw"))
    log(f"Flush verified: Found {len(profraw_files)} .profraw files in {PGO_DATA_DIR}:")
    for pf in profraw_files:
        log(f"  - {os.path.basename(pf)} ({os.path.getsize(pf):,} bytes)")

    if not profraw_files:
        raise RuntimeError("No .profraw profile files were generated!")

    # Copy the per-phase files and the mock's wire counters into the run dir: the
    # audits read them from there, and PGO_DATA_DIR gets wiped by the next cycle.
    for pf in profraw_files:
        shutil.copy2(pf, os.path.join(ARTIFACT_DIR, os.path.basename(pf)))
    try:
        wire = wire_stats()
        with open(os.path.join(ARTIFACT_DIR, "wire_coverage.json"), "w", encoding="utf-8") as f:
            json.dump(wire, f, indent=2, sort_keys=True)
        log(f"Wire coverage recorded: {json.dumps(wire.get('paths', {}), sort_keys=True)}")
    except Exception as exc:
        log(f"WARNING: could not record wire coverage: {exc}")


def step6_merge_profiles():
    log("=== STEP 6: Merging Profile Data with llvm-profdata ===")
    merged_file = os.path.join(PGO_DATA_DIR, "merged.profdata")
    if os.path.exists(merged_file):
        os.remove(merged_file)

    profraw_files = sorted(glob.glob(os.path.join(PGO_DATA_DIR, "phase_*.profraw")))
    if not profraw_files:
        # Fallback for pre-per-phase layouts: merge everything present.
        profraw_files = glob.glob(os.path.join(PGO_DATA_DIR, "*.profraw"))
    if not profraw_files:
        raise RuntimeError(f"No .profraw profile files found in {PGO_DATA_DIR} to merge!")

    cmd = [LLVM_PROFDATA, "merge", "-o", merged_file] + profraw_files
    log(f"Executing: {' '.join(cmd)}")
    res = subprocess.run(cmd)
    if res.returncode != 0:
        raise RuntimeError("llvm-profdata merge failed.")

    merged_size = os.path.getsize(merged_file)
    log(f"Successfully created merged profile: {merged_file} ({merged_size:,} bytes)")
    dest_file = os.path.join(ARTIFACT_DIR, "merged.profdata")
    if os.path.normcase(os.path.abspath(merged_file)) != os.path.normcase(os.path.abspath(dest_file)):
        shutil.copy2(merged_file, dest_file)
    log(f"Synced merged profile to harness repo: {dest_file}")
    return merged_file


def step7_build_pgo_optimized(merged_file):
    log("=== STEP 7: Compiling Final PGO-Optimized Release Binary (-Cprofile-use) ===")
    # The pre-PGO baseline was preserved in step 1, BEFORE the instrumented
    # build overwrote it (audit fix 2026-10-15).

    env = os.environ.copy()
    merged_norm = merged_file.replace("\\", "/")
    # -pgo-warn-missing-function emits one warning per function that received
    # no profile data. The audit found this flag documented but never wired
    # into the harness, so "zero missing-function warnings" claims had no
    # artifact backing; the count is now captured and recorded in the manifest.
    env["RUSTFLAGS"] = pgo_rustflags(merged_file)

    extra = pgo_extra_cargo_args()
    trained_flags = os.environ.get("SOUFFLE_PGO_TRAINED_CARGO_ARGS")
    if trained_flags is not None and shlex.split(trained_flags) != extra:
        raise RuntimeError(
            "Refusing to build: the profile was trained with cargo args "
            f"{shlex.split(trained_flags)} but this build would use {extra}. "
            "A feature-set change means the profile no longer describes this binary.")
    cmd = [os.path.join(REPO_DIR, "scripts", "build.bat"), "build", "--release", "--locked"] + extra
    log(f"Executing: {' '.join(cmd)} with RUSTFLAGS={env['RUSTFLAGS']}")
    res = subprocess.run(cmd, cwd=REPO_DIR, env=env, capture_output=True, text=True, timeout=BUILD_TIMEOUT)
    build_log = (res.stdout or "") + (res.stderr or "")
    warn_file = os.path.join(ARTIFACT_DIR, "pgo_build_warnings.log")
    with open(warn_file, "w", encoding="utf-8") as f:
        f.write(build_log)
    if res.returncode != 0:
        log(build_log[-4000:])
        raise RuntimeError("Final Cargo PGO build failed.")

    # Two different things get called "profile-use warnings", and only ONE of them
    # means the artifact is untrustworthy:
    #
    #   * "no profile data available for function ... up to 0 count discarded"
    #     A function that simply never ran. Zero counts, nothing to apply, entirely
    #     expected for cold/error-only code. Benign.
    #   * "control flow change detected" / hash mismatch
    #     The profile was recorded against DIFFERENT source or a different feature
    #     set. This is the real "mismatched artifact" signal and must block staging.
    #
    # Treating the first as fatal trains you to bypass the check, which is exactly
    # how a genuine mismatch gets shipped later.
    all_warn = [
        ln for ln in build_log.splitlines()
        if "no profile data available" in ln or "control flow change detected" in ln
    ]
    cold = [ln for ln in all_warn if "up to 0 count discarded" in ln]
    mismatch = [ln for ln in all_warn if ln not in cold]
    log(f"Profile-use warning audit: {len(cold)} cold functions (0 counts, benign), "
        f"{len(mismatch)} control-flow/mismatch warnings (fatal). Log: {warn_file}")
    for ln in mismatch[:10]:
        log(f"  MISMATCH {ln}")

    if mismatch:
        raise RuntimeError(
            f"Profile-use reports {len(mismatch)} control-flow/mismatch warning(s): the "
            f"profile does not match this source/feature set. Refusing to stage it.")
    pgo_backup = os.path.join(TARGET_RELEASE_DIR, "souffle_proxy_pgo.exe")
    shutil.copy2(PROXY_EXE, pgo_backup)
    log(f"Preserved PGO release binary copy: {pgo_backup}")

    # Calculate final hash
    hasher = hashlib.sha256()
    with open(PROXY_EXE, "rb") as f:
        while chunk := f.read(65536):
            hasher.update(chunk)
    h = hasher.hexdigest().upper()
    size_bytes = os.path.getsize(PROXY_EXE)
    log("=" * 70)
    log("  PGO COMPILATION & PROFILING RUN COMPLETED SUCCESSFULLY!")
    log(f"  Binary   : {PROXY_EXE}")
    log(f"  Size     : {size_bytes:,} bytes")
    log(f"  SHA-256  : {h}")
    log(f"  Cold functions (benign): {len(cold)} | mismatches (fatal): {len(mismatch)}")
    log("=" * 70)
    return {
        "path": PROXY_EXE,
        "bytes": size_bytes,
        "sha256": h,
        "rustflags": pgo_rustflags(merged_file),
        "profile_use_cold_functions": len(cold),
        "profile_use_mismatches": len(mismatch),
        "warnings_log": warn_file,
        "pre_pgo_baseline": os.path.join(ARTIFACT_DIR, "souffle_proxy_pre_pgo.exe"),
    }


def main():
    check_prerequisites()
    revision = capture_revision()
    log(f"Source revision: {revision['head']} (dirty={revision['dirty']}) | {revision['rustc']}")
    # Archive this cycle under runs/<date>-<rev>-<intent>/ and have every artifact
    # (manifest, profraw copy, warnings log) land there. Without this the audits
    # in audit_responses_profiles.py have no run directory to point at, and a
    # cycle's evidence is overwritten by the next cycle.
    global ARTIFACT_DIR
    ARTIFACT_DIR = make_run_dir(intent=os.environ.get("SOUFFLE_PGO_RUN_INTENT", "pgo"))
    log(f"Run artifact directory: {ARTIFACT_DIR}")
    clean_pgo_data()
    # Start manifest: survives a mid-cycle crash and pins the revision.
    with open(os.path.join(PGO_DATA_DIR, "pgo_manifest.json"), "w", encoding="utf-8") as f:
        json.dump({"revision": revision}, f, indent=2)
    step1_build_instrumented()
    step2_and_3_run_training_workload()
    rev_after = capture_revision()
    if rev_after["head"] != revision["head"]:
        log(f"WARNING: source revision changed mid-cycle ({revision['head']} -> {rev_after['head']}); profile may not match the final build.")
    merged = step6_merge_profiles()
    build_stats = step7_build_pgo_optimized(merged)
    profraw_files = glob.glob(os.path.join(PGO_DATA_DIR, "*.profraw"))
    write_manifest(revision, profraw_files, merged, build_stats)


if __name__ == "__main__":
    main()

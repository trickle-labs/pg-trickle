#!/usr/bin/env bash
# scripts/run_benchmarks.sh — Run Criterion benchmarks with pg_stub preloaded
#
# pgrx extensions reference PostgreSQL server symbols (e.g.
# CurrentMemoryContext, ErrorContext) that are only available inside the
# postgres process.  Criterion benchmarks exercise pure Rust logic and never
# call those symbols, but the benchmark binary still links them.
#
# Workaround (all platforms):
#   1. Compile the pg_stub shared library that provides NULL/no-op definitions.
#   2. Compile the bench binaries with `--no-run`.
#   3. Run each binary with LD_PRELOAD (Linux) or DYLD_INSERT_LIBRARIES (macOS).
#
# Usage:
#   ./scripts/run_benchmarks.sh                          # all benchmarks
#   ./scripts/run_benchmarks.sh diff_operators            # specific bench
#   ./scripts/run_benchmarks.sh -- --output-format bencher # pass criterion args
#
# Environment variables:
#   BENCH_QUICK=1    — Use 100 samples, a 5s measurement, and a 1s warm-up for CI.
#   BENCH_FEATURES   — Cargo features (default: pg18)
#   BENCH_PROJECT_DIR — Project checkout to benchmark (default: this script's repo)
#   BENCH_EXEC_DIR    — Stable directory for running built binaries across source checkouts.

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
PROJECT_DIR="${BENCH_PROJECT_DIR:-$(cd "$SCRIPT_DIR/.." && pwd)}"
TARGET_DIR="${CARGO_TARGET_DIR:-$PROJECT_DIR/target}"
STUB_SRC="$PROJECT_DIR/scripts/pg_stub.c"
FEATURES="${BENCH_FEATURES:-pg18}"

OS="$(uname)"
case "$OS" in
    Darwin)
        STUB_LIB="$TARGET_DIR/libpg_stub.dylib"
        STUB_CC_FLAGS="-shared -install_name @rpath/libpg_stub.dylib"
        PRELOAD_VAR="DYLD_INSERT_LIBRARIES"
        ;;
    *)
        STUB_LIB="$TARGET_DIR/libpg_stub.so"
        STUB_CC_FLAGS="-shared -fPIC"
        PRELOAD_VAR="LD_PRELOAD"
        ;;
esac

# All bench targets in the project
ALL_BENCHES=("refresh_bench" "diff_operators")

# ── Parse arguments ───────────────────────────────────────────────────────
BENCH_FILTER=()
CRITERION_ARGS=()
FOUND_DASHDASH=false

for arg in "$@"; do
    if [[ "$arg" == "--" ]]; then
        FOUND_DASHDASH=true
        continue
    fi
    if $FOUND_DASHDASH; then
        CRITERION_ARGS+=("$arg")
    else
        BENCH_FILTER+=("$arg")
    fi
done

# If no filter provided, run all benches
if [[ ${#BENCH_FILTER[@]} -eq 0 ]]; then
    BENCH_FILTER=("${ALL_BENCHES[@]}")
fi

# ── Quick mode for CI regression gates ────────────────────────────────────
# BENCH_QUICK=1 keeps Criterion's full sample count and measurement time while
# shortening warm-up for CI.
if [[ "${BENCH_QUICK:-0}" == "1" ]]; then
    echo "BENCH_QUICK=1: using sample-size=100, measurement-time=5s, warm-up-time=1s"
    CRITERION_ARGS+=("--sample-size" "100" "--measurement-time" "5" "--warm-up-time" "1")
fi

# ── Helper: ensure_stub ───────────────────────────────────────────────────
ensure_stub() {
    if [[ ! -f "$STUB_LIB" ]] || [[ "$STUB_SRC" -nt "$STUB_LIB" ]]; then
        echo "Building $(basename "$STUB_LIB") ..."
        mkdir -p "$(dirname "$STUB_LIB")"
        # shellcheck disable=SC2086
        cc $STUB_CC_FLAGS -o "$STUB_LIB" "$STUB_SRC" 2>&1
    fi
}

# ── Helper: find bench binary ────────────────────────────────────────────
find_bench_binary() {
    local bench_name="$1"
    python3 -c 'import json, sys
for line in open(sys.argv[1], encoding="utf-8"):
    message = json.loads(line)
    if (message.get("reason") == "compiler-artifact"
            and message.get("target", {}).get("name") == sys.argv[2]
            and "bench" in message["target"].get("kind", [])
            and message.get("executable")):
        print(message["executable"])' "$CARGO_MESSAGES" "$bench_name"
}

# ── Main ──────────────────────────────────────────────────────────────────
cd "$PROJECT_DIR"

ensure_stub

# Build bench flags for cargo
CARGO_BENCH_FLAGS=()
for bench in "${BENCH_FILTER[@]}"; do
    CARGO_BENCH_FLAGS+=("--bench" "$bench")
done

# Compile benchmarks without running them
echo "Compiling benchmarks ..."
CARGO_MESSAGES=$(mktemp)
trap 'rm -f "$CARGO_MESSAGES"' EXIT
if cargo bench --features "$FEATURES" "${CARGO_BENCH_FLAGS[@]}" --no-run \
    --message-format=json-render-diagnostics > "$CARGO_MESSAGES"; then
    CARGO_STATUS=0
else
    CARGO_STATUS=$?
fi
python3 -c 'import json, sys
for line in open(sys.argv[1], encoding="utf-8"):
    message = json.loads(line)
    if message.get("reason") == "compiler-message":
        print(message["message"].get("rendered") or message["message"].get("message", ""), file=sys.stderr, end="")' "$CARGO_MESSAGES"
if [[ "$CARGO_STATUS" != 0 ]]; then
    exit "$CARGO_STATUS"
fi

if [[ -n "${BENCH_BINARY_MANIFEST:-}" ]]; then
python3 -c 'import hashlib, json, pathlib, sys, tomllib
messages = pathlib.Path(sys.argv[1])
project = pathlib.Path(sys.argv[2]).resolve()
output = pathlib.Path(sys.argv[3])
stub = pathlib.Path(sys.argv[4]).resolve()
requested = set(sys.argv[5:])
def file_identity(path):
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(chunk)
    return {
        "path": path.relative_to(project).as_posix() if path.is_relative_to(project) else path.name,
        "size_bytes": path.stat().st_size,
        "sha256": digest.hexdigest(),
    }
binaries = {}
for line in messages.read_text(encoding="utf-8").splitlines():
    message = json.loads(line)
    if message.get("reason") != "compiler-artifact" or "bench" not in message.get("target", {}).get("kind", []):
        continue
    executable = message.get("executable")
    if executable and message["target"]["name"] in requested:
        binary = pathlib.Path(executable).resolve()
        binaries[message["target"]["name"]] = file_identity(binary)
if not binaries:
    raise SystemExit("no Criterion benchmark binaries found for manifest")
lock = tomllib.loads((project / "Cargo.lock").read_text(encoding="utf-8"))
criterion_version = next((package["version"] for package in lock["package"] if package["name"] == "criterion"), None)
cargo_manifest = tomllib.loads((project / "Cargo.toml").read_text(encoding="utf-8"))
project_config = project / ".cargo/config.toml"
rustflags = __import__("os").environ.get("RUSTFLAGS", "")
encoded_flags = __import__("os").environ.get("CARGO_ENCODED_RUSTFLAGS", "")
output.parent.mkdir(parents=True, exist_ok=True)
output.write_text(json.dumps({
    "profile": "bench",
    "features": __import__("os").environ.get("BENCH_FEATURES", "pg18"),
    "rustflags": rustflags,
    "cargo_encoded_rustflags": encoded_flags,
    "target": __import__("os").environ.get("CARGO_BUILD_TARGET"),
    "preload_library": file_identity(stub),
    "profile_configuration": {
        "bench": cargo_manifest.get("profile", {}).get("bench", {}),
        "release_inherited_by_bench": cargo_manifest.get("profile", {}).get("release", {}),
        "environment_overrides": {
            key: value for key, value in __import__("os").environ.items()
            if key.startswith(("CARGO_PROFILE_BENCH_", "CARGO_PROFILE_RELEASE_"))
        },
    },
    "project_cargo_config_sha256": hashlib.sha256(project_config.read_bytes()).hexdigest() if project_config.is_file() else None,
    "cargo_lock_sha256": hashlib.sha256((project / "Cargo.lock").read_bytes()).hexdigest(),
    "criterion_version": criterion_version,
    "binaries": binaries,
}, indent=2) + "\n", encoding="utf-8")' \
        "$CARGO_MESSAGES" "$PROJECT_DIR" "$BENCH_BINARY_MANIFEST" "$STUB_LIB" "${BENCH_FILTER[@]}"
fi

# Run each benchmark binary with the stub preloaded
EXIT_CODE=0
for bench in "${BENCH_FILTER[@]}"; do
    BENCH_BIN=$(find_bench_binary "$bench")
    if [[ -z "${BENCH_BIN:-}" ]]; then
        echo "ERROR: Could not find benchmark binary for '$bench'" >&2
        EXIT_CODE=1
        continue
    fi

    echo ""
    echo "Running: $(basename "$BENCH_BIN") (with $(basename "$STUB_LIB"))"
    if [[ -n "${BENCH_EXEC_DIR:-}" ]]; then
        mkdir -p "$BENCH_EXEC_DIR"
        BENCH_EXEC_DIR="$(cd "$BENCH_EXEC_DIR" && pwd)"
        EXEC_BINARY="$BENCH_EXEC_DIR/$bench"
        EXEC_STUB="$BENCH_EXEC_DIR/$(basename "$STUB_LIB")"
        cp "$BENCH_BIN" "$EXEC_BINARY"
        cp "$STUB_LIB" "$EXEC_STUB"
        cmp -s "$BENCH_BIN" "$EXEC_BINARY" || { echo "ERROR: benchmark copy changed: $BENCH_BIN" >&2; exit 1; }
        cmp -s "$STUB_LIB" "$EXEC_STUB" || { echo "ERROR: preload library copy changed: $STUB_LIB" >&2; exit 1; }
        echo "Stable execution path: $EXEC_BINARY (cwd $BENCH_EXEC_DIR, preload $EXEC_STUB)"
        if [[ -n "${BENCH_CPU_AFFINITY:-}" ]]; then
            if [[ "$OS" != "Linux" || ! "${BENCH_CPU_AFFINITY}" =~ ^[0-9]+$ ]] || ! command -v taskset >/dev/null 2>&1; then
                echo "ERROR: BENCH_CPU_AFFINITY requires a Linux CPU ID and taskset" >&2
                exit 1
            fi
            echo "Pinning benchmark process to logical CPU $BENCH_CPU_AFFINITY"
        fi
        if ! (
            cd "$BENCH_EXEC_DIR"
            unset BENCH_PROJECT_DIR BENCH_BINARY_MANIFEST
            export "$PRELOAD_VAR"="$EXEC_STUB"
            if [[ -n "${BENCH_CPU_AFFINITY:-}" ]]; then
                taskset --cpu-list "$BENCH_CPU_AFFINITY" "./$bench" --bench "${CRITERION_ARGS[@]+"${CRITERION_ARGS[@]}"}"
            else
                "./$bench" --bench "${CRITERION_ARGS[@]+"${CRITERION_ARGS[@]}"}"
            fi
        ); then
            EXIT_CODE=1
        fi
    else
        export "$PRELOAD_VAR"="$STUB_LIB"
        if ! "$BENCH_BIN" --bench "${CRITERION_ARGS[@]+"${CRITERION_ARGS[@]}"}"; then
            EXIT_CODE=1
        fi
    fi
done

exit $EXIT_CODE

#!/usr/bin/env sh
# Build `t3` with Profile-Guided Optimization (PGO) on Rust 1.100.1+.
#
# Supports two modes:
#   1. Sample-based PGO (Rust 1.100 stabilized `-Cprofile-sample-use`):
#        ./scripts/build-pgo.sh sample /path/to/t3.afdo
#   2. Instrumented PGO (`-Cprofile-generate` / `-Cprofile-use`) driven by `t3-benchmarks`:
#        ./scripts/build-pgo.sh instrumented

set -eu

MODE="${1:-instrumented}"
PGO_DIR="${PGO_DIR:-target/pgo-data}"

case "${MODE}" in
  sample)
    PROF_FILE="${2:-}"
    if [ -z "${PROF_FILE}" ] || [ ! -f "${PROF_FILE}" ]; then
      echo "Usage: $0 sample <path/to/profile.afdo>" >&2
      echo "Generate a sample profile with Linux perf + llvm-profgen, then pass it here." >&2
      exit 2
    fi
    echo "==> Building release binary with Rust 1.100 sample-based PGO (-Cprofile-sample-use=${PROF_FILE})..."
    RUSTFLAGS="-Cprofile-sample-use=$(realpath "${PROF_FILE}")" \
      cargo build --release --bin t3
    ;;

  instrumented)
    rm -rf "${PGO_DIR}"
    mkdir -p "${PGO_DIR}"
    ABS_PGO_DIR="$(realpath "${PGO_DIR}")"

    echo "==> Step 1/3: Building instrumented t3-benchmarks..."
    RUSTFLAGS="-Cprofile-generate=${ABS_PGO_DIR}" \
      cargo build --release -p t3-benchmarks

    echo "==> Step 2/3: Running representative benchmark workload..."
    ./target/release/t3-benchmarks --iterations 5000 >/dev/null

    LLVM_PROFDATA="${LLVM_PROFDATA:-llvm-profdata}"
    if ! command -v "${LLVM_PROFDATA}" >/dev/null 2>&1; then
      SYSROOT="$(rustc --print sysroot)"
      HOST="$(rustc -vV | awk '/host:/ {print $2}')"
      CANDIDATE="${SYSROOT}/lib/rustlib/${HOST}/bin/llvm-profdata"
      if [ -x "${CANDIDATE}" ]; then
        LLVM_PROFDATA="${CANDIDATE}"
      else
        echo "Error: llvm-profdata not found. Install via: rustup component add llvm-tools" >&2
        exit 1
      fi
    fi

    "${LLVM_PROFDATA}" merge -o "${ABS_PGO_DIR}/merged.profdata" "${ABS_PGO_DIR}"/*.profraw

    echo "==> Step 3/3: Building PGO-optimized t3 release binary..."
    RUSTFLAGS="-Cprofile-use=${ABS_PGO_DIR}/merged.profdata" \
      cargo build --release --bin t3
    ;;

  *)
    echo "Unknown mode '${MODE}'. Expected 'sample' or 'instrumented'." >&2
    exit 2
    ;;
esac

echo "==> Built: $(ls -lh target/release/t3)"

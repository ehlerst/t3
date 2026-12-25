# AGENTS.md — Contributor & Coding Agent Guide for `t3` (Turbo 3)

## Overview

`t3` (**Turbo 3**) is a high-performance, Unix-native (`Linux`, `macOS`, `BSD`) parallel S3 CLI and drop-in `s5cmd` replacement written in pure Rust (Edition `2024`, MSRV pinned to `1.101.0` in `rust-toolchain.toml` and `Cargo.toml`).

## Workspace Layout

```text
Cargo.toml                     # Workspace manifest, shared deps, [workspace.lints.cargo], fat-LTO release profile
rust-toolchain.toml            # Pinned Rust 1.101.0 toolchain (rustfmt, clippy)
crates/
├── t3-telemetry/              # Lock-free atomic TelemetryStats, NDJSON OutputContext, indicatif progress bars
├── t3-storage/                # SlabAllocator (std::alloc::Allocator), BufferPool, PositionalReader (pread),
│                              # PreallocatedWriter (pwrite), ResumeTracker, DirCache, sanitize_relative_path
├── t3-s3-client/              # S3Client, cached SigV4Signer, zero-alloc XML parser/serializer, AWS auth chain
│                              # (Env, EKS IRSA, Pod Identity, EC2 IMDSv2, credential_process, ~/.aws profiles)
├── t3-core/                   # T3Engine, GlobFilter DFA, speculative prefix fan-out lister, sync engine,
│                              # tar-sync streaming compression (lz4/zstd/gzip), SQL Select, batch run parser
├── t3-cli/                    # `t3` binary entrypoint, clap s5cmd-compatible CLI parser, exit code mapping
└── t3-benchmarks/             # Microbenchmark & embedded-axum E2E transfer performance rating suite
scripts/
└── build-pgo.sh               # Rust 1.100 sample-based (-Cprofile-sample-use) & instrumented PGO build helper
Formula/t3.rb                  # Homebrew formula (also generated per release by .github/workflows/release.yml)
docs/                          # GitHub Pages site (index.html, install.sh, sitemap.xml)
```

## Toolchain & Rust 1.101.0 Conventions

- **Toolchain:** Rust `1.101.0`, Edition `2024`. Do not introduce nightly-only `#![feature(...)]` gates.
- **Per-Function Optimization (`#[optimize(speed|size)]`, Rust 1.101.0):**
  - Annotate hot data-plane paths (`SigV4Signer`, S3 XML parsers/serializers, `GlobFilter::matches`, `SelectQuery`, `SlabAllocator`, `BufferPool`, `PositionalReader`, `PreallocatedWriter`, `sanitize_relative_path`) with `#[optimize(speed)]`.
  - Annotate cold startup/CLI/auth/error/formatting paths (`t3-cli` main/completions, `ResolvedConfig::resolve`, IMDS/IRSA/profile loaders, `parse_s3_error`, stats/help output) with `#[optimize(size)]` to keep binary size and I-cache footprint lean without sacrificing hot-path throughput.
  - Apply `#[inline]` to hot `async fn`s (Rust 1.101.0 applies `#[inline]` to the generated `poll` method).
- **Reproducible Trimmed Release Builds (`trim-paths = "all"`, Rust 1.101.0):**
  - `[profile.release]` enables `lto = "fat"`, `codegen-units = 1`, `panic = "abort"`, `strip = true`, and `trim-paths = "all"` to strip embedded absolute paths and maximize cross-crate inlining.
- **Custom Slab Allocation (`std::alloc::Allocator`):**
  - `t3-storage::SlabAllocator` implements Rust 1.100+'s stabilized `std::alloc::Allocator` trait for `Vec<u8, SlabAllocator>` and `Box<T, SlabAllocator>`.
  - `BufferPool::acquire_uninit` + `PositionalReader::read_exact_at_into_vec` + `PooledBuffer::into_bytes` (`Bytes::from_owner`) provide zero-copy, zero-`memset` multipart part reads with automatic slab recycling and semaphore backpressure.
  - Keep `SlabAllocator::allocate` returning exact `layout.size()` slices so `deallocate(ptr, layout)` always matches the original `Global.allocate(layout)` call soundly.
- **RAII Rollback (`std::mem::DropGuard`):**
  - Prefer `std::mem::DropGuard::new` + `DropGuard::dismiss` for transactional cleanup of partial download files and background producer tasks (`S3Client::download_object_to_file`, `T3Engine::download_single_object`, `tar_upload_dir_to_s3`).
- **Workspace Cargo Lints:**
  - `[workspace.lints.cargo]` enforces `unused_dependencies = "warn"` and `unused_workspace_dependencies = "warn"` across all workspace crates via `[lints] workspace = true`. Keep dependencies lean and remove unused crates immediately.
- **Platform Scope:**
  - `t3-storage` enforces `#[cfg(not(unix))] compile_error!(...)`. Unix syscalls (`libc::pread`, `libc::mmap`, `libc::madvise`, `FileExt::write_all_at`) are intentional; document `// Safety:` invariants on every `unsafe` block.

## Build, Lint, Test & Benchmark Commands

Run all checks before committing or releasing (CI runs with `RUSTFLAGS="-D warnings"`):

```bash
# Formatting check
cargo fmt --all -- --check

# Clippy (strict, matches CI)
RUSTFLAGS="-D warnings" cargo clippy --workspace --all-targets --all-features

# Unit, E2E, strict S3 conformance, and bench smoke tests
cargo test --workspace --all-targets --all-features --verbose

# Release binary build (fat LTO, codegen-units=1, panic=abort, strip=true)
cargo build --release --bin t3

# Criterion microbenchmarks (t3-core)
cargo bench -p t3-core

# Performance rating suite (microbenchmarks + embedded S3 E2E transfers)
cargo run --release -p t3-benchmarks -- --iterations 5000

# Optional PGO build (Rust 1.100 -Cprofile-sample-use or instrumented PGO)
./scripts/build-pgo.sh instrumented
./scripts/build-pgo.sh sample /path/to/t3.afdo
```

## Critical Correctness & S3 Conformance Invariants

Never regress these behaviors (covered by `crates/t3-core/tests/strict_s3_conformance.rs` and `e2e_s3_tests.rs`):

1. **Explicit `Content-Length` on `PUT`/`POST`:** Always send explicit `Content-Length` (including `Content-Length: 0` for empty bodies) so strict S3 servers do not reject requests with HTTP `411 MissingContentLength`.
2. **Redirect Re-Signing (`301`/`302`/`307`/`308`):** Follow up to 5 redirects while updating `x-amz-bucket-region` and re-signing the request for the redirected host/region.
3. **Path Traversal Protection:** Every S3 key or tar archive entry mapped to a local path MUST pass through `t3_storage::sanitize_relative_path` / `safe_join` to block `..`, root escapes, and prefix injection.
4. **Filter Precedence:** `--exclude` always takes precedence over `--include`, including during `sync --delete`.
5. **Stable Exit Codes (`T3ExitCode`):** `0` = Success, `1` = General error, `2` = Usage error, `3` = Not found (`404`), `4` = Precondition failed (`412`/`409` CAS conflicts).
6. **Stream Cleanliness:** When `stdout` carries binary/object output (`cat`, `cp s3://... -`), never leak logs or `--json-stats` into `stdout` (emit stats to `stderr` instead).
7. **Retry Policy:** Never retry hard `4xx` errors (`400`, `403`, `404`, `405`, `409`, `411`, `412`, `416`) except explicit throttling/timeout S3 error codes.

## Release Checklist

1. Bump version in `[workspace.package]` and internal `[workspace.dependencies]` in `Cargo.toml`.
2. Update `CHANGELOG.md`, `Formula/t3.rb`, `README.md`, `llms.txt`, and `docs/index.html`.
3. Update `Cargo.lock` by running `cargo test --workspace --all-targets --all-features` and verify `cargo fmt --all -- --check` + `RUSTFLAGS="-D warnings" cargo clippy --workspace --all-targets --all-features`.
4. Commit all changes on `main`, create an annotated tag `vX.Y.Z`, and push commit + tag to `origin`.
   - Pushing tag `v*` triggers `.github/workflows/release.yml`, which runs tests, cross-compiles static musl Linux (`amd64`/`arm64`) and macOS (`amd64`/`arm64`) binaries, publishes the GitHub Release + `SHA256SUMS.txt` + `t3.rb`, and publishes crates to `crates.io` in dependency order (`t3-telemetry` → `t3-storage` → `t3-s3-client` → `t3-core` → `t3-cli`).

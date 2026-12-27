# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [0.5.1] - 2026-12-27

### Changed
- **Dependency & CI Upgrades (`#12`–`#17`):**
  - Upgraded `tokio` `1.54.2 → 1.55.1` (`#17`), `parking_lot` `0.12.5 → 0.13.0` (`#16`), `quick-xml` `0.42.0 → 0.43.0` (`#15`), `base64` `0.22.1 → 0.23.1` (`#14`), and `indicatif` `0.17.11 → 0.18.6` (`#13`).
  - Updated SHA-pinned `softprops/action-gh-release` to `v3.1.0` (`#12`).

## [0.5.0] - 2026-12-25

### Changed
- **Rust 1.101.0 Toolchain & GitHub Actions (`#9`, `#10`):** Upgraded `rust-toolchain.toml`, `Cargo.toml` MSRV, `AGENTS.md`, and all GitHub Actions workflows to Rust `1.101.0`.
- **Rust 1.101.0 Per-Function Optimizations & Trimmed Release Builds (`#11`):**
  - Enabled Cargo 1.101.0 `trim-paths = "all"` (RFC 3127) in `[profile.release]` to strip embedded host paths for smaller, reproducible release binaries.
  - Annotated hot data-plane functions (`SigV4Signer`, S3 XML parsers/serializers, `SlabAllocator`, `BufferPool`, `PositionalReader`, `PreallocatedWriter`, `GlobFilter::matches`, `SelectQuery`, `TelemetryStats`) with `#[optimize(speed)]` and hot async data-plane entrypoints (`S3Client::execute_raw`, `BufferPool::{acquire, acquire_uninit}`) with `#[inline]`.
  - Annotated cold CLI/startup/auth/error/formatting paths with `#[optimize(size)]` and added a stack-allocated `[(&str, &str); 12]` header sort fast path in `SigV4Signer::sign_request`.

## [0.4.1] - 2026-12-24

### Changed
- **Dependency Upgrades (PRs #3–#8):**
  - Upgraded RustCrypto suite together to `digest 0.11`: `hmac` `0.12.1 → 0.13.0` (`#8`), `sha2` `0.10.9 → 0.11.3` (`#5`), and `md-5` `0.10.6 → 0.11.0` (`#3`), importing `hmac::KeyInit` and updating `strict_s3_conformance` MD5 hex formatting.
  - Upgraded `quick-xml` `0.37.5 → 0.42.0` (`#7`), updating XML parsers to zero-copy `&str` local names and `Event::GeneralRef` entity decoding while preserving whitespace around XML entities in S3 keys.
  - Upgraded `walkdir` `2.5.1 → 3.1.1` (`#6`) and `zstd` `0.13.6 → 0.14.6` (`#4`).

## [0.4.0] - 2026-12-24

### Added
- **Rust 1.100.1 Custom `SlabAllocator` (`std::alloc::Allocator`):** Implemented `t3_storage::SlabAllocator` using Rust 1.100's stabilized `std::alloc::Allocator` API, backing `BufferPool` (`Vec<u8, SlabAllocator>`) and zero-copy `PooledBuffer::into_bytes` (`Bytes::from_owner`) with automatic slab recycling and semaphore backpressure.
- **Zero-`memset` `pread` Path:** Added `PositionalReader::read_exact_at_into_vec` reading directly into uninitialized `Vec<u8, A>` spare capacity via `libc::pread`, wired into multipart uploads (`upload_single_file`), `pipe`, and `tar-sync` (`ChannelChunkWriter`).
- **Rust 1.100.1 `std::mem::DropGuard` Transactional Cleanup:** Added RAII rollback guards in `S3Client::download_object_to_file`, non-resumable multipart `T3Engine::download_single_object`, and `tar_upload_dir_to_s3` so failed/aborted downloads never leave partial files on disk and failed tar uploads abort their producer task immediately.
- **Rust 1.100.1 Cargo Lints (`[workspace.lints.cargo]`):** Enabled `unused_dependencies = "warn"` and `unused_workspace_dependencies = "warn"` across all workspace crates.
- **Rust 1.100.1 Sample-Based & Instrumented PGO Script:** Added `scripts/build-pgo.sh` supporting Rust 1.100's stabilized `-Cprofile-sample-use` and instrumented PGO builds.
- **Contributor & Coding Agent Guide:** Added `AGENTS.md` documenting workspace architecture, Rust 1.100.1 conventions, verification commands, S3 conformance invariants, and release process.

### Changed
- **Zero-Allocation Hot Paths (`t3-s3-client`, `t3-core`, `t3-storage`):**
  - Eliminated per-tag `String` allocations in S3 XML parsers (`parse_list_objects`, `parse_list_buckets`, `parse_list_object_versions`, `parse_delete_objects_result`) and added a fast ISO-8601 UTC timestamp parser (**+62% XML parsing throughput**).
  - Eliminated intermediate `canonical_request`, `string_to_sign`, date, and header-value heap allocations in `SigV4Signer::sign_request` and `presign_url` (**+31–35% signing throughput**).
  - Pre-parsed `SelectQuery` comparison operators and numeric predicates once in `SelectQuery::parse`, with zero-copy UTF-8 fast path.
  - Added single-pass fast paths in `sanitize_relative_path`, `split_wildcard`, and `GlobFilter::matches`.
- **Leaner Dependency Graph & Fat LTO Release Profile:** Removed unused dependencies (`http-body-util`, `hyper`, `uuid`, `futures`, `tracing`, `tracing-subscriber`, and redundant per-crate deps) and switched `[profile.release]` to `lto = "fat"` (**12% smaller release binary**: `8.2 MiB → 7.2 MiB`).

## [0.3.0] - 2026-12-19

### Added
- Pinned Rust toolchain to `1.100.1` (`rust-toolchain.toml`, `Cargo.toml` `rust-version`, and GitHub Actions workflows).
- Pinned all GitHub Actions across `.github/workflows/` to immutable 40-character commit SHAs and added `.github/dependabot.yml`.
- Added `CHANGELOG.md` and workspace crates.io metadata inheritance across all crates.

### Changed
- **MSRV & Edition:** Updated workspace to Rust `1.100.1`, Edition `2024`, and updated `Cargo.lock` dependencies.

## [0.2.0] - 2026-11-22

### Added
- `tar-sync` streaming archive sync (`lz4`, `zstd`, `gzip`).
- Adaptive multipart part sizing, resumable downloads, `exists` command/exit codes, CAS conditional writes, `--json-stats`, and age pruning.
- Strict S3 conformance test suite (`Content-Length` / HTTP 411 enforcement across PUT and POST handlers).
- One-line installer (`install.sh`), Homebrew formula generation (`t3.rb`), and GitHub Pages `v0.2.0` documentation.

## [0.1.3] - 2026-11-22

### Fixed
- Always send explicit `Content-Length` header on `PUT`/`POST` requests and re-sign S3 `301`/`307` redirects.

## [0.1.2] - 2026-11-13

### Added
- GitHub Pages documentation site (`docs/`).
- EC2 IMDSv2 and `credential_process` AWS authentication support.

## [0.1.1] - 2026-11-08

### Added
- AWS EKS IRSA (`AssumeRoleWithWebIdentity`), Pod Identity, and standard AWS credential chain support.

## [0.1.0] - 2026-11-08

### Added
- Initial release of `t3` (Turbo 3) S3 CLI and parallel sync engine with `x86_64` and `aarch64` Linux/macOS release binaries.

[Unreleased]: https://github.com/ehlerst/t3/compare/v0.5.1...HEAD
[0.5.1]: https://github.com/ehlerst/t3/compare/v0.5.0...v0.5.1
[0.5.0]: https://github.com/ehlerst/t3/compare/v0.4.1...v0.5.0
[0.4.1]: https://github.com/ehlerst/t3/compare/v0.4.0...v0.4.1
[0.4.0]: https://github.com/ehlerst/t3/compare/v0.3.0...v0.4.0
[0.3.0]: https://github.com/ehlerst/t3/compare/v0.2.0...v0.3.0
[0.2.0]: https://github.com/ehlerst/t3/compare/v0.1.3...v0.2.0
[0.1.3]: https://github.com/ehlerst/t3/compare/v0.1.2...v0.1.3
[0.1.2]: https://github.com/ehlerst/t3/compare/v0.1.1...v0.1.2
[0.1.1]: https://github.com/ehlerst/t3/compare/v0.1.0...v0.1.1
[0.1.0]: https://github.com/ehlerst/t3/releases/tag/v0.1.0

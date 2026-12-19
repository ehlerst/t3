# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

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

[Unreleased]: https://github.com/ehlerst/t3/compare/v0.3.0...HEAD
[0.3.0]: https://github.com/ehlerst/t3/compare/v0.2.0...v0.3.0
[0.2.0]: https://github.com/ehlerst/t3/compare/v0.1.3...v0.2.0
[0.1.3]: https://github.com/ehlerst/t3/compare/v0.1.2...v0.1.3
[0.1.2]: https://github.com/ehlerst/t3/compare/v0.1.1...v0.1.2
[0.1.1]: https://github.com/ehlerst/t3/compare/v0.1.0...v0.1.1
[0.1.0]: https://github.com/ehlerst/t3/releases/tag/v0.1.0

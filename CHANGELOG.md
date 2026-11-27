# Changelog

All notable changes to **AirMQ** will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Added
- Open-source repository governance and community documentation (`CONTRIBUTING.md`, `SECURITY.md`, `CODE_OF_CONDUCT.md`, `NOTICE`, GitHub issue/PR templates).
- GitHub Actions CI workflow (`.github/workflows/ci.yml`) running `go vet`, `go test`, race detector (`-race`), and multi-OS/multi-arch `CGO_ENABLED=0` builds.
- Multi-stage `Dockerfile` (`golang:1.26-alpine` -> `gcr.io/distroless/static:nonroot`), `.dockerignore`, `Makefile`, and `.goreleaser.yaml` release automation.
- Linux/macOS dynamic cluster discovery parity script (`scripts/test_cluster_discovery.sh`).

### Changed
- Hardened `.gitignore` to exclude certificates, keys, environment files, profiling outputs, and build distribution directories.
- Hardened `scripts/sys_tune.sh` for RHEL/Rocky/Alma compatibility and non-systemd container environments.
- Updated `scripts/bench_comparison.ps1` to detect the host CPU dynamically instead of using a hardcoded CPU model.
- Updated `scripts/README.md` to cover all 7 benchmark scenarios and document explicit `CGO_ENABLED=0 go build` steps.

### Fixed
- Resolved core broker protocol, session, store, hook, HTTP auth, trie, limiter, and metrics concurrency/edge-case bugs.
- Resolved streaming pipeline wire protocol races, per-bridge disk spooling isolation, crash recovery, and security issues.

## [1.0.0] - 2026-04-01

### Added
- Initial open-source release of **AirMQ**, a pure Go (`CGO_ENABLED=0`) headless MQTT broker and embeddable `core` engine.
- Full MQTT 3.1.1 and MQTT 5.0 protocol support including QoS 0/1/2, LWT with `WillDelayInterval`, shared subscriptions (`$share`), topic aliases, enhanced auth (`AUTH`), and cross-version interoperability.
- Multi-transport listeners powered by `gnet/v2` (TCP, TLS/mTLS, WebSocket, and RFC 9000 MQTT over QUIC).
- Lock-free ART + COW topic router (`pkg/trie`) and O(1) bitmap PacketID allocator.
- Pluggable storage backends: Memory, Pebble LSM-Tree, and BadgerDB.
- P2P cluster mesh (`pkg/cluster`) with dynamic peer discovery and optional HMAC-SHA256 secret authentication.
- Pure Go streaming pipeline (`pkg/pipeline`) with Kafka, Redpanda, and NATS wire sinks, rule engine, circuit breaker, and segmented disk spooling.
- Prometheus `/metrics` endpoint, token-bucket rate limiter, and HTTP auth webhook plugin.

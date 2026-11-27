# Contributing to AirMQ

Thank you for your interest in contributing to **AirMQ**! We welcome bug reports, performance improvements, protocol compliance fixes, documentation updates, and pull requests.

## Development Setup

### Prerequisites

- **Go 1.26+** (AirMQ targets pure Go with `CGO_ENABLED=0` static builds)
- **Git**
- Optional: Docker, Make, `golangci-lint`, `goreleaser`

### Pure Go (`CGO_ENABLED=0`) Requirement

AirMQ is designed as a zero-CGO, single-binary headless MQTT broker and embeddable Go core. All production builds and standard checks must succeed with `CGO_ENABLED=0`:

```bash
# Linux / macOS
export CGO_ENABLED=0
go build -trimpath -o /tmp/airmq ./cmd/broker

# Windows PowerShell
$env:CGO_ENABLED = "0"
go build -trimpath -o $env:TEMP\airmq.exe ./cmd/broker
```

## Running Tests & Verification

Before opening a pull request, verify that all checks pass cleanly:

```bash
# 1. Static analysis
CGO_ENABLED=0 go vet ./...

# 2. Full unit & integration test suite
CGO_ENABLED=0 go test -count=1 ./...

# 3. Race detector (requires CGO_ENABLED=1 and a C toolchain)
CGO_ENABLED=1 go test -race -count=1 -timeout=300s ./...
```

You can also run the unified test suite scripts:

- **Linux / macOS**:
  ```bash
  ./scripts/run_all_tests.sh -skip-bench   # Fast regression suite
  ./scripts/run_all_tests.sh              # Full suite including benchmarks
  ```
- **Windows PowerShell**:
  ```powershell
  .\scripts\run_all_tests.ps1 -SkipBench  # Fast regression suite
  .\scripts\run_all_tests.ps1             # Full suite including benchmarks
  ```

## Code Quality & Hygiene Standards

Please adhere to the repository's engineering guidelines (see [AGENTS.md](AGENTS.md)):

1. **Zero-Allocation Hot Paths**: Keep message publish, topic tree evaluation (`pkg/trie`), and rule matching (`pkg/pipeline`) lock-free (`atomic.Pointer`) and free of unnecessary heap allocations (`sync.Pool` reuse).
2. **Clean Refactoring**: When replacing or removing functionality, remove obsolete methods, structs, imports, and dead code in the same PR. Do not leave large commented-out code blocks.
3. **No Runtime or Build Artifacts**: Never commit binaries (`*.exe`, `broker`, `bench`), spool/storage directories (`data/`, `pebble_data/`, `badger_data/`, `pipeline_spool/`), certificates (`certs/`, `*.pem`, `*.key`), or profiling dumps (`*.pprof`).
4. **Documentation Sync**: Update `README.md`, `docs/`, and inline doc comments when public APIs, CLI flags, or behavior change.
5. **Cross-Platform Compatibility**: Ensure paths, file locking, and scripts remain portable across Linux, macOS, and Windows.

## Pull Request Process

1. Fork the repository and create a feature or fix branch from `main`.
2. Keep pull requests focused on a single logical change.
3. Follow [Conventional Commits](https://www.conventionalcommits.org/) for commit messages (e.g. `feat(protocol): ...`, `fix(cluster): ...`, `chore(oss): ...`).
4. Add unit or integration tests covering new behavior or bug fixes.
5. Verify `CGO_ENABLED=0 go vet ./...`, `CGO_ENABLED=0 go test -count=1 ./...`, and `CGO_ENABLED=1 go test -race -count=1 -timeout=300s ./...` pass.
6. Fill out the pull request template completely, including test evidence.

## Community Guidelines

Please review and follow our [Code of Conduct](CODE_OF_CONDUCT.md) in all project interactions. For security issues, follow [SECURITY.md](SECURITY.md) instead of opening a public issue.

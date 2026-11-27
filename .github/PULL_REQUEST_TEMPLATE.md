## Summary
Provide a concise summary of the changes and link any related issue(s).

Fixes #

## Type of Change
- [ ] Bug fix (non-breaking change fixing an issue)
- [ ] New feature (non-breaking change adding functionality)
- [ ] Performance / concurrency improvement
- [ ] Documentation / tooling / CI update
- [ ] Breaking change (explain migration impact below)

## Verification Checklist
- [ ] `CGO_ENABLED=0 go vet ./...` passes
- [ ] `CGO_ENABLED=0 go test -count=1 ./...` passes
- [ ] `CGO_ENABLED=1 go test -race -count=1 -timeout=300s ./...` passes
- [ ] `CGO_ENABLED=0 go build -trimpath ./cmd/broker` succeeds without leaving untracked artifacts
- [ ] Documentation (`README.md`, `docs/`, comments) updated if behavior or flags changed
- [ ] Obsolete/dead code and temporary files cleaned up

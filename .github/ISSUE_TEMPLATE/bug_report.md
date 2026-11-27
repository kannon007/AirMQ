---
name: Bug report
about: Create a report to help us improve AirMQ
title: "[Bug]: "
labels: bug
assignees: ""
---

## Describe the bug
A clear and concise description of what the bug is.

## To Reproduce
Steps to reproduce the behavior:
1. Broker flags / configuration used (e.g. `-store=pebble`, `-tls-addr`, `-cluster-node`, `-pipeline-enable`)
2. Client protocol version & QoS (e.g. MQTT 3.1.1 / 5.0, QoS 0/1/2, transport: TCP / TLS / WS / QUIC)
3. Exact steps or minimal Go test / script to reproduce
4. Observed error or log output

## Expected behavior
A clear and concise description of what you expected to happen.

## Environment
- **AirMQ Version / Commit**: (e.g. `git rev-parse --short HEAD`)
- **Go Version**: (e.g. `go version`)
- **OS & Architecture**: (e.g. Ubuntu 24.04 amd64, Windows 11 amd64)
- **CGO_ENABLED**: `0` / `1`

## Additional context
Add any other context, metrics, or packet traces about the problem here (redact any secrets or private keys).

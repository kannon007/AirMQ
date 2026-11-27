# Security Policy

## Supported Versions

Security updates are provided for the latest release branch of AirMQ:

| Version | Supported          |
| ------- | ------------------ |
| 1.x     | :white_check_mark: |
| < 1.0   | :x:                |

## Reporting a Vulnerability

**Please do not report security vulnerabilities through public GitHub issues, pull requests, or discussions.**

If you discover a security vulnerability in AirMQ, please report it privately using **GitHub Security Advisories**:

- Report privately at: <https://github.com/kannon007/AirMQ/security/advisories/new>

Please include as much of the following information as possible to help us reproduce and resolve the issue quickly:

- Vulnerability type and affected package/component (e.g. `pkg/protocol`, `pkg/server`, `pkg/cluster`, `pkg/pipeline`, `pkg/plugin/auth_http`)
- Affected version or commit SHA
- Step-by-step reproduction instructions or proof-of-concept
- Potential impact and any suggested mitigation

### Disclosure Process

1. **Acknowledgment**: We aim to acknowledge receipt of your report within **48 hours**.
2. **Assessment & Fix**: Maintainers will validate the vulnerability, determine affected versions, and prepare a patch privately.
3. **Coordinated Disclosure**: Once a fix is released, we will publish a GitHub Security Advisory crediting the reporter (unless anonymity is requested).

## Security Model & Hardening Notes

When deploying AirMQ in production or multi-tenant environments, keep the following controls in mind:

- **Transport Security (TLS / mTLS / QUIC)**: Always enable `-tls-addr` with valid `-tls-cert` and `-tls-key` (TLS 1.2+ for TCP/TLS, TLS 1.3 for QUIC) on untrusted networks. Enable `-tls-verify-client` with `-tls-ca` for mutual TLS (mTLS) device authentication.
- **Authentication & ACL**: AirMQ does not enforce client authentication unless an auth hook is configured (for example `-auth-url` for HTTP auth/ACL webhooks or a custom `pkg/hook` implementation). Never expose an unauthenticated listener to the public internet.
- **Cluster Mesh Security**: Enable `-cluster-secret` for HMAC-SHA256 peer handshake authentication across cluster nodes, and run cluster RPC traffic (`-cluster-listen`) on a private VPC/VLAN or encrypted tunnel.
- **Resource & DoS Protection**: Configure `-rate-limit-conn` and `-rate-limit-pub` to protect against connection storms and publish floods, and keep `-pipeline-spool-max-gb` bounded to prevent disk exhaustion.
- **Credentials & Secrets**: Never commit private keys (`*.key`, `*.pem`), certificates (`certs/`), or `.env` files to version control.

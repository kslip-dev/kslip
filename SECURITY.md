# Security policy

## Reporting a vulnerability

Report a suspected vulnerability privately through
[GitHub Private Vulnerability Reporting](https://github.com/kslip-dev/kslip/security/advisories/new)
(or open the repository's **Security** tab and choose **Report a vulnerability**).
Do not open a public issue, pull request, or discussion for a security report.

Include as much of the following as you can:

- the affected component and version or commit;
- how to reproduce the problem;
- the impact an attacker can achieve;
- any fix or mitigation you know of.

## Response and disclosure process

A maintainer acknowledges each private report within five business days. The
maintainers confirm the issue, coordinate a fix and disclosure date with the
reporter, and publish a CVE and advisory through
[GitHub Security Advisories](https://github.com/kslip-dev/kslip/security/advisories)
when the patched release ships. Reporters receive credit in the advisory unless
they ask not to be named.

## Supported versions

Security fixes land on the `main` branch and ship in releases cut from `main`.
See [RELEASES.md](RELEASES.md) for the versioning policy and Cosign signature
verification instructions, and
[security-insights.yml](https://github.com/kslip-dev/kslip/blob/main/security-insights.yml)
for machine-readable security metadata.

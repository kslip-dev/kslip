# Releases

This document describes how kslip versions releases, publishes artifacts, and
verifies them.

## Versioning

kslip follows [Semantic Versioning](https://semver.org/): `vMAJOR.MINOR.PATCH`.

- While the major version is `0` (`v0.y.z`), minor releases may include breaking
  API or behavioral changes, called out in [CHANGELOG.md](CHANGELOG.md) and the
  GitHub Release notes.
- API resources under `kslip.dev/v1alpha1` follow the Kubernetes API versioning
  conventions for alpha APIs: fields and semantics can change between minor
  releases.

## Compatibility

| Dependency | Supported versions |
|---|---|
| Kubernetes | 1.32 and newer (requires stable CRD selectable fields) |
| kagent | `api.kagent.dev/v1alpha3` and `kagent.api.v1` Session API on Agent Substrate, pinned in `go.mod` |

## Release artifacts

Tagging a commit as `vMAJOR.MINOR.PATCH` triggers the automated
[release workflow](.github/workflows/release.yaml), which publishes:

- Multi-architecture controller images (`linux/amd64`, `linux/arm64`) at
  `ghcr.io/kslip-dev/kslip:vX.Y.Z`
- The Helm chart at `oci://ghcr.io/kslip-dev/charts/kslip` with version `X.Y.Z`
- A rendered `install.yaml` manifest on the GitHub Release
- An SPDX Software Bill of Materials (`kslip-vX.Y.Z.spdx.json`)
- SHA-256 checksums (`checksums.txt`)
- Keyless [Sigstore Cosign](https://docs.sigstore.dev/) signatures and GitHub
  SLSA build provenance attestations

## Verify release artifacts

Verify a controller image or Helm chart with Cosign:

```sh
cosign verify \
  --certificate-identity-regexp='^https://github\.com/kslip-dev/kslip/\.github/workflows/release\.yaml@refs/tags/v' \
  --certificate-oidc-issuer='https://token.actions.githubusercontent.com' \
  ghcr.io/kslip-dev/kslip:vX.Y.Z
```

Verify a GitHub Release asset with its Cosign bundle:

```sh
cosign verify-blob \
  --bundle checksums.txt.sigstore.json \
  --certificate-identity-regexp='^https://github\.com/kslip-dev/kslip/\.github/workflows/release\.yaml@refs/tags/v' \
  --certificate-oidc-issuer='https://token.actions.githubusercontent.com' \
  checksums.txt

sha256sum --check checksums.txt
```

## Support

Security fixes and bug fixes land on `main` and ship in the release cut from
`main`. See [SECURITY.md](SECURITY.md) for vulnerability reporting.

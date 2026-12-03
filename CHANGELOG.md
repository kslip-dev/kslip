# Changelog

All notable changes to kslip are documented in this file.

The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [0.2.0] - 2026-12-02

### Added

- Optional verifier Pod isolation (`controller.verifierRuntimeClassName`,
  `kslip.dev/component: verifier` Pod label) and authenticated private Git
  candidate delivery via a digest-pinned `fetch-source` init container with a
  Pod-bound `kslip-source` ServiceAccount token (`controller.verifierSource.*`)
- Optional HTTPS callback origin support (`controller.callback.url`) that binds
  the HTTP callback receiver to loopback (`127.0.0.1:8080`) for a same-Pod TLS
  proxy and omits the plaintext callback Service and NetworkPolicy ingress rule
- 5-minute runnable Quickstart guide (`docs/quickstart.md`) and schema-validated
  manifests under `examples/quickstart/`
- Go native fuzz targets for `pathset` glob intersection (`FuzzParseAndIntersects`)
  and verifier configuration/escaping (`FuzzVerifierPodOptionsValidate`,
  `FuzzValidateVerifiersAndEscapeJobEnv`)
- Helm chart metadata for Artifact Hub (`icon: https://kslip.dev/favicon.svg`,
  `home: https://kslip.dev`, `artifacthub.io/category`, `artifacthub.io/operator`)
- Automated documentation sync trigger for `kslip-dev/kslip.dev`

### Changed

- Updated `k8s.io/*` (`0.37.3`), `sigs.k8s.io/controller-runtime` (`0.25.3`),
  `go.ate.dev/substrate` (`1.0.1`), and `github.com/a2aproject/a2a-go/v2` (`2.9.0`)
- Pinned `golang:1.27` by SHA-256 digest in `config/samples/pubsub-verifier/Dockerfile`
- Linked GitHub Private Vulnerability Reporting, GitHub Security Advisories, and
  `security-insights.yml` directly in `SECURITY.md`
- Refreshed `README.md` with adaptive light/dark branding, status badges, and
  Helm quickstart

## [0.1.0] - 2026-12-02

### Added

- Kubernetes control plane (`kslip-controller`) for teams of AI agents on kagent
  and Agent Substrate under the `kslip.dev/v1alpha1` API group:
  - `AgentClaim` and `AgentSet` for durable agent seats and seat groups
  - `Assignment` for seat dispatch with polling and optional signed kagent callbacks
  - `PathLease` for ordered and exclusive claims on repository paths and hierarchical scopes
  - `Change` for planner/builder Git change orchestration
  - `Verifier` for cluster-scoped, digest-pinned verification Job images
  - `WorkflowRun`, `WorkflowBacklog`, `WorkflowSchedule`, and `WorkflowDispatch` for
    structured multi-agent graphs, recipe queues, recurring loops, and fan-out
- Helm chart (`charts/kslip`) with hardened Pod security defaults, authenticated
  HTTPS Prometheus metrics, optional `ServiceMonitor`, `PodDisruptionBudget`,
  and `NetworkPolicy`, and JSON Schema validation (`values.schema.json`)
- Automated verification, CodeQL, OpenSSF Scorecard, `govulncheck`, dependency
  license checks, and signed OCI/Helm release workflows

[Unreleased]: https://github.com/kslip-dev/kslip/compare/v0.2.0...HEAD
[0.2.0]: https://github.com/kslip-dev/kslip/compare/v0.1.0...v0.2.0
[0.1.0]: https://github.com/kslip-dev/kslip/releases/tag/v0.1.0

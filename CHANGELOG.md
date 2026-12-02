# Changelog

All notable changes to kslip are documented in this file.

The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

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

[Unreleased]: https://github.com/kslip-dev/kslip/compare/v0.1.0...HEAD
[0.1.0]: https://github.com/kslip-dev/kslip/releases/tag/v0.1.0

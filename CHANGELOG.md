# Changelog

All notable changes to kslip are documented in this file.

The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [0.3.1] - 2026-12-03

### Fixed

- Fixed a `v0.3.0` regression where `seat.Reconciler` compared `WorkflowRun`
  `repositoryLease` holders against the lease name instead of the formatted
  `PathLease.spec.holder` value (`WorkflowRun/<name>/<uid>/repo`), causing every
  `WorkflowRun` with `spec.repositoryLease` to fail on dispatch with
  `WorkflowStopped`
- Shared `FormatLeaseHolder` and `LeaseHolderMatches` helpers in `api/v1alpha1`
  across `change`, `workflow`, and `seat` reconcilers, preserving
  rolling-upgrade compatibility with legacy name-only holders when the persisted
  lease UID matches
- Extended `seat.Reconciler` pre-dispatch lease verification to cover
  `WorkflowRun.spec.lease` scope leases in addition to `spec.repositoryLease`

## [0.3.0] - 2026-12-03

### Added

- OpenTelemetry controller instrumentation across all controllers and kagent
  Session RPCs, cache-backed CRD inventory gauges, unified Prometheus `/metrics`
  exposure, optional zero-duplication OTLP push export (`controller.telemetry.*`
  / `OTEL_*`), and full metrics catalog documentation (`docs/observability.md`)
- Landless repository-backed workflow recipes, per-item `WorkflowLeaseOverride`
  (`item.lease`), and dynamic `WorkflowDispatch` lease fields (`readsField`,
  `writesField`, `modeField`)
- Bounded transient infrastructure retries (`transientRetries`,
  `transientBackoffSeconds`) on `WorkflowBacklogItem` and `WorkflowDispatchSpec`,
  plus `startedAt`/`finishedAt` timestamps on `WorkflowRun`, `WorkflowStep`,
  `WorkflowVerificationAttempt`, `WorkflowBacklog`, and `WorkflowBacklogAttempt`
- Standard ownership and lineage labels (`kslip.dev/owner-kind`,
  `kslip.dev/owner-name`, `kslip.dev/backlog-name`, `kslip.dev/schedule-name`,
  `kslip.dev/dispatch-name`), `WorkflowDispatch.spec.source.backlogName`, and a
  self-loop guard skipping source runs carrying the dispatch's own label
- Readable controller-managed `PathLease.spec.holder` values
  (`<Kind>/<name>/<uid>/<suffix>`) with ownership labels and bounded
  `PathLease.status.conflicts[]` reporting conflicting lease name, holder, kind
  (`WriteWrite`, `WriteRead`, `ReadWrite`), and first overlapping path or scope
- `AgentSet.status.currentReplicas`, per-group `status.claims[].current`, and a
  `Current` kubectl printcolumn tracking seats pinned to each Agent's latest
  successful revision
- `WorkflowBacklog` status parity (`status.observedGeneration`, `Ready` status
  condition, per-attempt `retryKind`, and per-item `repairAttemptsUsed`,
  `targetAdvancedRetriesUsed`, and `transientRetriesUsed` counters)
- `Verifier.spec.params[]` declarations with default application and required
  parameter validation during verification job construction
- On-demand `WorkflowSchedule` runs via `spec.triggerNonce` and
  `status.lastHandledTriggerNonce`, plus explicit `spec.carryForwardStep`
  selection and carry-forward size/drop diagnostics (`outputBytes`,
  `outputDropped`, `CarryForwardDropped` / `CarryForwardStepMissing` events)
- `WorkflowDispatch` paused-backlog tracking (`status.pausedBacklogs`),
  truncation reporting (`status.lastSourceRun.truncated`, `ItemsTruncated`
  event, `max_items_exceeded` telemetry), `AgentSetUnbound` warning events, and
  routing fallback annotations (`kslip.dev/requested-agentset`,
  `kslip.dev/dispatch-fallback`)
- Structured Git path enforcement diagnostics: `outsidePaths` on `Change` tasks
  and `WorkflowRun` steps (`OutsideLease`), and `conflictingPaths` with live
  target SHA on disjoint-rebase `TargetAdvanced` failures
- CRD `selectableFields` markers across `PathLease`, `Change`, `WorkflowRun`,
  `WorkflowBacklog`, `WorkflowSchedule`, and `WorkflowDispatch`
- Composable example suites (`examples/software-factory/`,
  `examples/github-pr-review/` with `pr-gate-verifier`,
  `examples/planning-fanout/`, `examples/sre-rollout/`) and architecture/operator
  guides (`docs/guides/software-factory.md`, `docs/guides/controllers.md`)

### Changed

- Replaced the 8,192-character rendered recipe instruction limit with the 48 KiB
  assignment prompt ceiling (64 KiB workflow prompt ceiling) and automatic
  retry/carry-forward context compaction
- Enforced TLS 1.2 minimum and minimum key lengths (RSA >= 2048, ECDSA >= 224,
  or Ed25519) for `--metrics-cert-dir` certificates at startup and reload
- Added Artifact Hub badge to `README.md` and `charts/kslip/README.md`, and
  updated `.github/FUNDING.yml`

### Fixed

- Hardened pathset/CRD validation against `.` and `..` segments, `gitlimit`
  double-release, per-resource Git credential/config isolation, `ExpectedBase`
  validation, `AlreadyLanded` idempotency, and `ChangeStopping` /
  `WorkflowRunStopping` cleanup recovery
- Prevented `AgentSet` SSA hijack of foreign `AgentClaim`s, fixed `AgentClaim`
  `SessionCreating` UID verification and replacement requeues, hardened kagent
  callback receiver auth/JWKS cooldown, and prevented invalid UTF-8 truncation
  panics
- Added missing `workflowschedules/finalizers` and `workflowdispatches/finalizers`
  RBAC rules, fixed `WorkflowBacklog` `DeadlineExceeded` busy-looping and
  `TargetAdvanced` base-commit resets, preserved deduplication keys and excluded
  `Paused` backlogs from `WorkflowDispatch` history pruning, and prevented
  50-run rollover storms
- Fixed Helm metrics Service name 63-char truncation, external HTTPS callback
  URL notes, OTLP HTTP `/v1/metrics` path and flag precedence, and
  `pr-gate-verifier` pagination and dismissed-review handling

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

[Unreleased]: https://github.com/kslip-dev/kslip/compare/v0.3.1...HEAD
[0.3.1]: https://github.com/kslip-dev/kslip/compare/v0.3.0...v0.3.1
[0.3.0]: https://github.com/kslip-dev/kslip/compare/v0.2.0...v0.3.0
[0.2.0]: https://github.com/kslip-dev/kslip/compare/v0.1.0...v0.2.0
[0.1.0]: https://github.com/kslip-dev/kslip/releases/tag/v0.1.0

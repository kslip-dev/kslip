<p align="center">
  <a href="https://kslip.dev">
    <picture>
      <source media="(prefers-color-scheme: dark)" srcset="https://kslip.dev/logo-dark.svg" />
      <source media="(prefers-color-scheme: light)" srcset="https://kslip.dev/logo-light.svg" />
      <img alt="kslip" src="https://kslip.dev/logo-light.svg" height="44" />
    </picture>
  </a>
</p>

<p align="center">
  <strong>The Kubernetes control plane for teams of AI agents.</strong>
</p>

<p align="center">
  <a href="https://github.com/kslip-dev/kslip/actions/workflows/ci.yaml"><img alt="CI" src="https://github.com/kslip-dev/kslip/actions/workflows/ci.yaml/badge.svg" /></a>
  <a href="https://github.com/kslip-dev/kslip/releases"><img alt="Release" src="https://img.shields.io/github/v/release/kslip-dev/kslip" /></a>
  <a href="https://artifacthub.io/packages/search?repo=kslip"><img alt="Artifact Hub" src="https://img.shields.io/endpoint?url=https://artifacthub.io/badge/repository/kslip" /></a>
  <a href="https://scorecard.dev/viewer/?uri=github.com/kslip-dev/kslip"><img alt="OpenSSF Scorecard" src="https://api.scorecard.dev/projects/github.com/kslip-dev/kslip/badge" /></a>
  <a href="LICENSE"><img alt="License: Apache-2.0" src="https://img.shields.io/badge/License-Apache_2.0-blue.svg" /></a>
  <a href="https://kslip.dev"><img alt="Docs: kslip.dev" src="https://img.shields.io/badge/docs-kslip.dev-0284c7.svg" /></a>
</p>

---

kslip runs on Kubernetes 1.32+ with [kagent](https://kagent.dev)
(`api.kagent.dev/v1alpha3`) and Agent Substrate.

kagent defines an agent as a Kubernetes resource and runs each conversation
with it as a Session, which is not a Kubernetes resource. kslip adds the
declarative Kubernetes resources a team of agents needs on top: durable seats,
ordered path leases, schema-checked workflows, digest-pinned verifiers, and
deterministic Git landing.

## Quickstart

Install the published OCI Helm chart:

```sh
helm upgrade --install kslip oci://ghcr.io/kslip-dev/charts/kslip \
  --namespace kslip-system --create-namespace
```

Follow the [5-minute quickstart](docs/quickstart.md) to watch `PathLease`
conflict arbitration live, bind an `AgentSet`, and dispatch an `Assignment`, or
browse the full documentation at [kslip.dev](https://kslip.dev).

## Resources

| Kind | Purpose |
|---|---|
| [`AgentClaim`](docs/concepts/agentclaim.md) | A durable seat for one kagent Agent. It binds to a Session and stays bound as Sessions are lost or outdated. |
| [`AgentSet`](docs/concepts/agentset.md) | A team of seats: named groups of AgentClaims, created and kept as declared. |
| [`Assignment`](docs/concepts/dispatch.md) | Work queued for a seat, with its progress and outcome. |
| [`Change`](docs/concepts/change.md) | A request that planner and builder seats turn into Git commits. |
| [`PathLease`](docs/concepts/pathlease.md) | A claim on the repository paths a piece of work changes and depends on. kslip orders or holds back work whose paths conflict. |
| [`Verifier`](docs/concepts/verifier.md) | A cluster-scoped, digest-pinned verification Job image that operators register and update dynamically without restarting the controller. |
| [`WorkflowRun`](docs/concepts/workflowrun.md) | A graph of agent steps with result handoffs, gates, and optional Git landing. |
| [`WorkflowBacklog`](docs/concepts/workflowbacklog.md) | An ordered list of recipe runs with a shared deadline and optional Git checkpoint. |
| [`WorkflowSchedule`](docs/concepts/workflowschedule.md) | A recurring or continuous recipe loop with cooldowns, backoff, history pruning, and output carry-forward. |
| [`WorkflowDispatch`](docs/concepts/workflowdispatch.md) | An event-driven fan-out that turns structured `WorkflowRun` step outputs into parallel `WorkflowBacklog` runs across target `AgentSet`s. |

```yaml
apiVersion: kslip.dev/v1alpha1
kind: AgentSet
metadata:
  name: checkout
spec:
  claims:
    - name: planner
      template:
        spec:
          agentRef:
            name: planner
    - name: builder
      replicas: 2
      template:
        spec:
          agentRef:
            name: builder
```

## Components

| Component | Purpose |
|---|---|
| `kslip-controller` | The controller manager. It binds seats, dispatches assignments to kagent, and coordinates Git changes. |
| `charts/kslip` | The Helm chart that installs kslip. |

## Documentation

- [Website & Docs Portal](https://kslip.dev)
- [Quickstart](docs/quickstart.md)
- [Install kslip](docs/install.md)
- [Designing agent teams and software factories](docs/guides/software-factory.md)
- [Building controllers and verifiers](docs/guides/controllers.md)
- [Examples](docs/README.md#examples) (`quickstart`, `software-factory`, `github-pr-review`, `planning-fanout`, `sre-rollout`)
- [Concepts](docs/README.md#concepts)
- [Architecture](docs/README.md#architecture)
- [Develop kslip](docs/development.md)

## Community

- [Contributing](CONTRIBUTING.md)
- [Governance](GOVERNANCE.md)
- [Maintainers](MAINTAINERS.md)
- [Code of conduct](CODE_OF_CONDUCT.md)
- [Security policy](SECURITY.md)
- [Releases](RELEASES.md)
- [Changelog](CHANGELOG.md)
- [Adopters](ADOPTERS.md)
- [Discussions](https://github.com/kslip-dev/kslip/discussions) and [Issues](https://github.com/kslip-dev/kslip/issues)

## License

kslip is licensed under the [Apache License 2.0](LICENSE).

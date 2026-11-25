# Slipway

Slipway is a Kubernetes control plane for teams of AI agents working together.
It runs on [kagent](https://kagent.dev) and Agent Substrate.

kagent defines an agent as a Kubernetes resource and runs each conversation
with it as a Session, which is not a Kubernetes resource. Slipway adds the
resources a team of agents needs on top.

## Resources

| Kind | Purpose |
|---|---|
| [`AgentClaim`](docs/concepts/agentclaim.md) | A durable seat for one kagent Agent. It binds to a Session and stays bound as Sessions are lost or outdated. |
| [`AgentSet`](docs/concepts/agentset.md) | A team of seats: named groups of AgentClaims, created and kept as declared. |
| [`Assignment`](docs/concepts/dispatch.md) | Work queued for a seat, with its progress and outcome. |
| [`Change`](docs/concepts/change.md) | A request that planner and builder seats turn into Git commits. |
| [`PathLease`](docs/concepts/pathlease.md) | A claim on the repository paths a piece of work changes and depends on. Slipway orders or holds back work whose paths conflict. |
| [`Verifier`](docs/install.md#register-verifier-images) | A cluster-scoped, digest-pinned verification Job image that operators register and update dynamically without restarting the controller. |
| [`WorkflowRun`](docs/concepts/workflowrun.md) | A graph of agent steps with result handoffs, gates, and optional Git landing. |
| [`WorkflowBacklog`](docs/concepts/workflowbacklog.md) | An ordered list of recipe runs with a shared deadline and optional Git checkpoint. |
| [`WorkflowSchedule`](docs/concepts/workflowschedule.md) | A recurring or continuous recipe loop with cooldowns, failure backoff, history pruning, and output carry-forward. |

```yaml
apiVersion: slipway.dev/v1alpha1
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
| `slipway-controller` | The controller manager. It binds seats, dispatches assignments to kagent, and coordinates Git changes. |
| `charts/slipway` | The Helm chart that installs Slipway. |

## Documentation

- [Install Slipway](docs/install.md)
- [Concepts](docs/README.md#concepts)
- [Architecture](docs/README.md#architecture)
- [Develop Slipway](docs/development.md)

## Community

- [Contributing](CONTRIBUTING.md)
- [Governance](GOVERNANCE.md)
- [Maintainers](MAINTAINERS.md)
- [Code of conduct](CODE_OF_CONDUCT.md)
- [Security policy](SECURITY.md)

## License

Slipway is licensed under the [Apache License 2.0](LICENSE).

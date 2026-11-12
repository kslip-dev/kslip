# Slipway

Slipway is a Kubernetes control plane for teams of AI agents that build software
together. It runs on [kagent](https://kagent.dev) and Agent Substrate.

kagent defines an agent as a Kubernetes resource and runs each conversation
with it as a Session, which is not a Kubernetes resource. Slipway adds the
resources a team of agents needs on top.

## Resources

| Kind | Purpose |
|---|---|
| [`AgentClaim`](docs/concepts/agentclaim.md) | A durable seat for one kagent Agent. It binds to a Session and stays bound as Sessions are lost or outdated. |
| [`AgentSet`](docs/concepts/agentset.md) | A team of seats: named groups of AgentClaims, created and kept as declared. |
| [`PathLease`](docs/concepts/pathlease.md) | A claim on the repository paths a piece of work changes and depends on. Slipway orders or holds back work whose paths conflict. |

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
| `slipway-controller` | The controller manager. It reconciles the resources above against kagent. |
| `slipway-worker` | The Temporal worker. It [dispatches work](docs/concepts/dispatch.md) to seats and [coordinates changes](docs/concepts/change.md) to Git repositories. |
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

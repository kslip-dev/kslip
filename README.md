# Slipway

Slipway is a Kubernetes control plane for teams of AI agents that build software
together.

## Components

| Component | Purpose |
|---|---|
| `slipway-controller` | The controller manager. It elects one active replica, serves liveness and readiness probes, and serves metrics to authenticated callers. |
| `charts/slipway` | The Helm chart that installs Slipway. |

## Documentation

- [Install Slipway](docs/install.md)
- [Develop Slipway](docs/development.md)
- [Chart values](charts/slipway/README.md)

## Community

- [Contributing](CONTRIBUTING.md)
- [Governance](GOVERNANCE.md)
- [Maintainers](MAINTAINERS.md)
- [Code of conduct](CODE_OF_CONDUCT.md)
- [Security policy](SECURITY.md)

## License

Slipway is licensed under the [Apache License 2.0](LICENSE).

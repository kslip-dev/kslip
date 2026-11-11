# Develop Slipway

## Requirements

- Go, at the version named in `go.mod`.
- Docker, to build the image.
- `kubectl` and a cluster, to run the controller manager.

Every other tool installs into `bin/` at a version pinned in the `Makefile`.

## Layout

| Path | Holds |
|---|---|
| `cmd/controller` | Entry point of the controller manager. |
| `cmd/controller/app` | The controller manager's options and assembly. |
| `charts/slipway` | The Helm chart. |
| `test/chart` | Tests that render the chart and check the result against an API server. |
| `hack` | Scripts used by the `Makefile`. |
| `docs` | Documentation. |

## Common tasks

`make help` lists every target. The ones used most:

| Target | Does |
|---|---|
| `make build` | Builds the binaries into `bin/`. |
| `make run` | Runs the controller manager against the cluster in the current kubeconfig. |
| `make fmt` | Formats Go code. |
| `make lint` | Runs the linters, including formatting checks. |
| `make test` | Runs unit and integration tests. |
| `make verify` | Runs every check a change must pass. |
| `make docker-build` | Builds the image. |
| `make install` | Installs the chart into the cluster in the current kubeconfig. |

## Tests

`make test` runs every test in the module. Integration tests start a local
Kubernetes API server and etcd through
[envtest](https://book.kubebuilder.io/reference/envtest), which `make test`
downloads into `bin/`, so they need no cluster.

- `cmd/controller/app` starts the controller manager against that API server
  and checks its probes, metrics endpoint and leader election.
- `test/chart` renders the chart with several sets of values and submits every
  object to that API server as a dry run.

Run a subset through `make`, so the API server binaries and the pinned Helm
binary are found:

```sh
make test TEST_PACKAGES=./cmd/controller/app TEST_ARGS='-run TestManagerServesProbes -v'
```

## Checks

`make verify` is what continuous integration runs. It fails when:

- a linter or the formatter reports a problem;
- `go.mod` or `go.sum` is not tidy;
- the documentation breaks the
  [documentation standards](../CONTRIBUTING.md#documentation-standards);
- the chart fails `helm lint --strict`;
- a test fails.

## Run the controller manager locally

```sh
make run
```

The manager uses the current kubeconfig context. Leader election is off unless
`--leader-elect` is passed; outside a cluster it also needs
`--leader-election-namespace`.

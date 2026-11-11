# Develop Slipway

## Requirements

- Go, at the version named in `go.mod`.
- Docker, to build the image.
- `kubectl` and a cluster that runs kagent, to run the controller manager.

Every other tool installs into `bin/` at a version pinned in the `Makefile`.

## Layout

| Path | Holds |
|---|---|
| `api/v1alpha1` | The `slipway.dev/v1alpha1` API types. |
| `cmd/controller` | Entry point of the controller manager. |
| `cmd/controller/app` | The controller manager's options and assembly. |
| `internal/controller` | The reconcilers. |
| `internal/kagent` | Slipway's client for the kagent Session API. |
| `internal/kagent/fake` | An in-memory kagent Session API for tests. |
| `internal/testenv` | The local control plane integration tests run against. |
| `config/crd/bases` | Generated CustomResourceDefinitions. |
| `config/rbac` | Generated RBAC rules of the controller manager. |
| `config/samples` | Example resources. |
| `charts/slipway` | The Helm chart. Its `crds/` and `files/` directories hold copies of the generated manifests. |
| `test/chart` | Tests that render the chart and check the result against an API server. |
| `hack` | Scripts used by the `Makefile`. |
| `docs` | Documentation. |

## Common tasks

`make help` lists every target. The ones used most:

| Target | Does |
|---|---|
| `make build` | Builds the binaries into `bin/`. |
| `make run` | Runs the controller manager against the cluster in the current kubeconfig. |
| `make generate` | Generates DeepCopy implementations for the API types. |
| `make manifests` | Generates the CustomResourceDefinitions and RBAC rules, and copies them into the chart. |
| `make fmt` | Formats Go code. |
| `make lint` | Runs the linters, including formatting checks. |
| `make test` | Runs unit and integration tests. |
| `make verify` | Runs every check a change must pass. |
| `make docker-build` | Builds the image. |
| `make install` | Installs the chart into the cluster in the current kubeconfig. |

## Changing the API

The API types in `api/v1alpha1` are the source of the CustomResourceDefinitions,
and the `+kubebuilder:rbac` markers on the reconcilers are the source of the
controller manager's RBAC rules.

After changing either, run:

```sh
make generate manifests
```

Commit the generated files with the change. Never edit them by hand:

- `api/v1alpha1/zz_generated.deepcopy.go`
- `config/crd/bases/`
- `config/rbac/role.yaml`
- `charts/slipway/crds/`
- `charts/slipway/files/controller-role.yaml`

When a kind is removed, delete its file from `config/crd/bases` and
`charts/slipway/crds`. The generator does not remove files.

To add a kind, add its types to `api/v1alpha1`, register them with
`SchemeBuilder`, write its reconciler in `internal/controller`, and register
the reconciler in `cmd/controller/app`.

## Tests

`make test` runs every test in the module. Integration tests start a local
Kubernetes API server and etcd through
[envtest](https://book.kubebuilder.io/reference/envtest), which `make test`
downloads into `bin/`, so they need no cluster. `make test` also generates the
kagent CustomResourceDefinitions into `bin/crds/kagent`, from the kagent
version in `go.mod`, and installs them into that API server.

- `internal/controller` runs the reconcilers against that API server and an
  in-memory kagent Session API. The fake follows kagent's lifecycle rules and
  is reached over gRPC with Slipway's real client.
- `internal/kagent` checks the client against the same fake.
- `cmd/controller/app` starts the controller manager and checks its probes,
  metrics endpoint and leader election.
- `test/chart` renders the chart with several sets of values and submits every
  object to the API server as a dry run.

Run a subset through `make`, so the API server binaries, the kagent
CustomResourceDefinitions and the pinned Helm binary are found:

```sh
make test TEST_PACKAGES=./internal/controller TEST_ARGS='-run TestClaimBindsToASession -v'
```

A verbose run of `internal/controller` also prints the controller's logs.

## Checks

`make verify` is what continuous integration runs. It fails when:

- a linter or the formatter reports a problem;
- `go.mod` or `go.sum` is not tidy;
- a generated file differs from what `make generate manifests` produces;
- the documentation breaks the
  [documentation standards](../CONTRIBUTING.md#documentation-standards);
- the chart fails `helm lint --strict`;
- a test fails.

## Run the controller manager locally

```sh
make run ARGS='--kagent-api-url=http://127.0.0.1:8083 --kagent-user-id=slipway@example.com'
```

The manager uses the current kubeconfig context and needs the address of the
kagent API, which `kubectl port-forward` can expose on the local machine.
Leader election is off unless `--leader-elect` is passed; outside a cluster it
also needs `--leader-election-namespace`.

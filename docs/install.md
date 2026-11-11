# Install Slipway

Slipway installs with a Helm chart into a namespace of its own.

## Requirements

- A Kubernetes cluster and a kubeconfig with permission to create namespaces,
  ClusterRoles and ClusterRoleBindings.
- Docker, or another tool that builds OCI images.
- Go, at the version named in `go.mod`.

Helm is installed into `bin/` by the `make` targets that need it.

## Build the image

Build the image and push it to a registry the cluster pulls from:

```sh
make docker-build docker-push IMAGE_REPOSITORY=registry.example.com/slipway IMAGE_TAG=1.0.0
```

`make docker-buildx` builds and pushes the image for every platform in
`PLATFORMS`, which defaults to `linux/amd64,linux/arm64`.

## Install the chart

```sh
make install IMAGE_REPOSITORY=registry.example.com/slipway IMAGE_TAG=1.0.0
```

This runs `helm upgrade --install` for a release named `slipway` in the
`slipway-system` namespace, creating the namespace if it is missing. Set
`RELEASE` and `NAMESPACE` to change either.

To pass other chart values, call Helm directly:

```sh
bin/helm upgrade --install slipway charts/slipway \
  --namespace slipway-system --create-namespace \
  --set image.repository=registry.example.com/slipway \
  --set image.tag=1.0.0 \
  --set controller.replicas=2
```

The [chart README](../charts/slipway/README.md) lists every value.

`make build-installer` renders the same chart into `dist/install.yaml` for
clusters that are managed without Helm. Create the namespace before applying it.

## Check the installation

```sh
kubectl --namespace slipway-system rollout status deployment/slipway-controller
```

The controller manager is ready when its readiness probe passes. With more than
one replica, the replica holding the `controller.slipway.dev` Lease is the
active one:

```sh
kubectl --namespace slipway-system get lease controller.slipway.dev
```

## Metrics

The controller manager serves Prometheus metrics over HTTPS on port `8443`,
exposed by the `slipway-controller-metrics` Service. It asks the Kubernetes API
server to authenticate each caller and to authorize it for `get` on the
`/metrics` path, so a scraper needs a ServiceAccount bound to the
`slipway-metrics-reader` ClusterRole:

```sh
kubectl create clusterrolebinding prometheus-slipway-metrics \
  --clusterrole=slipway-metrics-reader \
  --serviceaccount=monitoring:prometheus
```

The endpoint presents a self-signed certificate unless the controller manager is
given one with `--metrics-cert-dir`.

Set `controller.metrics.enabled=false` to turn the endpoint off.

## Uninstall

```sh
make uninstall
```

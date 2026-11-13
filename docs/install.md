# Install Slipway

Slipway installs with a Helm chart into a namespace of its own, on a cluster
that runs kagent.

## Requirements

- A Kubernetes cluster and a kubeconfig with permission to create namespaces,
  CustomResourceDefinitions, ClusterRoles and ClusterRoleBindings.
- [kagent](https://kagent.dev) on that cluster, serving the
  `api.kagent.dev/v1alpha3` resources and the `kagent.api.v1` Session API, with
  [Agent Substrate](https://kagent.dev/docs/kagent/concepts/agent-substrate/)
  as its runtime.
- Docker, or another tool that builds OCI images.
- Go, at the version named in `go.mod`.

Helm is installed into `bin/` by the `make` targets that need it.

## Prepare kagent

### Identity

Slipway creates every Session under one identity, and kagent lets only that
identity send work to those Sessions. Choose how Slipway identifies itself.

**ServiceAccount authentication.** kagent verifies Kubernetes ServiceAccount
tokens issued for the `kagent-invocation` audience once an authority is
configured. In the kagent chart values:

```yaml
config:
  server:
    auth:
      serviceAccount:
        authority: kubernetes
```

The Slipway chart mounts a token for that audience by default. Slipway's
identity in kagent is then its ServiceAccount, `slipway` in the
`slipway-system` namespace.

**No authentication.** A kagent installation in `insecure` mode accepts the
identity a caller names. Set the Slipway chart values
`kagent.auth.userID` to the identity Slipway uses, and
`kagent.auth.serviceAccountToken` to `false`.

### Session expiration

kagent deletes a Session that has been idle for longer than
`config.sessions.idleTtl`, which defaults to seven days. A claim whose Session
expires binds to another one, and the seat's conversation starts empty.

Set the value to match how long a seat's conversation has to survive without
work. `0s` turns expiration off, and Sessions then live until their claims are
deleted:

```yaml
config:
  sessions:
    idleTtl: 0s
```

## Build the image

The controller and worker use the same image. Build it and push it to a
registry the cluster pulls from:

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
`RELEASE` and `NAMESPACE` to change either. The chart installs the Slipway
CustomResourceDefinitions with the release.

The chart reaches kagent at
`http://kagent-controller.kagent.svc.cluster.local:8083`, the address of a
kagent release named `kagent` in the `kagent` namespace. To use another
address, or to pass other chart values, call Helm directly:

```sh
bin/helm upgrade --install slipway charts/slipway \
  --namespace slipway-system --create-namespace \
  --set image.repository=registry.example.com/slipway \
  --set image.tag=1.0.0 \
  --set kagent.apiURL=http://kagent-controller.agents.svc.cluster.local:8083
```

Use the full DNS name of the kagent controller Service. The
[chart README](../charts/slipway/README.md) lists every value.

Helm installs CustomResourceDefinitions only with a release's first
installation. When upgrading, apply them first:

```sh
kubectl apply --server-side -f config/crd/bases
```

`make build-installer` renders the same chart, with its
CustomResourceDefinitions, into `dist/install.yaml` for clusters that are
managed without Helm. Create the namespace before applying it.

## Enable seat dispatch

The worker is disabled by default. To enable it, supply a reachable Temporal
address and an existing Temporal namespace in your Slipway Helm values:

```yaml
worker:
  enabled: true
  temporal:
    address: temporal.example.com:7233
    namespace: default
```

The controller and worker use the same ServiceAccount and kagent settings.
kagent authorizes the worker to send tasks to the Sessions the controller
creates under that identity. Use `worker.env` to pass Temporal TLS settings
and credentials such as `TEMPORAL_API_KEY` from Kubernetes Secrets.

The chart replaces the worker Deployment's Pods together during upgrades
to keep different worker versions from polling the same Temporal queue.
If other deployments poll that queue, stop their old workers before
starting the new ones. Keep workers that can replay open inbox histories
when rolling back.

When an upgrade changes repository keys, let affected Changes and any
other leases using the old keys finish before submitting Changes for the
same repositories.

### Enable kagent callbacks

The worker polls kagent for task updates by default. Set
`worker.callback.enabled` to `true` to expose a ClusterIP Service and let
kagent notify the worker. The Service uses an in-cluster HTTP URL. Enable
delivery to that URL in the kagent chart values:

```yaml
config:
  push:
    allowHttp: true
    allowPrivateNetworks: true
```

To verify signed notifications, configure kagent's
`controller.push.signing.secretName` with a Secret containing an
unencrypted PKCS#8 Ed25519 key in `private-key.pem` and set
`config.push.issuer` to the signing issuer. Set `worker.callback.jwksURL`
to kagent's `/.well-known/jwks.json` endpoint. To check the token issuer,
set `worker.callback.issuer` to the configured issuer with any trailing
slash removed. An empty JWKS URL allows unsigned notifications. Each
notification prompts a fresh task read from kagent.

### Configure Git for changes

The worker image includes Git and uses a scratch directory for each
merge. It connects to the repository over HTTP or HTTPS. Use an HTTPS
remote and supply credentials through `worker.env` when the repository
requires authentication. Git accepts a URL-scoped authorization header
from a Kubernetes Secret.

```yaml
worker:
  env:
    - name: GIT_CONFIG_COUNT
      value: "1"
    - name: GIT_CONFIG_KEY_0
      value: "http.https://git.example.com/team/checkout.git.extraHeader"
    - name: GIT_CONFIG_VALUE_0
      valueFrom:
        secretKeyRef:
          name: slipway-git
          key: authorization-header
```

The Secret value holds the complete HTTP authorization header. The
Temporal workflow input uses a credential-free repository URL. The
[Change guide](concepts/change.md) describes how to configure the planner
and builders.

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

When seat dispatch is enabled, check the worker's rollout. Its readiness
probe checks the connection to Temporal:

```sh
kubectl --namespace slipway-system rollout status deployment/slipway-worker
```

To check that Slipway reaches kagent, create a claim for an Agent that exists
and watch it bind:

```sh
kubectl --namespace team-a apply -f config/samples/agentclaim.yaml
kubectl --namespace team-a get agentclaims --watch
```

A claim that stays `Pending` reports the reason in its `Bound` condition.
[AgentClaim](concepts/agentclaim.md#conditions) lists the reasons.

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

Delete every AgentClaim first, so that Slipway deletes their Sessions while it
is still running:

```sh
kubectl delete agentclaims --all --all-namespaces
make uninstall
```

Helm leaves the CustomResourceDefinitions in place. Remove them with:

```sh
kubectl delete -f config/crd/bases
```

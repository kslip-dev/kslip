# Slipway Helm chart

Installs the Slipway controller manager and the Slipway
CustomResourceDefinitions. The chart also runs the Temporal worker when
`worker.enabled` is set.

See the [installation guide](../../docs/install.md) for the full procedure,
including how to prepare kagent.

## Values

| Key | Default | Description |
|---|---|---|
| `nameOverride` | `""` | Overrides the chart name in resource names. |
| `fullnameOverride` | `""` | Overrides the full resource name prefix. |
| `image.repository` | `slipway` | Image repository holding the Slipway binaries. |
| `image.tag` | chart `appVersion` | Image tag. |
| `image.pullPolicy` | `IfNotPresent` | Image pull policy. |
| `imagePullSecrets` | `[]` | Secrets used to pull the image. |
| `serviceAccount.create` | `true` | Create the ServiceAccount the workloads run as. |
| `serviceAccount.name` | resource name prefix | Name of the ServiceAccount. |
| `serviceAccount.annotations` | `{}` | Annotations on the ServiceAccount. |
| `kagent.apiURL` | `http://kagent-controller.kagent.svc.cluster.local:8083` | URL of the kagent API, as a scheme and authority. Required. |
| `kagent.auth.serviceAccountToken` | `true` | Present a ServiceAccount token issued for the `kagent-invocation` audience. |
| `kagent.auth.userID` | `""` | Identity presented to a kagent installation that runs without authentication. |
| `controller.replicas` | `1` | Number of controller manager replicas. One replica is active at a time. |
| `controller.sessionResyncPeriod` | `1m` | How often the Session of each AgentClaim is read again. |
| `controller.leaderElection` | `true` | Elect the active replica through a Lease in the release namespace. |
| `controller.metrics.enabled` | `true` | Serve authenticated metrics over HTTPS. |
| `controller.metrics.port` | `8443` | Port of the metrics endpoint. |
| `controller.extraArgs` | `[]` | Additional command-line arguments for the controller manager. |
| `controller.resources` | see `values.yaml` | Resource requests and limits. |
| `controller.podAnnotations` | `{}` | Annotations on the controller manager Pods. |
| `controller.podLabels` | `{}` | Labels on the controller manager Pods. |
| `controller.nodeSelector` | `{}` | Node selector for the controller manager Pods. |
| `controller.tolerations` | `[]` | Tolerations for the controller manager Pods. |
| `controller.affinity` | `{}` | Affinity for the controller manager Pods. |
| `worker.enabled` | `false` | Run the Temporal worker that delivers work to seats. |
| `worker.replicas` | `1` | Number of worker replicas that poll Temporal. |
| `worker.temporal.address` | `""` | Address of the Temporal server as `host:port`. Required when the worker runs. |
| `worker.temporal.namespace` | `default` | Temporal namespace for seat workflows. |
| `worker.env` | `[]` | Additional environment variables for Temporal and Git. Use `valueFrom` to read credentials from Secrets. |
| `worker.callback.enabled` | `false` | Create an HTTP Service that receives notices from kagent. The worker checks tasks on a timer when disabled. |
| `worker.callback.jwksURL` | `""` | URL of kagent's signing keys. An empty URL accepts unsigned notices. |
| `worker.callback.issuer` | `""` | Expected issuer when verifying notices. Requires `worker.callback.jwksURL` when callbacks are enabled. |
| `worker.resources` | see `values.yaml` | Worker resource requests and limits. |

Run more than one replica only with `controller.leaderElection` enabled.

The controller and worker use the same ServiceAccount and kagent identity.
kagent accepts work for each Session from the identity that created it.
The worker's role also lets it create, renew and delete PathLeases.
The chart publishes the [Change planner schema](../../docs/concepts/change.md#configure-the-seats)
in the `<fullname>-change-plan` ConfigMap when the worker is enabled.

## CustomResourceDefinitions

The chart carries the CustomResourceDefinitions in its `crds/` directory. Helm
installs them with the release's first installation and leaves them untouched
on upgrade and uninstall.

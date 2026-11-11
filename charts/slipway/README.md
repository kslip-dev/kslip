# Slipway Helm chart

Installs the Slipway controller manager.

See the [installation guide](../../docs/install.md) for the full procedure.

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
| `controller.replicas` | `1` | Number of controller manager replicas. One replica is active at a time. |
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

Run more than one replica only with `controller.leaderElection` enabled.

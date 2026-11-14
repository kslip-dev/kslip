# Slipway Helm chart

Installs the Slipway controller manager and the Slipway
CustomResourceDefinitions.

See the [installation guide](../../docs/install.md) for the full procedure,
including how to prepare kagent.

## Values

| Key | Default | Description |
|---|---|---|
| `nameOverride` | `""` | Overrides the chart name in resource names. |
| `fullnameOverride` | `""` | Overrides the full resource name prefix. |
| `image.repository` | `slipway` | Image repository holding the Slipway controller. |
| `image.tag` | chart `appVersion` | Image tag. |
| `image.pullPolicy` | `IfNotPresent` | Image pull policy. |
| `imagePullSecrets` | `[]` | Secrets used to pull the image. |
| `serviceAccount.create` | `true` | Create the ServiceAccount the controller runs as. |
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
| `controller.env` | `[]` | Additional environment variables for the controller and Git. Use `valueFrom` to read credentials from Secrets. |
| `controller.gitScratchSizeLimit` | `2Gi` | Size limit of the disk-backed Git scratch volume. |
| `controller.callback.enabled` | `false` | Create an HTTP Service that receives notices from kagent. The controller checks tasks on a timer when disabled. |
| `controller.callback.jwksURL` | `""` | URL of kagent's signing keys. An empty URL accepts unsigned notices. |
| `controller.callback.issuer` | `""` | Expected issuer when verifying notices. Requires `controller.callback.jwksURL` when callbacks are enabled. |
| `controller.resources` | see `values.yaml` | Resource requests and limits. |
| `controller.podAnnotations` | `{}` | Annotations on the controller manager Pods. |
| `controller.podLabels` | `{}` | Labels on the controller manager Pods. |
| `controller.nodeSelector` | `{}` | Node selector for the controller manager Pods. |
| `controller.tolerations` | `[]` | Tolerations for the controller manager Pods. |
| `controller.affinity` | `{}` | Affinity for the controller manager Pods. |

Run more than one replica only with `controller.leaderElection` enabled.

The controller creates Sessions and submits work to them under the same
identity.
The chart publishes the [Change planner schema](../../docs/concepts/change.md#configure-the-seats)
in the `<fullname>-change-plan` ConfigMap.

## CustomResourceDefinitions

The chart carries the CustomResourceDefinitions in its `crds/` directory. Helm
installs them with the release's first installation and leaves them untouched
on upgrade and uninstall.

# kslip Helm chart

[![Artifact Hub](https://img.shields.io/endpoint?url=https://artifacthub.io/badge/repository/kslip)](https://artifacthub.io/packages/search?repo=kslip)

Installs the kslip controller manager and the kslip
CustomResourceDefinitions.

See the [installation guide](../../docs/install.md) for the full procedure,
including how to prepare kagent.

## Values

| Key | Default | Description |
|---|---|---|
| `nameOverride` | `""` | Overrides the chart name in resource names. |
| `fullnameOverride` | `""` | Overrides the full resource name prefix. |
| `image.repository` | `ghcr.io/kslip-dev/kslip` | Image repository holding the kslip controller. |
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
| `controller.metrics.serviceMonitor.enabled` | `false` | Create a Prometheus Operator `ServiceMonitor` for the metrics Service when `controller.metrics.enabled` is `true`. |
| `controller.metrics.serviceMonitor.additionalLabels` | `{}` | Additional labels on the `ServiceMonitor`. |
| `controller.metrics.serviceMonitor.interval` | `""` | Scrape interval override for the `ServiceMonitor`. |
| `controller.metrics.serviceMonitor.scrapeTimeout` | `""` | Scrape timeout override for the `ServiceMonitor`. |
| `controller.metrics.serviceMonitor.insecureSkipVerify` | `true` | Skip TLS verification on the `ServiceMonitor` for self-signed metrics certificates. |
| `controller.telemetry.metricsExporter` | `""` | Comma-separated OpenTelemetry metric exporters: `prometheus`, `otlp`, or `none`. Empty defers to `OTEL_METRICS_EXPORTER`. |
| `controller.telemetry.otlpEndpoint` | `""` | OTLP collector endpoint for metrics export. Empty defers to `OTEL_EXPORTER_OTLP_METRICS_ENDPOINT` or `OTEL_EXPORTER_OTLP_ENDPOINT`. |
| `controller.telemetry.otlpProtocol` | `""` | OTLP metrics transport protocol: `grpc` or `http/protobuf`. Empty defers to `OTEL_EXPORTER_OTLP_METRICS_PROTOCOL`. |
| `controller.telemetry.metricExportInterval` | `""` | Interval between OTLP metric exports (for example `30s`). Empty defers to `OTEL_METRIC_EXPORT_INTERVAL` or the SDK default. |
| `controller.extraArgs` | `[]` | Additional command-line arguments for the controller manager. |
| `controller.verifiers` | `{}` | Static fallback map of verifier names to OCI images pinned by SHA-256 digest. |
| `controller.env` | `[]` | Additional environment variables for the controller and Git. Use `valueFrom` to read credentials from Secrets. |
| `controller.gitScratchSizeLimit` | `2Gi` | Size limit of the disk-backed Git scratch volume. |
| `controller.callback.enabled` | `false` | Create an HTTP Service that receives notices from kagent. The controller checks tasks on a timer when disabled. |
| `controller.callback.url` | `""` | HTTPS origin of a supplied same-Pod TLS proxy. This binds the receiver to loopback and omits the chart's HTTP callback Service. |
| `controller.callback.jwksURL` | `""` | URL of kagent's signing keys. An empty URL accepts unsigned notices. |
| `controller.callback.issuer` | `""` | Expected issuer when verifying notices. Requires `controller.callback.jwksURL` when callbacks are enabled. |
| `controller.verifierRuntimeClassName` | `""` | RuntimeClass for verifier Pods. Its scheduling rules select eligible nodes. |
| `controller.verifierJobTTLSeconds` | `300` | Seconds after a finished verifier Job is eligible for automatic deletion. |
| `controller.verifierSource.url` | `""` | HTTPS origin of the Git candidate source service. |
| `controller.verifierSource.image` | `""` | Digest-pinned image whose entrypoint accepts `fetch-source`. |
| `controller.verifierSource.serviceAccount` | `""` | ServiceAccount in each run namespace for a Pod-bound, `kslip-source` audience token. |
| `controller.verifierSource.caConfigMap` | `""` | Optional per-namespace ConfigMap holding the origin's CA certificate under `ca.crt`. |
| `controller.podDisruptionBudget.enabled` | `false` | Create a `PodDisruptionBudget` for the controller manager. |
| `controller.podDisruptionBudget.minAvailable` | `1` | Minimum available controller replicas when `podDisruptionBudget.enabled` is `true`. Mutually exclusive with `maxUnavailable`. |
| `controller.podDisruptionBudget.maxUnavailable` | `null` | Maximum unavailable controller replicas when `podDisruptionBudget.enabled` is `true`. Mutually exclusive with `minAvailable`. |
| `controller.networkPolicy.enabled` | `false` | Create an ingress `NetworkPolicy` restricting traffic to the controller's declared ports. |
| `controller.networkPolicy.metricsPeers` | `[]` | Optional `NetworkPolicyPeer` list allowed to reach the metrics port. Empty allows any caller. |
| `controller.networkPolicy.callbackPeers` | `[]` | Optional `NetworkPolicyPeer` list allowed to reach the callback port. Empty allows any caller. |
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

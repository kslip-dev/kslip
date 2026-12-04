# Observability and metrics

kslip instruments every controller with OpenTelemetry metrics and serves both a
Prometheus pull endpoint and optional OpenTelemetry Protocol (OTLP) push export.

## Export architecture

The controller manager wires OpenTelemetry and `controller-runtime` into one
unified pipeline so each metric reaches your observability backend once without
duplicate series:

1. **Prometheus pull (`/metrics`):** Enabled by default over authenticated HTTPS
   on port `8443` (`controller.metrics.enabled=true`). All OpenTelemetry
   instruments are exported onto the same registry that serves
   `controller-runtime`, workqueue, Kubernetes client, leader election, Go
   runtime, and process metrics.
2. **OTLP push (gRPC or HTTP/protobuf):** Enabled automatically when an OTLP
   endpoint is configured (`controller.telemetry.otlpEndpoint`,
   `OTEL_EXPORTER_OTLP_METRICS_ENDPOINT`, or `OTEL_EXPORTER_OTLP_ENDPOINT`), or
   explicitly via `OTEL_METRICS_EXPORTER` / `--otel-metrics-exporter`. When OTLP
   push is active, kslip pushes native OpenTelemetry instruments directly and
   bridges the `controller-runtime`, Go, process, and Prometheus-native families
   onto the OTLP stream while skipping families already exported natively.
   Bridged empty exponential histograms are padded with one zero-count bucket so
   strict OTLP ingestion endpoints accept idle workqueue metrics cleanly.
3. **Standard OpenTelemetry resource identity:** Every OTLP batch carries
   `service.name` (`kslip-controller` by default), `service.version`,
   `service.instance.id`, `telemetry.sdk.*`, and any attributes configured in
   `OTEL_RESOURCE_ATTRIBUTES` or `OTEL_SERVICE_NAME`.

## Configuration

Configure telemetry through Helm chart values, controller manager flags, or
standard `OTEL_*` environment variables (environment variables align with
[kagent](https://kagent.dev) and Agent Substrate):

| Helm value | Flag | Environment variable | Default |
|---|---|---|---|
| `controller.telemetry.metricsExporter` | `--otel-metrics-exporter` | `OTEL_METRICS_EXPORTER` | `prometheus` when `/metrics` is enabled, plus `otlp` when an OTLP endpoint is set |
| `controller.telemetry.otlpEndpoint` | `--otel-exporter-otlp-endpoint` | `OTEL_EXPORTER_OTLP_METRICS_ENDPOINT`, `OTEL_EXPORTER_OTLP_ENDPOINT` | unset |
| `controller.telemetry.otlpProtocol` | `--otel-exporter-otlp-protocol` | `OTEL_EXPORTER_OTLP_METRICS_PROTOCOL`, `OTEL_EXPORTER_OTLP_PROTOCOL` | `grpc` (`grpc` or `http/protobuf`) |
| `controller.telemetry.metricExportInterval` | `--otel-metric-export-interval` | `OTEL_METRIC_EXPORT_INTERVAL` | `60s` |

Set `OTEL_SDK_DISABLED=true` or `--otel-metrics-exporter=none` to disable
OpenTelemetry export. Standard OTLP transport settings such as
`OTEL_EXPORTER_OTLP_HEADERS`, `OTEL_EXPORTER_OTLP_CERTIFICATE`,
`OTEL_EXPORTER_OTLP_INSECURE`, and `OTEL_RESOURCE_ATTRIBUTES` can be supplied
through `controller.env`.

### Example Helm values with Prometheus and OTLP push

```yaml
controller:
  metrics:
    enabled: true
    serviceMonitor:
      enabled: true
  telemetry:
    metricsExporter: prometheus,otlp
    otlpEndpoint: http://otel-collector.monitoring.svc.cluster.local:4317
    otlpProtocol: grpc
    metricExportInterval: 30s
  env:
    - name: OTEL_RESOURCE_ATTRIBUTES
      value: deployment.environment.name=production
```

## Cardinality rules

Every kslip metric enforces bounded label cardinality:

- Resource names, UIDs, namespaces, repository URLs, Git branches, commit SHAs,
  and free-text error messages never appear as metric labels. Inspect resource
  status, Kubernetes Events, and controller logs for per-object diagnostics.
- `reason` attributes are normalized against a fixed allowlist of documented
  controller reasons; any unrecognized value collapses to `Other` and empty
  values collapse to `Unknown`.
- `error.type` on kagent Session RPCs follows OpenTelemetry semantic conventions
  and is omitted on successful calls rather than maintaining parallel error
  counters.

## Metric catalog

### OpenTelemetry controller instruments

Prometheus translates OpenTelemetry dot-separated names to underscores and adds
unit/type suffixes (`_total`, `_seconds`).

| OpenTelemetry metric | Prometheus metric | Type | Unit | Attributes | Measures |
|---|---|---|---|---|---|
| `kslip.agentclaim.bindings` | `kslip_agentclaim_bindings_total` | Counter | `{binding}` | `outcome` | Completed (`bound`) or failed (`failed`) Session bindings. |
| `kslip.agentclaim.rebinds` | `kslip_agentclaim_rebinds_total` | Counter | `{rebind}` | `reason` | Session replacements and resets (`lost`, `deleted`, `failed`, `crashed`, `revision_update`, `reset`, `agent_recreated`, `request_spent`). |
| `kslip.agentclaim.recoveries` | `kslip_agentclaim_recoveries_total` | Counter | `{recovery}` | `outcome` | Crashed Session snapshot revert recoveries (`recovered`, `failed`). |
| `kslip.agentset.claim.operations` | `kslip_agentset_claim_operations_total` | Counter | `{operation}` | `action` | AgentSet claim lifecycle actions (`created`, `replaced`, `deleted`, `name_taken`). |
| `kslip.pathlease.transitions` | `kslip_pathlease_transitions_total` | Counter | `{transition}` | `phase`, `mode` | PathLease phase transitions (`Held`, `Pending`, `Expired`) by coordination mode (`Exclusive`, `Ordered`). |
| `kslip.pathlease.wait.duration` | `kslip_pathlease_wait_duration_seconds` | Histogram | `s` | `mode` | Elapsed time from PathLease creation until it first enters `Held`. |
| `kslip.assignment.completions` | `kslip_assignment_completions_total` | Counter | `{assignment}` | `phase`, `reason` | Terminal Assignment outcomes (`Succeeded`, `Failed`, `Canceled`). |
| `kslip.assignment.duration` | `kslip_assignment_duration_seconds` | Histogram | `s` | `phase` | Elapsed time from Assignment creation to terminal phase. |
| `kslip.change.completions` | `kslip_change_completions_total` | Counter | `{change}` | `phase`, `reason` | Terminal Change outcomes (`Succeeded`, `Failed`, `Canceled`). |
| `kslip.change.duration` | `kslip_change_duration_seconds` | Histogram | `s` | `phase` | Elapsed time from Change creation to terminal phase. |
| `kslip.workflow.run.completions` | `kslip_workflow_run_completions_total` | Counter | `{run}` | `phase`, `reason` | Terminal WorkflowRun outcomes (`Succeeded`, `Failed`, `Canceled`). |
| `kslip.workflow.run.duration` | `kslip_workflow_run_duration_seconds` | Histogram | `s` | `phase` | Duration from WorkflowRun start to completion. |
| `kslip.workflow.run.lease.wait.duration` | `kslip_workflow_run_lease_wait_duration_seconds` | Histogram | `s` | `lease_kind` | Wait time for a WorkflowRun to acquire its run-wide `repository` or `scope` PathLease. |
| `kslip.workflow.step.completions` | `kslip_workflow_step_completions_total` | Counter | `{step}` | `kind`, `phase`, `reason` | Terminal step outcomes by step kind (`agent`, `verify`, `land`). |
| `kslip.workflow.step.duration` | `kslip_workflow_step_duration_seconds` | Histogram | `s` | `kind`, `phase` | Duration from step start to terminal phase. |
| `kslip.verifier.attempts` | `kslip_verifier_attempts_total` | Counter | `{attempt}` | `outcome`, `kind` | Verifier Job verdicts (`passed`, `rejected`, `infrastructure_error`) by verification kind (`candidate`, `inputs`). |
| `kslip.verifier.attempt.duration` | `kslip_verifier_attempt_duration_seconds` | Histogram | `s` | `outcome`, `kind` | Duration of each verifier Job attempt. |
| `kslip.workflow.backlog.completions` | `kslip_workflow_backlog_completions_total` | Counter | `{backlog}` | `phase`, `reason` | WorkflowBacklog terminal (`Succeeded`, `Canceled`, `TimedOut`) and `Paused` outcomes. |
| `kslip.workflow.backlog.duration` | `kslip_workflow_backlog_duration_seconds` | Histogram | `s` | `phase` | Duration from WorkflowBacklog start to terminal phase. |
| `kslip.workflow.backlog.retries` | `kslip_workflow_backlog_retries_total` | Counter | `{retry}` | `retry_kind`, `reason` | Item retry transitions by budget kind (`repair`, `target_advanced`, `transient`). |
| `kslip.workflow.schedule.cycles` | `kslip_workflow_schedule_cycles_total` | Counter | `{cycle}` | `mode`, `phase`, `reason` | Completed WorkflowSchedule cycles by mode (`Interval`, `Continuous`). |
| `kslip.workflow.schedule.cycle.duration` | `kslip_workflow_schedule_cycle_duration_seconds` | Histogram | `s` | `mode`, `phase` | Duration of completed WorkflowSchedule cycles. |
| `kslip.workflow.dispatch.runs` | `kslip_workflow_dispatch_runs_total` | Counter | `{run}` | `outcome` | Source WorkflowRuns evaluated by WorkflowDispatch (`processed`, `empty_or_invalid`). |
| `kslip.workflow.dispatch.items` | `kslip_workflow_dispatch_items_total` | Counter | `{item}` | `outcome`, `skip_reason` | Items evaluated by WorkflowDispatch (`dispatched` or `skipped` with `duplicate_key`, `agentset_unavailable`, `invalid_lease`, `max_items_exceeded`). |
| `kslip.kagent.session.request.duration` | `kslip_kagent_session_request_duration_seconds` | Histogram | `s` | `operation`, `error.type` | Latency of kagent Session gRPC operations (`create`, `get`, `delete`, `revert`). |

### Cache-backed cluster inventory gauges

Asynchronous OpenTelemetry `ObservableGauge` instruments read the controller
manager's local informer cache on every scrape or OTLP export tick without
issuing Kubernetes API calls:

| OpenTelemetry metric | Prometheus metric | Attributes | Measures |
|---|---|---|---|
| `kslip.agentclaims` | `kslip_agentclaims` | `phase` | Live AgentClaims by phase (`Bound`, `Pending`). |
| `kslip.agentset.replicas` | `kslip_agentset_replicas` | `state` | Total `desired` and `bound` seat replicas across all AgentSets. |
| `kslip.assignments` | `kslip_assignments` | `phase` | Live Assignments by phase. |
| `kslip.pathleases` | `kslip_pathleases` | `phase`, `mode` | Live PathLeases by phase and coordination mode. |
| `kslip.changes` | `kslip_changes` | `phase` | Live Changes by phase. |
| `kslip.workflow.runs` | `kslip_workflow_runs` | `phase` | Live WorkflowRuns by phase. |
| `kslip.workflow.backlogs` | `kslip_workflow_backlogs` | `phase` | Live WorkflowBacklogs by phase. |
| `kslip.workflow.schedules` | `kslip_workflow_schedules` | `state` | Live WorkflowSchedules (`active`, `suspended`). |
| `kslip.workflow.dispatches` | `kslip_workflow_dispatches` | `state` | Live WorkflowDispatches (`active`, `suspended`). |

### Dispatch, queue, Git slot, and runtime metrics

These Prometheus metrics are exposed on `/metrics` and bridged onto OTLP push:

| Metric | Measures |
|---|---|
| `kslip_build_info` | Constant gauge (`1`) with `version`, `commit`, and `go_version` labels. |
| `kslip_git_slot_attempts_total` | Attempts to acquire a Git slot by `operation` and `acquired`/`busy` result. |
| `kslip_git_slot_hold_duration_seconds` | Seconds each Git operation occupies a slot. |
| `kslip_seat_selection_candidates` | Bound seats evaluated per idle-seat selection. |
| `kslip_seat_selection_assignment_lists` | Live Assignment list requests per idle-seat selection. |
| `kslip_seat_selection_duration_seconds` | Elapsed time of idle-seat selection. |
| `kslip_seat_notifications_total` | Valid kagent notifications by intake outcome (`enqueued`, `coalesced`, `dropped`). |
| `kslip_seat_notification_reconciles_total` | Seat reconciliations triggered by a pending kagent notification. |
| `kslip_seat_task_reads_total` | Task reads by `source` (`notification`, `watch_or_poll`) and `outcome`. |
| `kslip_assignment_dispatch_latency_seconds` | Time from Assignment creation to first recorded kagent task ID. |
| `kslip_workflow_step_dispatch_latency_seconds` | Time from agent workflow step readiness to first recorded kagent task ID. |
| `kslip_assignment_send_duration_seconds` | Time spent sending an opening message or reply through the kagent gateway. |
| `kslip_pathlease_group_size` | Live leases in each evaluated PathLease group. |
| `kslip_pathlease_pairs_compared` | Lease pairs compared in each PathLease group evaluation. |
| `controller_runtime_*`, `workqueue_*`, `rest_client_*`, `leader_election_*`, `go_*`, `process_*` | Upstream `controller-runtime`, Kubernetes client, leader election, and Go runtime metrics. |

# WorkflowSchedule

A `WorkflowSchedule` runs an immutable recipe as recurring or continuous
[WorkflowRun](workflowrun.md) cycles without an external scheduler or outer
conductor loop.

It supports two triggering modes:

- **`Interval`**: launches a new `WorkflowRun` every `intervalSeconds` (for
  example, periodic SLO checks, rollout validation, or drift audits).
- **`Continuous`**: launches the next `WorkflowRun` automatically
  `cooldownSeconds` after the previous run settles, enabling perpetual
  autonomous development, continuous black-box QA, and bug hunting.

## Run a recurring check (`Interval`)

The [rollout schedule sample](../../config/samples/workflowschedule-rollout.yaml)
runs the [rollout validation recipe](../../config/samples/workflow-recipe-rollout-validation.yaml)
every 300 seconds with `carryForwardOutput: true`:

```sh
kubectl --namespace team-a apply -f config/samples/workflow-recipe-rollout-validation.yaml
kubectl --namespace team-a apply -f config/samples/workflowschedule-rollout.yaml
kubectl --namespace team-a get workflowschedule checkout-slo-watch --watch
```

## Run a continuous loop (`Continuous`)

The [continuous QA sample](../../config/samples/workflowschedule-continuous.yaml)
runs continuously under the `staging/checkout` PathLease scope, waits 30 seconds
after a passing cycle (or 120 seconds after a failure), and passes the previous
cycle's bounded JSON output into the next cycle's `Recipe inputs (JSON)` as
`priorCycle`:

```sh
kubectl --namespace team-a apply -f config/samples/workflowschedule-continuous.yaml
```

## Spec

| Field | Purpose |
| --- | --- |
| `agentSet` | Immutable AgentSet name in the schedule's namespace. |
| `recipe` | Reference to an immutable recipe ConfigMap (`name`, `key`). Updating `recipe` rolls future cycles onto a new recipe revision. |
| `inputs` | Optional static recipe inputs. |
| `scope` | Optional non-Git PathLease scope (`<domain>/<name>`), mutually exclusive with `repository`. |
| `repository`, `targetBranch`, `gitCredentialsSecretRef` | Optional Git target for repository-backed continuous recipes, mutually exclusive with `scope`. |
| `mode` | `Interval` (default) or `Continuous`. |
| `intervalSeconds` | Cadence in seconds for `Interval` mode (10 to 86400). |
| `cooldownSeconds` | Pause after a succeeded cycle in `Continuous` mode (defaults to 10s). Size this against downstream delivery duration when pairing with `WorkflowDispatch` so planning cycles do not churn on in-flight work. |
| `failureBackoffSeconds` | Pause after a failed or canceled cycle before retrying (defaults to 60s). |
| `concurrencyPolicy` | `Forbid` (default) skips overlapping `Interval` runs; `Replace` cancels the active run when the next interval arrives. |
| `suspend` | Set `true` to pause new cycles while retaining status and history. |
| `maxCycles` | Optional total cycle cap (`0` runs indefinitely). |
| `historyLimit` | Number of finished child `WorkflowRun`s retained before older runs are deleted (defaults to 10, max 50). |
| `carryForwardOutput` | Passes the prior cycle's outcome and bounded JSON output (up to 4 KiB) into `Recipe inputs (JSON)` as `priorCycle`. Keep base step instructions concise so rendered instructions stay within the 48 KiB assignment prompt ceiling after `priorCycle` is appended. |
| `carryForwardStep` | Optional step name whose JSON output is carried forward when `carryForwardOutput` is `true`. When omitted, kslip selects the last step in spec order with JSON output. |
| `triggerNonce` | Changing this field to a new non-empty value launches an immediate cycle, bypassing interval, cooldown, and failure backoff while honoring `suspend`, `maxCycles`, and active-run concurrency. |

## Status and events

`status` reports `observedGeneration`, total `cycles`, `activeRun`,
`lastScheduledTime`, `nextRunTime`, `lastPublishedCommit`,
`lastHandledTriggerNonce`, `lastRun` (including `outputBytes` and
`outputDropped` when a carry-forward payload exceeds 4 KiB), and the `Ready`
condition (`Running`, `Scheduled`, `Suspended`, `Completed`, `InvalidSchedule`,
or `InvalidRecipe`). Each child `WorkflowRun` carries lineage labels
(`kslip.dev/owner-kind: WorkflowSchedule`, `kslip.dev/owner-name`, and
`kslip.dev/schedule-name`). kslip emits Kubernetes Events on `CycleStarted`,
`CycleSucceeded`, `CycleFailed`, `CarryForwardDropped`, and
`CarryForwardStepMissing`.

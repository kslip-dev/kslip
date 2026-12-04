# WorkflowDispatch

A `WorkflowDispatch` watches succeeded [WorkflowRuns](workflowrun.md) and fans
out objects from a step's JSON array output into parallel
[WorkflowBacklogs](workflowbacklog.md), routing each item to a target
[AgentSet](agentset.md) without an external polling loop.

It pairs with [WorkflowSchedule](workflowschedule.md) so a continuous planning
or leadership loop can produce parallel work streams while kslip dispatches,
deduplicates, bounds concurrency, and coordinates overlapping writes through
[PathLeases](pathlease.md).

## Fan out work from a WorkflowSchedule

The [dispatch sample](../../config/samples/workflowdispatch.yaml) watches runs
owned by `WorkflowSchedule/leadership-loop`, reads `workItems` from the
`architect` step output, routes each item to the `AgentSet` named by
`targetAgentSet` (falling back to `core-eng` when a specialist team is absent or
has zero bound seats), deduplicates active work by `issueNumber`, and bounds
concurrent owned backlogs to 4:

```sh
kubectl --namespace team-a apply -f config/samples/workflowdispatch.yaml
kubectl --namespace team-a get workflowdispatch leadership-fanout --watch
```

## Spec

| Field | Purpose |
| --- | --- |
| `source.scheduleName` | Selects `WorkflowRun`s controlled by the named `WorkflowSchedule` in the same namespace. Mutually exclusive with `source.backlogName` and `source.selector`. |
| `source.backlogName` | Selects `WorkflowRun`s controlled by the named `WorkflowBacklog` in the same namespace. Mutually exclusive with `source.scheduleName` and `source.selector`. |
| `source.selector` | Label selector matching source `WorkflowRun`s in the same namespace. Mutually exclusive with `source.scheduleName` and `source.backlogName`. Runs labeled with this dispatch's own `kslip.dev/dispatch-name` are excluded to prevent self-triggering loops. |
| `source.step` | Step name in the source `WorkflowRun` whose JSON output holds the item array. |
| `source.itemsField` | Top-level JSON array key inside `source.step`'s output. |
| `defaultAgentSet` | Default `AgentSet` in the same namespace. |
| `agentSetField` | Optional item field selecting a specialist `AgentSet` in the same namespace. |
| `fallbackToDefaultAgentSet` | When `true` (default), routes to `defaultAgentSet` if the requested specialist `AgentSet` is missing or has zero bound seats. When `false`, skips the item. |
| `dedupeKeyField` | Optional item field used to skip spawning duplicate active or paused `WorkflowBacklog`s carrying the same key. |
| `itemNameField` | Optional item field used to derive each spawned `WorkflowBacklogItem` name. |
| `recipe` | Reference to an immutable recipe ConfigMap (`name`, `key`). |
| `inputs` | Static base recipe inputs merged with `inputMappings`. |
| `inputMappings` | Maps recipe input parameter names to top-level item JSON field names (up to 16 combined inputs). |
| `readsField` | Optional item field holding PathLease read patterns (JSON string array or single string) that override the recipe's `reads` via `item.lease.reads`. Requires `scope` or `repository`. |
| `writesField` | Optional item field holding PathLease write patterns (JSON string array or single string) that override the recipe's `writes` via `item.lease.writes`. Requires `scope` or `repository`. |
| `modeField` | Optional item field holding the PathLease mode (`Ordered` or `Exclusive`) that overrides the recipe's `mode` via `item.lease.mode`. Requires `scope` or `repository`. |
| `scope` | Optional non-Git PathLease scope passed to spawned backlogs. Mutually exclusive with `repository`. |
| `repository`, `targetBranch`, `gitCredentialsSecretRef` | Optional Git repository target passed to spawned backlogs. Mutually exclusive with `scope`. |
| `repairAttempts` | Repair retry budget (0 to 3) passed to each spawned `WorkflowBacklogItem`. |
| `transientRetries` | Transient infrastructure retry budget (0 to 5) passed to each spawned `WorkflowBacklogItem`. |
| `transientBackoffSeconds` | Optional backoff delay in seconds (0 to 600, default 30) before each transient retry on spawned backlogs. |
| `backlogTimeoutSeconds` | Timeout in seconds for each spawned `WorkflowBacklog` (defaults to 3600). |
| `maxConcurrent` | Maximum active owned `WorkflowBacklog`s at once (defaults to 4, max 32). |
| `maxItemsPerRun` | Maximum items fanned out from one source `WorkflowRun` (defaults to 8, max 16). Excess items increment `status.lastSourceRun.truncated` and `skipped` and emit an `ItemsTruncated` Warning Event. |
| `historyLimit` | Number of terminal owned `WorkflowBacklog`s retained before pruning older ones (defaults to 20, max 50). `Paused` backlogs are excluded from pruning. |
| `suspend` | Set `true` to pause dispatching new backlogs while active ones continue. |

## Status and events

`status` reports `observedGeneration`, `activeBacklogs`, `pausedBacklogs`,
`dispatchedRuns`, `dispatchedItems`, bounded `processedRunUIDs`, `lastSourceRun`
(including `truncated`), and the `Ready` condition (`Watching`, `AtCapacity`,
`Suspended`, or `InvalidDispatch`). Each spawned `WorkflowBacklog` carries
lineage labels (`kslip.dev/owner-kind: WorkflowDispatch`, `kslip.dev/owner-name`,
and `kslip.dev/dispatch-name`), records `kslip.dev/requested-agentset` when
`agentSetField` is populated, and sets `kslip.dev/dispatch-fallback: "true"`
when routed to `defaultAgentSet` via fallback. kslip emits Kubernetes Events on
`BacklogDispatched`, `AgentSetUnbound`, `ItemSkipped`, `ItemsTruncated`, and
`SourceProcessed`.

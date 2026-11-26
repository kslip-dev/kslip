# WorkflowDispatch

A `WorkflowDispatch` watches succeeded [WorkflowRuns](workflowrun.md) and fans
out objects from a step's JSON array output into parallel
[WorkflowBacklogs](workflowbacklog.md), routing each item to a target
[AgentSet](agentset.md) without an external polling loop.

It pairs with [WorkflowSchedule](workflowschedule.md) so a continuous planning
or leadership loop can produce parallel work streams while Slipway dispatches,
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
| `source.scheduleName` | Selects `WorkflowRun`s controlled by the named `WorkflowSchedule` in the same namespace. Mutually exclusive with `source.selector`. |
| `source.selector` | Label selector matching source `WorkflowRun`s in the same namespace. Mutually exclusive with `source.scheduleName`. |
| `source.step` | Step name in the source `WorkflowRun` whose JSON output holds the item array. |
| `source.itemsField` | Top-level JSON array key inside `source.step`'s output. |
| `defaultAgentSet` | Default `AgentSet` in the same namespace. |
| `agentSetField` | Optional item field selecting a specialist `AgentSet` in the same namespace. |
| `fallbackToDefaultAgentSet` | When `true` (default), routes to `defaultAgentSet` if the requested specialist `AgentSet` is missing or has zero bound seats. When `false`, skips the item. |
| `dedupeKeyField` | Optional item field used to skip spawning duplicate active `WorkflowBacklog`s carrying the same key. |
| `itemNameField` | Optional item field used to derive each spawned `WorkflowBacklogItem` name. |
| `recipe` | Reference to an immutable recipe ConfigMap (`name`, `key`). |
| `inputs` | Static base recipe inputs merged with `inputMappings`. |
| `inputMappings` | Maps recipe input parameter names to top-level item JSON field names (up to 16 combined inputs). |
| `scope` | Optional non-Git PathLease scope passed to spawned backlogs. Mutually exclusive with `repository`. |
| `repository`, `targetBranch`, `gitCredentialsSecretRef` | Optional Git repository target passed to spawned backlogs. Mutually exclusive with `scope`. |
| `repairAttempts` | Repair retry budget (0 to 3) passed to each spawned `WorkflowBacklogItem`. |
| `backlogTimeoutSeconds` | Timeout in seconds for each spawned `WorkflowBacklog` (defaults to 3600). |
| `maxConcurrent` | Maximum active owned `WorkflowBacklog`s at once (defaults to 4, max 32). |
| `maxItemsPerRun` | Maximum items fanned out from one source `WorkflowRun` (defaults to 8, max 16). |
| `historyLimit` | Number of finished owned `WorkflowBacklog`s retained before pruning older ones (defaults to 20, max 50). |
| `suspend` | Set `true` to pause dispatching new backlogs while active ones continue. |

## Status and events

`status` reports `observedGeneration`, `activeBacklogs`, `dispatchedRuns`,
`dispatchedItems`, bounded `processedRunUIDs`, `lastSourceRun`, and the `Ready`
condition (`Watching`, `AtCapacity`, `Suspended`, or `InvalidDispatch`). Slipway
emits Kubernetes Events on `BacklogDispatched`, `ItemSkipped`, and
`SourceProcessed`.

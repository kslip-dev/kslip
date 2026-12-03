# Planning loop and parallel fan-out example

This example combines a continuous planning `WorkflowSchedule` with a native
`WorkflowDispatch` fan-out across specialist `AgentSet`s:

```text
  research ──┐
             ├──▶ prioritize ──▶ plan ──(WorkflowDispatch)──▶ parallel WorkflowBacklogs
    audit ───┘                                                 ├─▶ AgentSet/storage-eng
                                                               └─▶ AgentSet/core-eng (fallback)
```

- `WorkflowSchedule/planning-loop` runs `planning-cycle-v1` in `Continuous`
  mode with `carryForwardOutput: true` under a non-Git `scope` lease.
- `WorkflowDispatch/planning-fanout` watches completed schedule runs, reads
  `workItems` from the `plan` step output, routes each item to the specialist
  `AgentSet` named in `targetAgentSet` (falling back to `core-eng` when a
  specialist team is absent or has zero bound seats), deduplicates active work
  by `issueNumber`, and bounds concurrent backlogs with `maxConcurrent`.
- Each dispatched `WorkflowBacklog` executes `track-deliver-v1` with
  `mode: Ordered` `PathLease` arbitration and `allowDisjointRebase: true`.

## Apply

```sh
kubectl create namespace team-a
kubectl --namespace team-a apply -f examples/planning-fanout/01-schemas.yaml
kubectl --namespace team-a apply -f examples/planning-fanout/02-agents.yaml
kubectl apply -f examples/software-factory/03-verifier.yaml
kubectl --namespace team-a apply -f examples/planning-fanout/03-recipes.yaml
kubectl --namespace team-a apply -f examples/planning-fanout/04-schedule.yaml
kubectl --namespace team-a apply -f examples/planning-fanout/05-dispatch.yaml
kubectl --namespace team-a get workflowschedules,workflowdispatches,workflowbacklogs --watch
```

Pause new planning cycles without stopping active backlogs by suspending the
schedule:

```sh
kubectl --namespace team-a patch workflowschedule planning-loop \
  --type=merge -p '{"spec":{"suspend":true}}'
```

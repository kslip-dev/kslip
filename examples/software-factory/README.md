# Software factory example

This example wires a complete autonomous delivery team on kslip:

- An `AgentSet` separating seats by `resetPolicy`: `Never` for a long-horizon
  architect, `OnFailure` for parallel builders, and `AfterAssignment` for
  independent reviewers and QA.
- An immutable shared `ConfigMap` of JSON Schemas referenced through
  `output.schemaFrom`.
- A cluster-scoped, digest-pinned `Verifier` Job.
- Two immutable recipe `ConfigMap`s:
  - `deliver-v1`: `build -> (verify || review) -> land` with a CEL
    `successWhen` review gate, `mode: Ordered` `PathLease` arbitration, and
    `land.allowDisjointRebase: true`.
  - `qa-v1`: continuous black-box evaluation driven by a `WorkflowSchedule`
    with `carryForwardOutput: true`.
- An optional overlay in [`overlays/mcp-dual-model.yaml`](overlays/mcp-dual-model.yaml)
  showing how to back seats with a `RemoteMCPServer` and pair a high-reasoning
  model for review/QA with a fast model for builders without changing any
  kslip workflow manifest.

## Prerequisites

- kslip installed on a Kubernetes cluster with kagent (`api.kagent.dev/v1alpha3`).
- A kagent `ModelConfig` named `default-model` and harness `kagent-default` in
  your target namespace (replace the names in `02-agents.yaml` if yours differ).
- A Git credentials Secret named `checkout-git-credentials` containing an
  `authorization-header` key, and a digest-pinned verifier image replacing the
  example digest in `03-verifier.yaml`.

## Apply

```sh
kubectl create namespace team-a
kubectl --namespace team-a apply -f examples/software-factory/01-schemas.yaml
kubectl --namespace team-a apply -f examples/software-factory/02-agents.yaml
kubectl apply -f examples/software-factory/03-verifier.yaml
kubectl --namespace team-a apply -f examples/software-factory/04-recipes.yaml
```

Wait for every seat in the team to bind:

```sh
kubectl --namespace team-a get agentset checkout-factory -o jsonpath='{.status.conditions[?(@.type=="Ready")].status}'
```

Submit the delivery backlog and start continuous QA:

```sh
kubectl --namespace team-a create -f examples/software-factory/05-backlog.yaml
kubectl --namespace team-a apply -f examples/software-factory/06-schedule.yaml
kubectl --namespace team-a get workflowbacklogs,workflowschedules,workflowruns --watch
```

To swap seats to an MCP-backed dual-model configuration, apply the overlay in
place of the base `AgentTemplate`s after creating `RemoteMCPServer/code-tools`:

```sh
kubectl --namespace team-a apply -f examples/software-factory/overlays/mcp-dual-model.yaml
```

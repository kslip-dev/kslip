# Change workflow

A `Change` turns a request for a Git repository into tasks for an
[AgentSet](agentset.md). The planner returns each task's instructions and
the paths it writes or reads. The worker acquires an ordered
[PathLease](pathlease.md) for each task and gives it a branch and a builder
seat. Each builder works on one task at a time. The worker renews the
leases while the tasks run.

When a lease reports `MergeReady`, the worker fast-forwards the base
branch to the task commit. If the base has advanced and the task branch
needs a rebase, the same builder rebases and pushes its task branch.
The worker allows up to three rebases per task and gives each Change
45 minutes to plan, build and merge. It releases each lease when the
task finishes or fails. Merges that already succeeded stay on the base
branch.

## Configure the seats

[Enable the worker](../install.md#enable-seat-dispatch) and create an AgentSet
with a planner group and a builder group. The [sample AgentSet](../../config/samples/agentset.yaml)
uses one `planner` and two `builder` seats.

Use the kagent Harness for the planner. The Slipway chart publishes the
planner schema in the `slipway-change-plan` ConfigMap under `plan.json`.
When the planner Agent is in another namespace, create a ConfigMap with the
[same schema](../../charts/slipway/files/change-plan.json) in that namespace.

```sh
kubectl --namespace team-a create configmap slipway-change-plan \
  --from-file=plan.json=charts/slipway/files/change-plan.json
```

Reference the schema from the planner Agent's inline template.

```yaml
spec:
  template:
    inline:
      outputSchemaFrom:
        name: slipway-change-plan
        key: plan.json
```

Each task has `instructions`, one or more `writes`, and `reads` as an
array that can be empty. Use the path patterns described in
[PathLease](pathlease.md).

Give builders a harness that can run Git commands and an EgressPolicy for
the Git remote. Builder credentials need write access to the task branches.
The worker connects directly to the remote and needs read access to task
branches and write access to the base branch. Configure its Git credentials
[in the chart](../install.md#configure-git-for-changes).

## Submit a change

Run the `Change` workflow on the `slipway` task queue. Point the Temporal
CLI at the worker's Temporal server and namespace.

```sh
temporal workflow execute --type Change --task-queue slipway \
  --input '{
    "namespace": "team-a",
    "agentSet": "checkout",
    "plannerGroup": "planner",
    "builderGroup": "builder",
    "repository": "https://git.example.com/team/checkout.git",
    "baseBranch": "main",
    "request": "Add a regression test for rounding the cart total."
  }'
```

Use an HTTP or HTTPS Git remote. Slipway compares leases within one
namespace using the lowercase hostname and repository path with the
terminal `.git` removed. Submit changes that share leases in the same
namespace using the same repository identity.

The result lists task branches and the commits that landed, in plan order.
To exercise the workflow with a real model, use a test repository and set
the planner's and builders' kagent ModelConfigs to your model provider.

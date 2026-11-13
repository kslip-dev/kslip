# Change workflow

A `Change` turns a request for a Git repository into tasks for an
[AgentSet](agentset.md). The planner returns each task's instructions and
the paths it writes or reads. The worker acquires an ordered
[PathLease](pathlease.md) for each task and gives it a branch and a builder
seat. Each builder works on one task at a time. The worker renews the
leases while the tasks run. A lease lasts five minutes. The worker
checks it about once a minute and renews it with four minutes or less
remaining. Kubernetes operations retry for up to three minutes.

When a lease reports `MergeReady`, the worker fast-forwards the base
branch to the task commit. If the base has advanced and the task branch
needs a rebase, the same builder rebases and pushes its task branch.
Each task gets one rebase for every other task in its batch, plus three for
other writers. The next batch starts when the builders finish the current
batch. The worker releases each lease when the task finishes or fails.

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
namespace using the lowercase hostname, any nondefault port, and the
repository path with a trailing slash and terminal `.git` removed.
Slipway lowercases the path on `github.com` and preserves path case on
other hosts. Submit changes that share leases in the same namespace using
the same repository identity.

Set `timeout` to a positive Go duration string up to `"2h"`. The default
is 45 minutes for planning, building and merging. A Change starts cleanup
when its Temporal history reaches 40,000 events or 40 MiB. These thresholds
leave room for cleanup under Temporal's default history limits. When the
Change exits early, it stops queued or running assignments it owns. It
cancels assignments that ask for input.
Set `keepSeatWork` to `true` to leave the seat's work running or waiting
for input under the normal [dispatch rules](dispatch.md). The Change
still releases its leases. When the Change stops, pending merge retries
are canceled. A push already underway and its verification can finish
during cleanup. If all tasks merge and cleanup succeeds, the Change
returns success. The Change reports a cleanup error if the worker cannot
confirm that a seat stopped.

The result lists task branches and the commits that landed, in plan order.
On failure after a merge, the first Temporal error detail contains the same
result shape with the tasks that landed. A timeout, history limit or caller
cancellation also includes this detail. Merged commits stay on the base
branch.

To exercise the workflow with a real model, use a test repository and set
the planner's and builders' kagent ModelConfigs to your model provider.

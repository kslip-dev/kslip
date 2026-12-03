# GitHub pull request review, approval, merge, and continue example

This example runs a human-in-the-loop GitHub pull request lifecycle on kslip
without blocking seats or hitting the 2-hour `WorkflowRun` timeout while
waiting for human review:

```text
  1. Open PR        build ──▶ (verify || ai-review) ──▶ open-pr
                                                           │
                                               human reviews asynchronously
                                                           │
  2. Watch PRs      WorkflowSchedule/pr-watcher (Interval, carryForwardOutput)
                         ├── changesRequested ──▶ WorkflowDispatch/pr-revise-fanout
                         │                        (revise -> verify || ai-review -> reply-pr)
                         ├── readyToMerge     ──▶ WorkflowDispatch/pr-merge-fanout
                         │                        (verify-approval Job -> merge-pr, Exclusive)
                         └── nextTasks        ──▶ WorkflowDispatch/pr-open-fanout
                                                  (opens the next PR and continues the queue)
```

## Why it is split across two phases

- **No long-held seats or leases:** Opening a PR finishes in minutes and
  releases the builder seat and `PathLease` immediately. A human can review
  minutes or days later without a `WorkflowRun` timing out.
- **Least-privilege tool bindings:** In [`03-agents.yaml`](03-agents.yaml),
  only the `merger` seat binds `merge_pull_request`. `builder`, `pr-author`,
  `reviewer`, and `watcher` cannot merge.
- **Deterministic human-approval gate before merge:** Before the `merger` seat
  runs, [`pr-gate-verifier/`](pr-gate-verifier) executes as a cluster-scoped,
  digest-pinned `Verifier` Job. It independently checks the GitHub REST API
  that the PR is open, not a draft, pinned to the exact `headSha`, approved by
  non-bot human reviewers with zero active `CHANGES_REQUESTED` reviews, and
  passing commit checks. The `merger` seat then calls `merge_pull_request`
  pinned to that exact `headSha`.
- **Serialized merges, parallel PR authoring:** `pr-open-v1` uses
  `mode: Ordered` on `internal/${component}/**` so disjoint PRs build in
  parallel. `pr-merge-v1` uses `mode: Exclusive` on `branches/main` so
  concurrent approved PRs merge one at a time.

## Prerequisites

1. Create the GitHub MCP token Secret out-of-band in your target namespace so
   credentials are never stored in manifests:

   ```sh
   kubectl --namespace team-a create secret generic github-mcp-credentials \
     --from-literal=authorization-header="Bearer ${GITHUB_TOKEN}"
   ```

2. Build and push the approval gate verifier image from
   [`pr-gate-verifier/`](pr-gate-verifier), then pin its `@sha256:` digest in
   [`04-verifiers.yaml`](04-verifiers.yaml):

   ```sh
   docker build -t registry.example.com/team/pr-approval-gate:v1 \
     examples/github-pr-review/pr-gate-verifier
   docker push registry.example.com/team/pr-approval-gate:v1
   ```

   Verifier Pods run unprivileged without mounted Secrets. For public GitHub
   repositories, `apiBase` points directly to `https://api.github.com`. For
   private repositories, point `apiBase` in `06-schedule-and-dispatches.yaml`
   at an operator-managed read-only GitHub API proxy Service in the cluster,
   and enable GitHub branch protection requiring human approval as defense in
   depth.

## Apply

```sh
kubectl create namespace team-a
kubectl --namespace team-a apply -f examples/github-pr-review/01-github-mcp.yaml
kubectl --namespace team-a apply -f examples/github-pr-review/02-schemas.yaml
kubectl --namespace team-a apply -f examples/github-pr-review/03-agents.yaml
kubectl apply -f examples/github-pr-review/04-verifiers.yaml
kubectl --namespace team-a apply -f examples/github-pr-review/05-recipes.yaml
kubectl --namespace team-a apply -f examples/github-pr-review/06-schedule-and-dispatches.yaml
```

Optionally trigger an initial PR directly via a `WorkflowRun` (using
`spec.repositoryLease` without a `land` step):

```sh
kubectl --namespace team-a create -f examples/github-pr-review/07-initial-run.yaml
kubectl --namespace team-a get workflowruns,workflowschedules,workflowdispatches,workflowbacklogs --watch
```

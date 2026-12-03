# Designing agent teams and software factories

kslip provides domain-agnostic orchestration primitives (`AgentSet`,
`PathLease`, `Verifier`, `WorkflowRun`, `WorkflowBacklog`, `WorkflowSchedule`,
and `WorkflowDispatch`). Composing them into a reliable software factory or
operational loop comes down to a small set of architectural patterns.

## Separate makers from judges

Keep the seat that produces a change distinct from every seat and Job that
evaluates or publishes it:

- Put builders, reviewers, and QA in separate `AgentSet` groups referencing
  separate kagent `Agent`s with least-privilege tool bindings.
- Gate every publication step on both an independent digest-pinned
  [`Verifier`](../concepts/verifier.md) Job and, where code review is needed,
  an agent step with a CEL `successWhen` gate that checks the exact commit SHA
  (`output.approved == true && output.testedCommit == inputs.candidateCommit`).
- In a pull-request workflow, bind `merge_pull_request` only to a dedicated
  `merger` seat that runs after a `Verifier` confirms human approval and green
  checks on the exact `headSha`. See
  [examples/github-pr-review/](../../examples/github-pr-review/).

## Match `resetPolicy` to the role

Use [`AgentClaim`](../concepts/agentclaim.md) session policies to control how
context carries across assignments:

| Role | `resetPolicy` | `rebindPolicy` | Why |
|---|---|---|---|
| Long-horizon planner, architect, or triager | `Never` | `Always` | Retains cross-cycle product and architecture context while still picking up new Agent revisions. |
| Scoped builder | `OnFailure` | `Always` | Reuses a warm session across clean tasks and resets to a fresh workspace after failed or canceled work. |
| Code reviewer, QA, auditor, watcher, or merger | `AfterAssignment` | `Always` | Starts every review, audit, or gate check from a clean session with no leakage from earlier candidates. |

## Choose direct landing or pull-request review

kslip supports two Git delivery topologies:

1. **Direct verified landing (`build -> (verify || review) -> land`):**
   A repository-backed [`WorkflowBacklog`](../concepts/workflowbacklog.md)
   acquires a `PathLease`, verifies each candidate with a digest-pinned
   `Verifier`, checks any CEL review gate, and fast-forwards the target branch
   atomically. Pair `mode: Ordered` with `land.allowDisjointRebase: true` so
   disjoint work proceeds in parallel and lands without pausing when unrelated
   paths advance. See
   [examples/software-factory/](../../examples/software-factory/).
2. **Pull-request review with human approval (`open-pr -> watch -> revise | merge -> continue`):**
   Because human review can take hours and a `WorkflowRun` timeout is capped at
   two hours, split PR delivery into short-lived workflows coordinated by a
   recurring [`WorkflowSchedule`](../concepts/workflowschedule.md) and
   [`WorkflowDispatch`](../concepts/workflowdispatch.md):
   - An authoring workflow runs `build -> (verify || ai-review) -> open-pr` and
     finishes immediately, releasing seats and path leases while humans review.
     Repository-backed recipes can omit `land` to pin `baseCommit`, run
     candidate `Verifier` Jobs, and open pull requests without landing directly
     on the target branch.
   - An `Interval` `WorkflowSchedule` with `carryForwardOutput: true` inspects
     open managed PRs and ready issues, emitting structured arrays for
     `changesRequested`, `readyToMerge`, and `nextTasks`.
   - Separate `WorkflowDispatch` resources fan out each array into parallel
     `WorkflowBacklog`s: revisions under an `Exclusive` per-PR lease, merges
     under an `Exclusive` `branches/main` lease gated by a deterministic
     approval `Verifier`, and new PRs as work-in-progress capacity opens up.
   - See [examples/github-pr-review/](../../examples/github-pr-review/).

## Fan out continuous planning across specialist teams

Pair a `Continuous` [`WorkflowSchedule`](../concepts/workflowschedule.md) with
a [`WorkflowDispatch`](../concepts/workflowdispatch.md) to separate planning
from execution:

- Run the planning council (`research || audit -> prioritize -> plan`) under a
  non-Git `scope` lease with `carryForwardOutput: true`.
- Let `WorkflowDispatch` route each item in `plan.workItems` to a specialist
  `AgentSet` via `agentSetField`, supply per-item dynamic path leases via
  `readsField`, `writesField`, and `modeField`, fall back to a core team
  (`fallbackToDefaultAgentSet: true`) when a specialist team has zero bound
  seats, deduplicate active work with `dedupeKeyField`, and cap concurrency
  with `maxConcurrent`.
- Size the planning schedule's `cooldownSeconds` against downstream delivery
  duration. A planning loop that cycles faster than backlogs land wastes tokens
  re-evaluating in-flight items.
- See [examples/planning-fanout/](../../examples/planning-fanout/).

## Decouple orchestration from models and tools

Because `WorkflowRun`, `WorkflowBacklog`, `WorkflowSchedule`, and
`WorkflowDispatch` address seat groups on an `AgentSet` rather than model
providers directly, model and tool choices stay inside kagent `AgentTemplate`s:

- Pair a high-reasoning `ModelConfig` on `architect`, `reviewer`, and `qa`
  seats with a faster `ModelConfig` on parallel `builder` seats.
- Wrap external CLIs, review engines, or hosted APIs (such as GitHub MCP) in a
  kagent `RemoteMCPServer` with Secret-backed `headersFrom` credentials.
- Swap `AgentTemplate`s as overlays without editing any kslip recipe, schema,
  or dispatch manifest. See
  [examples/software-factory/overlays/mcp-dual-model.yaml](../../examples/software-factory/overlays/mcp-dual-model.yaml).

## Layer a domain controller above kslip

kslip intentionally stays domain-agnostic. When a software factory adds
product-level delivery policy — such as versioned product visions, release
promotion gates, human approval workflows, or dynamic recruitment of specialist
`AgentSet`s — run an outer controller alongside kslip that composes kslip
resources:

- Store immutable product and release definitions in versioned `ConfigMap`s and
  gate autonomous loops with `WorkflowSchedule.spec.suspend`.
- Pin a release's acceptance suite in a cluster-scoped `Verifier` by
  `@sha256:` digest and execute non-Git `WorkflowRun`s (`verify` steps with
  `params`) against landed commits as independent release checks.
- Provision specialist `AgentSet`s on demand and scale down or delete idle sets
  once no active `WorkflowBacklog` references them.
- For operational rules when writing an outer controller or verifier image, see
  [Building controllers and verifiers](controllers.md).

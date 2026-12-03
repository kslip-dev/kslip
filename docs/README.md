# kslip documentation

## Guides

| Document | Covers |
|---|---|
| [Quickstart](quickstart.md) | Install kslip, watch PathLease conflict arbitration live, bind an AgentSet, and dispatch an Assignment. |
| [Install](install.md) | Preparing kagent, building the image, installing the chart, reading metrics, uninstalling. |
| [Observability and metrics](observability.md) | OpenTelemetry OTLP push, Prometheus `/metrics`, full controller metric catalog, and cardinality rules. |
| [Designing agent teams and software factories](guides/software-factory.md) | Maker/judge separation, `resetPolicy` by role, direct landing vs. GitHub PR review, planning fan-out, and layering domain controllers. |
| [Building controllers and verifiers](guides/controllers.md) | Condition checks, recipe instruction budgets, shared JSON Schemas, fail-fast MCP dispatchers, multi-mode verifiers, and circuit breaking. |
| [Development](development.md) | Repository layout, changing the API, testing, and the checks a change must pass. |
| [Chart values](../charts/kslip/README.md) | Every setting the Helm chart accepts. |

## Examples

| Directory | Demonstrates |
|---|---|
| [`examples/quickstart`](../examples/quickstart/) | `PathLease` conflict arbitration, `AgentSet` binding, and `Assignment` dispatch. |
| [`examples/software-factory`](../examples/software-factory/) | Autonomous delivery (`build -> verify || review -> land`), continuous QA, and dual-model MCP overlays. |
| [`examples/github-pr-review`](../examples/github-pr-review/) | GitHub pull requests, human review and revision loops, digest-pinned approval verifier, serialized agent merge, and continuation. |
| [`examples/planning-fanout`](../examples/planning-fanout/) | Continuous planning council (`WorkflowSchedule`) fanning out work via `WorkflowDispatch` across specialist `AgentSet`s. |
| [`examples/sre-rollout`](../examples/sre-rollout/) | Non-Git recurring canary validation (`observe -> slo-probe -> evaluate`) under an `Exclusive` scope lease. |

## Concepts

| Document | Covers |
|---|---|
| [AgentClaim](concepts/agentclaim.md) | A durable seat for one kagent Agent: its fields, conditions and lifecycle. |
| [AgentSet](concepts/agentset.md) | A team of seats: groups of claims, how they are named, and how changes to the set reach them. |
| [Seat dispatch](concepts/dispatch.md) | How to send work to a seat and read its outcome. |
| [PathLease](concepts/pathlease.md) | A claim on repository paths: patterns, conflicts, modes and the life of a lease. |
| [Change](concepts/change.md) | How planner and builder seats take a request through to Git commits. |
| [Verifier](concepts/verifier.md) | A cluster-scoped, digest-pinned verification Job image registered by operators. |
| [WorkflowRun](concepts/workflowrun.md) | How to sequence agent groups, validate handoffs, and land a tested Git commit. |
| [WorkflowBacklog](concepts/workflowbacklog.md) | How to reuse recipes and run an ordered queue of workflows, with optional Git checkpointing. |
| [WorkflowSchedule](concepts/workflowschedule.md) | How to run recurring or continuous recipe loops with cooldowns, backoff, history pruning, and output carry-forward. |
| [WorkflowDispatch](concepts/workflowdispatch.md) | How to fan out structured WorkflowRun step outputs into parallel WorkflowBacklogs across target AgentSets. |

## Architecture

| Document | Covers |
|---|---|
| [Binding](architecture/binding.md) | How the controller keeps a claim bound to a kagent Session. |
| [Leases](architecture/leases.md) | How the controller decides which leases are held, and how patterns are compared. |

The standards these documents follow are in
[CONTRIBUTING.md](../CONTRIBUTING.md#documentation-standards).

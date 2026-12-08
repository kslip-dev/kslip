# Building controllers and verifiers on kslip

This guide covers the operational contracts that matter when writing custom
controllers, scripts, recipes, or `Verifier` images on top of kslip.

## Gate on standard conditions

Read `status.conditions` rather than scraping free-text messages or assuming
custom readiness fields:

| Resource | Condition | Ready meaning |
|---|---|---|
| `AgentClaim` | `Bound=True` | Seat holds an active kagent Session. |
| `AgentSet` | `Ready=True` (`AllClaimsBound`) | Every declared seat exists and is bound. |
| `PathLease` | `Held=True` / `MergeReady=True` | Work may start (`Held`); work may merge (`MergeReady`). |
| `WorkflowRun` | `Ready=True` | Run succeeded; `Ready=False` reports the active or failure reason. |
| `WorkflowBacklog` | `Ready=True` | Backlog succeeded; `Ready=False` reports `Running`, `WaitingForRetry`, `Paused`, `ItemBlocked`, `InvalidRecipe`, `Canceled`, or `DeadlineExceeded`. |
| `WorkflowSchedule` | `Ready=True` | Schedule is `Running`, `Scheduled`, or `Completed`; `False` on `Suspended`, `InvalidSchedule`, or `InvalidRecipe`. |
| `WorkflowDispatch` | `Ready=True` | Dispatch is `Watching` or `AtCapacity`; `False` on `Suspended` or `InvalidDispatch`. |

```sh
kubectl --namespace team-a wait agentset/checkout-factory \
  --for=condition=Ready --timeout=120s
```

## Budget recipe instructions for repair and carry-forward context

When rendering a recipe for a [`WorkflowBacklog`](../concepts/workflowbacklog.md)
or [`WorkflowSchedule`](../concepts/workflowschedule.md), kslip appends
`\n\nRecipe inputs (JSON):\n` plus a JSON payload to every agent step's
`instructions` and enforces the **48 KiB** per-assignment prompt ceiling:

- For `WorkflowBacklog` repair and transient retries, the appended JSON includes
  `inputs`, `priorCandidate`, `priorDiagnostic`, and recent `priorAttempts`.
- For `WorkflowSchedule` cycles with `carryForwardOutput: true`, the appended
  JSON includes `priorCycle` with up to 4 KiB of the previous cycle's final
  step output.

When accumulating retry history or `priorCycle.output` would push a step's
rendered instructions past 48 KiB, kslip compacts carry-forward output, older
attempt records, and verbose diagnostics automatically while keeping declared
`inputs` intact. Only static instructions and declared inputs that alone exceed
48 KiB pause the backlog or schedule with `InvalidRecipe`. Keep base step
instructions focused and store large specifications in the repository or a
sidecar artifact so downstream `inputsFrom` payloads also stay comfortably
within the 48 KiB `Assignment` prompt limit.

Recipe `ConfigMap`s are bounded to 128 KiB per key, and each schema key
referenced by `output.schemaFrom` is bounded to 64 KiB.

## Share JSON Schemas between kagent and kslip

- Reference a single `ConfigMap` from both kagent
  `AgentTemplate.spec.outputSchemaFrom` and kslip step `output.schemaFrom`.
- Set `immutable: true` on both recipe `ConfigMap`s and any `schemaFrom`
  `ConfigMap`s referenced by `WorkflowBacklog` or `WorkflowSchedule` recipes.
  kslip hashes referenced schema content into `recipeDigest` so contracts
  cannot drift across attempts.
- Use self-contained Draft-07 JSON Schemas with all `$ref`s inlined; kslip
  compiles schemas offline and rejects external schema URLs.
- Model providers with strict structured-output mode often accept only a subset
  of JSON Schema (for example, omitting `pattern`, `minLength`, or `maxItems`).
  When a provider rejects those constraints at generation time, use the strict
  subset on the model call and let kslip's `output.schemaFrom` enforce the full
  Draft-07 contract on the returned object.

## Write fail-fast MCP dispatcher prompts

When a kagent `AgentTemplate` acts as a thin dispatcher in front of a
`RemoteMCPServer` (for example, a GitHub MCP server or an external coding/review
bridge), instruct the agent to:

1. Invoke the tool once per assignment and return its exact JSON payload
   without rewriting commit SHAs, scores, or verdicts.
2. Never retry in a loop or improvise work if the tool is missing or returns an
   error; instead stop immediately with a clear error message.

Failing fast prevents runaway token spend and lets kslip's own
`repairAttempts`, `infrastructureRetries`, and `failureBackoffSeconds` handle
recovery deterministically.

## Build multi-mode `Verifier` images

A single digest-pinned [`Verifier`](../concepts/verifier.md) image can serve
both repository-leased candidate verification and non-Git scheduled or
post-land checks:

- **Git candidate steps** (with `candidateBranch` and `commit`) receive
  `KSLIP_REPOSITORY`, `KSLIP_TARGET_BRANCH`, `KSLIP_BASE_COMMIT`,
  `KSLIP_CANDIDATE_BRANCH`, and `KSLIP_CANDIDATE_COMMIT`, plus
  `KSLIP_RUN_NAME`, `KSLIP_RUN_UID`, `KSLIP_STEP_NAME`, `KSLIP_INPUTS`,
  `KSLIP_PARAM_<NAME>`, and `KSLIP_INPUT_<NAME>`.
- **General verification steps** (without `candidateBranch` and `commit`) omit
  the five Git variables and pass `KSLIP_RUN_NAME`, `KSLIP_RUN_UID`,
  `KSLIP_STEP_NAME`, `KSLIP_INPUTS`, `KSLIP_PARAM_<NAME>`, and
  `KSLIP_INPUT_<NAME>`.
- Branch on a parameter such as `KSLIP_PARAM_MODE` (for example, `candidate`,
  `post-cycle`, or `acceptance`) to share one audited container across stages.
- Follow the exit code contract strictly:
  - **Exit `0`**: verification passed.
  - **Exit `1`**: candidate rejected (`VerificationRejected`). Write a concise
    single-line diagnostic to `/dev/termination-log` or emit a JSON report with
    `failures` on stdout; `WorkflowBacklog` passes that diagnostic into the next
    repair attempt's `priorAttempts`.
  - **Any other non-zero exit (such as `2`)**: infrastructure error
    (`VerificationInfrastructureError`), retried on the same candidate up to
    `verify.infrastructureRetries` without spending the builder's
    `repairAttempts`.

Because verifier Pods run unprivileged without mounted Kubernetes Secrets or
ServiceAccount tokens, access private APIs or Git repositories through an
operator-managed read-only in-cluster proxy or kslip's
[private candidate source fetcher](../install.md#isolate-verifier-pods-and-supply-private-candidates).
See [examples/github-pr-review/pr-gate-verifier/](../../examples/github-pr-review/pr-gate-verifier/)
and [config/samples/pubsub-verifier/](../../config/samples/pubsub-verifier/) for
complete verifier implementations.

## Classify failures and circuit-break stuck work

External watchdogs and controllers watching `WorkflowRun` and `WorkflowBacklog`
objects should separate product rejections from orchestration or infrastructure
faults:

- **Normal product rejections:** `VerificationRejected` and `GateRejected` mean
  the candidate failed tests or review. Let `WorkflowBacklog.items[].repairAttempts`
  feed diagnostics back to the builder.
- **Orchestration and infrastructure faults:** `InvalidRecipe`,
  `InvalidSchedule`, `InvalidDispatch`, `VerifierUnavailable`,
  `VerificationInfrastructureError`, `StopUnconfirmed`, and repeated
  `TargetAdvanced` failures point to configuration, verifier image, or cluster
  issues rather than a defect in the candidate code. Set
  `WorkflowBacklog.items[].transientRetries` (and `WorkflowDispatch.spec.transientRetries`)
  to absorb transient infrastructure errors with bounded backoff without
  consuming `repairAttempts`.
- **Circuit-breaking repeated rejections:** When a `WorkflowBacklog` repeats
  the same rejection signature across attempts — for example, a verifier or
  reviewer citing a file outside the item's leased `writes` — cancel the stuck
  backlog (`spec.cancel: true`), publish a new immutable recipe `ConfigMap`
  with widened `writes`, and create a fresh `WorkflowBacklog` rather than
  burning further retries.

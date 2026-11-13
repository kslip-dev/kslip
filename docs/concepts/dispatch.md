# Seat dispatch

The Slipway worker runs on Temporal and sends work to the kagent Session
bound to an [AgentClaim](agentclaim.md). Each seat has an inbox. The inbox
takes work in arrival order and sends one task at a time. It reads the
claim's current binding when sending new work.

## Assign work

Run the `Assign` workflow on the `slipway` task queue. Point the Temporal
CLI at the same server and namespace as the worker:

```sh
temporal workflow execute --type Assign --task-queue slipway \
  --input '{"seat":{"namespace":"team-a","claim":"checkout-builder-0"},"text":"Run the checkout tests."}'
```

The result includes the kagent Session ID and task ID when the assignment
reaches kagent. It reports the task state and the agent's text when available.
Structured results are returned in the `data` field.
A `failure` field describes a dispatch failure, such as a claim that does
not exist or a task that disappears.

When the task state is `input-required`, the inbox holds the seat for an
answer for up to 30 minutes. Run `Assign` with the same seat, the returned
`taskID`, and the answer in `text` to continue that task.

Canceling an `Assign` workflow stops the wait. The seat keeps any work its
inbox has received. The [Change workflow](change.md#submit-a-change)
stops its own assignments by default when it exits early.

Canceling a seat's inbox stops owned tasks before reporting their
outcomes. If an owned send is in progress, the inbox waits for the
activity and checks for any task kagent accepted. It reports a cleanup
error if it cannot confirm that the task stopped.

## Task updates

The worker reads the task from kagent to determine its state. By default it
polls. With [callbacks enabled](../install.md#enable-seat-dispatch), a kagent
notification wakes the inbox to read the task. The inbox still polls when a
notification does not arrive.

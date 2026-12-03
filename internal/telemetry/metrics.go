/*
Copyright The kslip Authors.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package telemetry

import (
	"context"
	"sync/atomic"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	semconv "go.opentelemetry.io/otel/semconv/v1.43.0"
)

const (
	meterName          = "github.com/kslip-dev/kslip"
	leaseModeExclusive = "Exclusive"
	leaseModeOrdered   = "Ordered"
)

var (
	workflowDurationBuckets = []float64{0.1, 0.5, 1, 2, 5, 10, 30, 60, 120, 300, 600, 1800, 3600, 7200}
	rpcDurationBuckets      = []float64{0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30}
	leaseWaitBuckets        = []float64{0.01, 0.05, 0.1, 0.25, 0.5, 1, 2, 5, 10, 30, 60, 120, 300, 600}
)

type instruments struct {
	agentClaimBindings   metric.Int64Counter
	agentClaimRebinds    metric.Int64Counter
	agentClaimRecoveries metric.Int64Counter
	agentSetClaimOps     metric.Int64Counter

	pathLeaseTransitions metric.Int64Counter
	pathLeaseWait        metric.Float64Histogram

	assignmentCompletions metric.Int64Counter
	assignmentDuration    metric.Float64Histogram

	changeCompletions metric.Int64Counter
	changeDuration    metric.Float64Histogram

	workflowRunCompletions metric.Int64Counter
	workflowRunDuration    metric.Float64Histogram
	workflowRunLeaseWait   metric.Float64Histogram

	workflowStepCompletions metric.Int64Counter
	workflowStepDuration    metric.Float64Histogram

	verifierAttempts        metric.Int64Counter
	verifierAttemptDuration metric.Float64Histogram

	backlogCompletions metric.Int64Counter
	backlogDuration    metric.Float64Histogram
	backlogRetries     metric.Int64Counter

	scheduleCycles        metric.Int64Counter
	scheduleCycleDuration metric.Float64Histogram

	dispatchRuns  metric.Int64Counter
	dispatchItems metric.Int64Counter

	kagentSessionDuration metric.Float64Histogram
}

var currentInstruments atomic.Pointer[instruments]

func init() {
	SetMeterProvider(otel.GetMeterProvider())
}

// SetMeterProvider rebuilds the controller metric instruments against mp.
func SetMeterProvider(mp metric.MeterProvider) {
	if mp == nil {
		mp = otel.GetMeterProvider()
	}
	meter := mp.Meter(meterName)
	inst := &instruments{}

	inst.agentClaimBindings, _ = meter.Int64Counter("kslip.agentclaim.bindings",
		metric.WithUnit("{binding}"),
		metric.WithDescription("AgentClaim Session bindings by outcome."))
	inst.agentClaimRebinds, _ = meter.Int64Counter("kslip.agentclaim.rebinds",
		metric.WithUnit("{rebind}"),
		metric.WithDescription("AgentClaim Session replacements and resets by cause."))
	inst.agentClaimRecoveries, _ = meter.Int64Counter("kslip.agentclaim.recoveries",
		metric.WithUnit("{recovery}"),
		metric.WithDescription("Crashed AgentClaim Session snapshot recoveries by outcome."))
	inst.agentSetClaimOps, _ = meter.Int64Counter("kslip.agentset.claim.operations",
		metric.WithUnit("{operation}"),
		metric.WithDescription("AgentSet claim lifecycle operations by action."))

	inst.pathLeaseTransitions, _ = meter.Int64Counter("kslip.pathlease.transitions",
		metric.WithUnit("{transition}"),
		metric.WithDescription("PathLease phase transitions by phase and mode."))
	inst.pathLeaseWait, _ = meter.Float64Histogram("kslip.pathlease.wait.duration",
		metric.WithUnit("s"),
		metric.WithDescription("Time from PathLease creation until it first enters Held."),
		metric.WithExplicitBucketBoundaries(leaseWaitBuckets...))

	inst.assignmentCompletions, _ = meter.Int64Counter("kslip.assignment.completions",
		metric.WithUnit("{assignment}"),
		metric.WithDescription("Completed Assignments by terminal phase and bounded reason."))
	inst.assignmentDuration, _ = meter.Float64Histogram("kslip.assignment.duration",
		metric.WithUnit("s"),
		metric.WithDescription("Duration from Assignment creation to terminal phase."),
		metric.WithExplicitBucketBoundaries(workflowDurationBuckets...))

	inst.changeCompletions, _ = meter.Int64Counter("kslip.change.completions",
		metric.WithUnit("{change}"),
		metric.WithDescription("Completed Changes by terminal phase and bounded reason."))
	inst.changeDuration, _ = meter.Float64Histogram("kslip.change.duration",
		metric.WithUnit("s"),
		metric.WithDescription("Duration from Change creation to terminal phase."),
		metric.WithExplicitBucketBoundaries(workflowDurationBuckets...))

	inst.workflowRunCompletions, _ = meter.Int64Counter("kslip.workflow.run.completions",
		metric.WithUnit("{run}"),
		metric.WithDescription("Completed WorkflowRuns by terminal phase and bounded reason."))
	inst.workflowRunDuration, _ = meter.Float64Histogram("kslip.workflow.run.duration",
		metric.WithUnit("s"),
		metric.WithDescription("Duration from WorkflowRun start to completion."),
		metric.WithExplicitBucketBoundaries(workflowDurationBuckets...))
	inst.workflowRunLeaseWait, _ = meter.Float64Histogram("kslip.workflow.run.lease.wait.duration",
		metric.WithUnit("s"),
		metric.WithDescription("Time a WorkflowRun waits to acquire its run-wide PathLease."),
		metric.WithExplicitBucketBoundaries(leaseWaitBuckets...))

	inst.workflowStepCompletions, _ = meter.Int64Counter("kslip.workflow.step.completions",
		metric.WithUnit("{step}"),
		metric.WithDescription("Completed WorkflowRun steps by kind, phase, and bounded reason."))
	inst.workflowStepDuration, _ = meter.Float64Histogram("kslip.workflow.step.duration",
		metric.WithUnit("s"),
		metric.WithDescription("Duration from WorkflowRun step start to completion."),
		metric.WithExplicitBucketBoundaries(workflowDurationBuckets...))

	inst.verifierAttempts, _ = meter.Int64Counter("kslip.verifier.attempts",
		metric.WithUnit("{attempt}"),
		metric.WithDescription("Verifier Job attempts by verdict outcome and verification kind."))
	inst.verifierAttemptDuration, _ = meter.Float64Histogram("kslip.verifier.attempt.duration",
		metric.WithUnit("s"),
		metric.WithDescription("Duration of each verifier Job attempt."),
		metric.WithExplicitBucketBoundaries(workflowDurationBuckets...))

	inst.backlogCompletions, _ = meter.Int64Counter("kslip.workflow.backlog.completions",
		metric.WithUnit("{backlog}"),
		metric.WithDescription("WorkflowBacklog terminal and paused outcomes by phase and bounded reason."))
	inst.backlogDuration, _ = meter.Float64Histogram("kslip.workflow.backlog.duration",
		metric.WithUnit("s"),
		metric.WithDescription("Duration from WorkflowBacklog start to terminal phase."),
		metric.WithExplicitBucketBoundaries(workflowDurationBuckets...))
	inst.backlogRetries, _ = meter.Int64Counter("kslip.workflow.backlog.retries",
		metric.WithUnit("{retry}"),
		metric.WithDescription("WorkflowBacklog item retries by retry budget kind and bounded reason."))

	inst.scheduleCycles, _ = meter.Int64Counter("kslip.workflow.schedule.cycles",
		metric.WithUnit("{cycle}"),
		metric.WithDescription("Completed WorkflowSchedule cycles by mode, phase, and bounded reason."))
	inst.scheduleCycleDuration, _ = meter.Float64Histogram("kslip.workflow.schedule.cycle.duration",
		metric.WithUnit("s"),
		metric.WithDescription("Duration of completed WorkflowSchedule cycles."),
		metric.WithExplicitBucketBoundaries(workflowDurationBuckets...))

	inst.dispatchRuns, _ = meter.Int64Counter("kslip.workflow.dispatch.runs",
		metric.WithUnit("{run}"),
		metric.WithDescription("Source WorkflowRuns processed by WorkflowDispatch by outcome."))
	inst.dispatchItems, _ = meter.Int64Counter("kslip.workflow.dispatch.items",
		metric.WithUnit("{item}"),
		metric.WithDescription("Items evaluated by WorkflowDispatch by outcome and skip reason."))

	inst.kagentSessionDuration, _ = meter.Float64Histogram("kslip.kagent.session.request.duration",
		metric.WithUnit("s"),
		metric.WithDescription("Duration of kagent Session RPCs by operation and optional error.type."),
		metric.WithExplicitBucketBoundaries(rpcDurationBuckets...))

	currentInstruments.Store(inst)
}

func inst() *instruments {
	return currentInstruments.Load()
}

// RecordAgentClaimBinding records a completed or failed Session binding.
func RecordAgentClaimBinding(ctx context.Context, outcome string) {
	inst().agentClaimBindings.Add(ctx, 1, metric.WithAttributes(attribute.String("outcome", outcome)))
}

// RecordAgentClaimRebind records a Session replacement or reset by cause.
func RecordAgentClaimRebind(ctx context.Context, reason string) {
	inst().agentClaimRebinds.Add(ctx, 1, metric.WithAttributes(attribute.String("reason", reason)))
}

// RecordAgentClaimRecovery records a crashed Session snapshot recovery attempt.
func RecordAgentClaimRecovery(ctx context.Context, outcome string) {
	inst().agentClaimRecoveries.Add(ctx, 1, metric.WithAttributes(attribute.String("outcome", outcome)))
}

// RecordAgentSetClaimOp records an AgentSet claim lifecycle action.
func RecordAgentSetClaimOp(ctx context.Context, action string) {
	inst().agentSetClaimOps.Add(ctx, 1, metric.WithAttributes(attribute.String("action", action)))
}

// RecordPathLeaseTransition records a PathLease phase transition.
func RecordPathLeaseTransition(ctx context.Context, phase, mode string) {
	inst().pathLeaseTransitions.Add(ctx, 1, metric.WithAttributes(
		attribute.String("phase", phase),
		attribute.String("mode", normalizeLeaseMode(mode)),
	))
}

// RecordPathLeaseWait records how long a PathLease waited before first becoming Held.
func RecordPathLeaseWait(ctx context.Context, mode string, wait time.Duration) {
	inst().pathLeaseWait.Record(ctx, max(0.0, wait.Seconds()), metric.WithAttributes(
		attribute.String("mode", normalizeLeaseMode(mode)),
	))
}

// RecordAssignmentCompleted records a terminal Assignment outcome and duration.
func RecordAssignmentCompleted(ctx context.Context, phase, reason string, duration time.Duration) {
	inst().assignmentCompletions.Add(ctx, 1, metric.WithAttributes(
		attribute.String("phase", phase),
		attribute.String("reason", normalizeReason(reason)),
	))
	if duration >= 0 {
		inst().assignmentDuration.Record(ctx, duration.Seconds(), metric.WithAttributes(
			attribute.String("phase", phase),
		))
	}
}

// RecordChangeCompleted records a terminal Change outcome and duration.
func RecordChangeCompleted(ctx context.Context, phase, reason string, duration time.Duration) {
	inst().changeCompletions.Add(ctx, 1, metric.WithAttributes(
		attribute.String("phase", phase),
		attribute.String("reason", normalizeReason(reason)),
	))
	if duration >= 0 {
		inst().changeDuration.Record(ctx, duration.Seconds(), metric.WithAttributes(
			attribute.String("phase", phase),
		))
	}
}

// RecordWorkflowRunCompleted records a terminal WorkflowRun outcome and duration.
func RecordWorkflowRunCompleted(ctx context.Context, phase, reason string, duration time.Duration) {
	inst().workflowRunCompletions.Add(ctx, 1, metric.WithAttributes(
		attribute.String("phase", phase),
		attribute.String("reason", normalizeReason(reason)),
	))
	if duration >= 0 {
		inst().workflowRunDuration.Record(ctx, duration.Seconds(), metric.WithAttributes(
			attribute.String("phase", phase),
		))
	}
}

// RecordWorkflowRunLeaseWait records how long a WorkflowRun waited to acquire its run-wide lease.
func RecordWorkflowRunLeaseWait(ctx context.Context, leaseKind string, wait time.Duration) {
	inst().workflowRunLeaseWait.Record(ctx, max(0.0, wait.Seconds()), metric.WithAttributes(
		attribute.String("lease_kind", leaseKind),
	))
}

// RecordWorkflowStepCompleted records a terminal WorkflowStep outcome and duration.
func RecordWorkflowStepCompleted(ctx context.Context, kind, phase, reason string, duration time.Duration) {
	inst().workflowStepCompletions.Add(ctx, 1, metric.WithAttributes(
		attribute.String("kind", kind),
		attribute.String("phase", phase),
		attribute.String("reason", normalizeReason(reason)),
	))
	if duration >= 0 {
		inst().workflowStepDuration.Record(ctx, duration.Seconds(), metric.WithAttributes(
			attribute.String("kind", kind),
			attribute.String("phase", phase),
		))
	}
}

// RecordVerifierAttempt records a verifier Job attempt verdict and duration.
func RecordVerifierAttempt(ctx context.Context, outcome, kind string, duration time.Duration) {
	attrs := metric.WithAttributes(
		attribute.String("outcome", outcome),
		attribute.String("kind", kind),
	)
	inst().verifierAttempts.Add(ctx, 1, attrs)
	if duration >= 0 {
		inst().verifierAttemptDuration.Record(ctx, duration.Seconds(), attrs)
	}
}

// RecordWorkflowBacklogCompleted records a WorkflowBacklog terminal or paused outcome.
func RecordWorkflowBacklogCompleted(ctx context.Context, phase, reason string, duration time.Duration) {
	inst().backlogCompletions.Add(ctx, 1, metric.WithAttributes(
		attribute.String("phase", phase),
		attribute.String("reason", normalizeReason(reason)),
	))
	if duration >= 0 {
		inst().backlogDuration.Record(ctx, duration.Seconds(), metric.WithAttributes(
			attribute.String("phase", phase),
		))
	}
}

// RecordWorkflowBacklogRetry records a WorkflowBacklog item retry by budget kind.
func RecordWorkflowBacklogRetry(ctx context.Context, retryKind, reason string) {
	inst().backlogRetries.Add(ctx, 1, metric.WithAttributes(
		attribute.String("retry_kind", retryKind),
		attribute.String("reason", normalizeReason(reason)),
	))
}

// RecordWorkflowScheduleCycle records a completed WorkflowSchedule cycle and duration.
func RecordWorkflowScheduleCycle(ctx context.Context, mode, phase, reason string, duration time.Duration) {
	if mode == "" {
		mode = "Interval"
	}
	inst().scheduleCycles.Add(ctx, 1, metric.WithAttributes(
		attribute.String("mode", mode),
		attribute.String("phase", phase),
		attribute.String("reason", normalizeReason(reason)),
	))
	if duration >= 0 {
		inst().scheduleCycleDuration.Record(ctx, duration.Seconds(), metric.WithAttributes(
			attribute.String("mode", mode),
			attribute.String("phase", phase),
		))
	}
}

// RecordWorkflowDispatchRun records a source WorkflowRun evaluated by WorkflowDispatch.
func RecordWorkflowDispatchRun(ctx context.Context, outcome string) {
	inst().dispatchRuns.Add(ctx, 1, metric.WithAttributes(attribute.String("outcome", outcome)))
}

// RecordWorkflowDispatchItem records a WorkflowDispatch item decision.
func RecordWorkflowDispatchItem(ctx context.Context, outcome, skipReason string) {
	inst().dispatchItems.Add(ctx, 1, metric.WithAttributes(
		attribute.String("outcome", outcome),
		attribute.String("skip_reason", skipReason),
	))
}

// RecordKagentSessionRequest records a kagent Session RPC duration with optional error.type.
func RecordKagentSessionRequest(ctx context.Context, operation, errorType string, duration time.Duration) {
	attrs := []attribute.KeyValue{attribute.String("operation", operation)}
	if errorType != "" {
		attrs = append(attrs, semconv.ErrorTypeKey.String(errorType))
	}
	inst().kagentSessionDuration.Record(ctx, max(0.0, duration.Seconds()), metric.WithAttributes(attrs...))
}

func normalizeLeaseMode(mode string) string {
	switch mode {
	case leaseModeExclusive, leaseModeOrdered:
		return mode
	default:
		return leaseModeOrdered
	}
}

// knownReasons bounds the reason attribute cardinality to documented controller reasons.
var knownReasons = map[string]struct{}{
	"Completed": {}, "Verified": {}, "Landed": {}, "AlreadyLanded": {}, "Canceled": {},
	"TimedOut": {}, "DeadlineExceeded": {}, "InputTimedOut": {}, "WorkflowStopped": {},
	"WorkflowLost": {}, "InvalidWorkflow": {}, "InvalidInputs": {}, "InvalidResult": {},
	"InvalidGroup": {}, "InvalidCredentials": {}, "InvalidChange": {}, "InvalidPlan": {},
	"InvalidBacklog": {}, "InvalidRecipe": {}, "InvalidWorkflowRun": {}, "RecipeChanged": {},
	"ItemBlocked": {}, "GateRejected": {}, "VerificationRejected": {}, "VerificationMismatch": {},
	"VerificationInfrastructureError": {}, "VerificationLost": {}, "VerifierUnavailable": {},
	"TargetAdvanced": {}, "TargetMissing": {}, "CandidateChanged": {}, "CandidateUnchanged": {},
	"OutsideLease": {}, "LeaseLost": {}, "RunLost": {}, "AssignmentLost": {}, "AssignmentFailed": {},
	"AssignmentWaitingForInput": {}, "SessionLost": {}, "ClaimLost": {}, "TaskLost": {},
	"SendRejected": {}, "ReplyRejected": {}, "ResultTooLarge": {},
	"COMPLETED": {}, "FAILED": {}, "REJECTED": {}, "CANCELED": {}, "INPUT_REQUIRED": {}, "AUTH_REQUIRED": {},
	"Succeeded": {}, "Failed": {},
}

func normalizeReason(reason string) string {
	if reason == "" {
		return "Unknown"
	}
	if _, ok := knownReasons[reason]; ok {
		return reason
	}
	return "Other"
}

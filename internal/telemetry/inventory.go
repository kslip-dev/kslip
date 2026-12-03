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

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1 "github.com/kslip-dev/kslip/api/v1alpha1"
)

// RegisterInventoryMetrics registers asynchronous OpenTelemetry ObservableGauges
// backed by the manager's local informer cache so current cluster inventory is reported
// without issuing Kubernetes API requests or leaking series on deletion.
func RegisterInventoryMetrics(mp metric.MeterProvider, cache client.Reader) (metric.Registration, error) {
	if mp == nil || cache == nil {
		return nil, nil
	}
	meter := mp.Meter(meterName)

	claimsGauge, err := meter.Int64ObservableGauge("kslip.agentclaims",
		metric.WithUnit("{claim}"),
		metric.WithDescription("Current AgentClaims in the cluster by phase."))
	if err != nil {
		return nil, err
	}
	replicasGauge, err := meter.Int64ObservableGauge("kslip.agentset.replicas",
		metric.WithUnit("{replica}"),
		metric.WithDescription("Total desired and bound AgentClaim replicas across AgentSets."))
	if err != nil {
		return nil, err
	}
	assignmentsGauge, err := meter.Int64ObservableGauge("kslip.assignments",
		metric.WithUnit("{assignment}"),
		metric.WithDescription("Current Assignments in the cluster by phase."))
	if err != nil {
		return nil, err
	}
	leasesGauge, err := meter.Int64ObservableGauge("kslip.pathleases",
		metric.WithUnit("{lease}"),
		metric.WithDescription("Current PathLeases in the cluster by phase and mode."))
	if err != nil {
		return nil, err
	}
	changesGauge, err := meter.Int64ObservableGauge("kslip.changes",
		metric.WithUnit("{change}"),
		metric.WithDescription("Current Changes in the cluster by phase."))
	if err != nil {
		return nil, err
	}
	runsGauge, err := meter.Int64ObservableGauge("kslip.workflow.runs",
		metric.WithUnit("{run}"),
		metric.WithDescription("Current WorkflowRuns in the cluster by phase."))
	if err != nil {
		return nil, err
	}
	backlogsGauge, err := meter.Int64ObservableGauge("kslip.workflow.backlogs",
		metric.WithUnit("{backlog}"),
		metric.WithDescription("Current WorkflowBacklogs in the cluster by phase."))
	if err != nil {
		return nil, err
	}
	schedulesGauge, err := meter.Int64ObservableGauge("kslip.workflow.schedules",
		metric.WithUnit("{schedule}"),
		metric.WithDescription("Current WorkflowSchedules in the cluster by state."))
	if err != nil {
		return nil, err
	}
	dispatchesGauge, err := meter.Int64ObservableGauge("kslip.workflow.dispatches",
		metric.WithUnit("{dispatch}"),
		metric.WithDescription("Current WorkflowDispatches in the cluster by state."))
	if err != nil {
		return nil, err
	}

	return meter.RegisterCallback(func(ctx context.Context, o metric.Observer) error {
		observeAgentClaims(ctx, cache, o, claimsGauge)
		observeAgentSets(ctx, cache, o, replicasGauge)
		observeAssignments(ctx, cache, o, assignmentsGauge)
		observePathLeases(ctx, cache, o, leasesGauge)
		observeChanges(ctx, cache, o, changesGauge)
		observeWorkflowRuns(ctx, cache, o, runsGauge)
		observeWorkflowBacklogs(ctx, cache, o, backlogsGauge)
		observeWorkflowSchedules(ctx, cache, o, schedulesGauge)
		observeWorkflowDispatches(ctx, cache, o, dispatchesGauge)
		return nil
	},
		claimsGauge, replicasGauge, assignmentsGauge, leasesGauge,
		changesGauge, runsGauge, backlogsGauge, schedulesGauge, dispatchesGauge,
	)
}

func observeAgentClaims(ctx context.Context, cache client.Reader, o metric.Observer, g metric.Int64ObservableGauge) {
	var list v1.AgentClaimList
	if err := cache.List(ctx, &list); err != nil {
		return
	}
	counts := map[v1.AgentClaimPhase]int64{
		v1.AgentClaimPending: 0,
		v1.AgentClaimBound:   0,
	}
	for i := range list.Items {
		phase := list.Items[i].Status.Phase
		if phase == "" {
			phase = v1.AgentClaimPending
		}
		counts[phase]++
	}
	for phase, count := range counts {
		o.ObserveInt64(g, count, metric.WithAttributes(attribute.String("phase", string(phase))))
	}
}

func observeAgentSets(ctx context.Context, cache client.Reader, o metric.Observer, g metric.Int64ObservableGauge) {
	var list v1.AgentSetList
	if err := cache.List(ctx, &list); err != nil {
		return
	}
	var desired, bound int64
	for i := range list.Items {
		desired += int64(list.Items[i].Status.Replicas)
		bound += int64(list.Items[i].Status.BoundReplicas)
	}
	o.ObserveInt64(g, desired, metric.WithAttributes(attribute.String("state", "desired")))
	o.ObserveInt64(g, bound, metric.WithAttributes(attribute.String("state", "bound")))
}

func observeAssignments(ctx context.Context, cache client.Reader, o metric.Observer, g metric.Int64ObservableGauge) {
	var list v1.AssignmentList
	if err := cache.List(ctx, &list); err != nil {
		return
	}
	counts := map[v1.AssignmentPhase]int64{
		v1.AssignmentPending:       0,
		v1.AssignmentSending:       0,
		v1.AssignmentRunning:       0,
		v1.AssignmentInputRequired: 0,
		v1.AssignmentAuthRequired:  0,
		v1.AssignmentStopping:      0,
		v1.AssignmentSucceeded:     0,
		v1.AssignmentFailed:        0,
		v1.AssignmentCanceled:      0,
	}
	for i := range list.Items {
		phase := list.Items[i].Status.Phase
		if phase == "" {
			phase = v1.AssignmentPending
		}
		counts[phase]++
	}
	for phase, count := range counts {
		o.ObserveInt64(g, count, metric.WithAttributes(attribute.String("phase", string(phase))))
	}
}

func observePathLeases(ctx context.Context, cache client.Reader, o metric.Observer, g metric.Int64ObservableGauge) {
	var list v1.PathLeaseList
	if err := cache.List(ctx, &list); err != nil {
		return
	}
	type key struct {
		phase v1.PathLeasePhase
		mode  string
	}
	counts := map[key]int64{
		{v1.PathLeasePending, leaseModeExclusive}: 0, {v1.PathLeasePending, leaseModeOrdered}: 0,
		{v1.PathLeaseHeld, leaseModeExclusive}: 0, {v1.PathLeaseHeld, leaseModeOrdered}: 0,
		{v1.PathLeaseExpired, leaseModeExclusive}: 0, {v1.PathLeaseExpired, leaseModeOrdered}: 0,
	}
	for i := range list.Items {
		phase := list.Items[i].Status.Phase
		if phase == "" {
			phase = v1.PathLeasePending
		}
		counts[key{phase: phase, mode: normalizeLeaseMode(string(list.Items[i].Spec.Mode))}]++
	}
	for k, count := range counts {
		o.ObserveInt64(g, count, metric.WithAttributes(
			attribute.String("phase", string(k.phase)),
			attribute.String("mode", k.mode),
		))
	}
}

func observeChanges(ctx context.Context, cache client.Reader, o metric.Observer, g metric.Int64ObservableGauge) {
	var list v1.ChangeList
	if err := cache.List(ctx, &list); err != nil {
		return
	}
	counts := map[v1.ChangePhase]int64{
		v1.ChangePending:   0,
		v1.ChangePlanning:  0,
		v1.ChangeBuilding:  0,
		v1.ChangeStopping:  0,
		v1.ChangeSucceeded: 0,
		v1.ChangeFailed:    0,
		v1.ChangeCanceled:  0,
	}
	for i := range list.Items {
		phase := list.Items[i].Status.Phase
		if phase == "" {
			phase = v1.ChangePending
		}
		counts[phase]++
	}
	for phase, count := range counts {
		o.ObserveInt64(g, count, metric.WithAttributes(attribute.String("phase", string(phase))))
	}
}

func observeWorkflowRuns(ctx context.Context, cache client.Reader, o metric.Observer, g metric.Int64ObservableGauge) {
	var list v1.WorkflowRunList
	if err := cache.List(ctx, &list); err != nil {
		return
	}
	counts := map[v1.WorkflowRunPhase]int64{
		v1.WorkflowRunPending:   0,
		v1.WorkflowRunRunning:   0,
		v1.WorkflowRunStopping:  0,
		v1.WorkflowRunSucceeded: 0,
		v1.WorkflowRunFailed:    0,
		v1.WorkflowRunCanceled:  0,
	}
	for i := range list.Items {
		phase := list.Items[i].Status.Phase
		if phase == "" {
			phase = v1.WorkflowRunPending
		}
		counts[phase]++
	}
	for phase, count := range counts {
		o.ObserveInt64(g, count, metric.WithAttributes(attribute.String("phase", string(phase))))
	}
}

func observeWorkflowBacklogs(ctx context.Context, cache client.Reader, o metric.Observer, g metric.Int64ObservableGauge) {
	var list v1.WorkflowBacklogList
	if err := cache.List(ctx, &list); err != nil {
		return
	}
	counts := map[string]int64{
		v1.BacklogRunning:   0,
		v1.BacklogPaused:    0,
		v1.BacklogStopping:  0,
		v1.BacklogSucceeded: 0,
		v1.BacklogCanceled:  0,
		v1.BacklogTimedOut:  0,
	}
	for i := range list.Items {
		phase := list.Items[i].Status.Phase
		if phase == "" {
			phase = v1.BacklogRunning
		}
		counts[phase]++
	}
	for phase, count := range counts {
		o.ObserveInt64(g, count, metric.WithAttributes(attribute.String("phase", phase)))
	}
}

func observeWorkflowSchedules(ctx context.Context, cache client.Reader, o metric.Observer, g metric.Int64ObservableGauge) {
	var list v1.WorkflowScheduleList
	if err := cache.List(ctx, &list); err != nil {
		return
	}
	var active, suspended int64
	for i := range list.Items {
		if list.Items[i].Spec.Suspend {
			suspended++
		} else {
			active++
		}
	}
	o.ObserveInt64(g, active, metric.WithAttributes(attribute.String("state", "active")))
	o.ObserveInt64(g, suspended, metric.WithAttributes(attribute.String("state", "suspended")))
}

func observeWorkflowDispatches(ctx context.Context, cache client.Reader, o metric.Observer, g metric.Int64ObservableGauge) {
	var list v1.WorkflowDispatchList
	if err := cache.List(ctx, &list); err != nil {
		return
	}
	var active, suspended int64
	for i := range list.Items {
		if list.Items[i].Spec.Suspend {
			suspended++
		} else {
			active++
		}
	}
	o.ObserveInt64(g, active, metric.WithAttributes(attribute.String("state", "active")))
	o.ObserveInt64(g, suspended, metric.WithAttributes(attribute.String("state", "suspended")))
}

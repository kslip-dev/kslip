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

// Package backlog runs an ordered list of recipes as ordinary WorkflowRuns.
package backlog

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/validation"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	v1 "github.com/kslip-dev/kslip/api/v1alpha1"
	"github.com/kslip-dev/kslip/internal/change"
	"github.com/kslip-dev/kslip/internal/telemetry"
)

const (
	backlogFinalizer        = "kslip.dev/workflowbacklog"
	runFinalizer            = "kslip.dev/backlog-run"
	reconcileSoon           = time.Millisecond
	waitInterval            = 5 * time.Second
	defaultTransientBackoff = 30 * time.Second
)

// Reconciler advances one child at a time and records its outcome before advancing.
type Reconciler struct {
	client.Client
	APIReader client.Reader
	Now       func() time.Time
}

func (r *Reconciler) now() time.Time {
	if r.Now != nil {
		return r.Now()
	}
	return time.Now()
}

type backlogState struct {
	*Reconciler
	backlog *v1.WorkflowBacklog
}

var errStopping = errors.New("backlog is stopping")

// +kubebuilder:rbac:groups=kslip.dev,resources=workflowbacklogs,verbs=get;list;watch;update;patch
// +kubebuilder:rbac:groups=kslip.dev,resources=workflowbacklogs/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=kslip.dev,resources=workflowbacklogs/finalizers,verbs=update
// +kubebuilder:rbac:groups=kslip.dev,resources=workflowruns,verbs=create

// SetupWithManager watches backlogs and their owned WorkflowRuns.
func (r *Reconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).For(&v1.WorkflowBacklog{}).Owns(&v1.WorkflowRun{}).Complete(r)
}

func (r *Reconciler) reader() client.Reader {
	if r.APIReader != nil {
		return r.APIReader
	}
	return r.Client
}

// Reconcile advances a backlog using the latest durable progress.
func (r *Reconciler) Reconcile(ctx context.Context, request ctrl.Request) (ctrl.Result, error) {
	object := &v1.WorkflowBacklog{}
	if err := r.reader().Get(ctx, request.NamespacedName, object); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	if terminal(object.Status.Phase) {
		if !object.DeletionTimestamp.IsZero() && controllerutil.RemoveFinalizer(object, backlogFinalizer) {
			return ctrl.Result{}, r.Update(ctx, object)
		}
		return ctrl.Result{}, nil
	}
	if !controllerutil.ContainsFinalizer(object, backlogFinalizer) {
		if !object.DeletionTimestamp.IsZero() {
			return ctrl.Result{}, nil
		}
		controllerutil.AddFinalizer(object, backlogFinalizer)
		return soon(), r.Update(ctx, object)
	}
	stored := object.Status.DeepCopy()
	object.Status.ObservedGeneration = object.Generation
	result, err := (backlogState{Reconciler: r, backlog: object}).advance(ctx)
	syncReadyCondition(object)
	if !equality.Semantic.DeepEqual(stored, &object.Status) {
		updateErr := r.Status().Update(ctx, object)
		if updateErr == nil {
			recordBacklogMetrics(ctx, object, stored)
		}
		err = errors.Join(err, updateErr)
	}
	return result, err
}

func recordBacklogMetrics(ctx context.Context, backlog *v1.WorkflowBacklog, previous *v1.WorkflowBacklogStatus) {
	if previous.Phase != backlog.Status.Phase {
		switch backlog.Status.Phase {
		case v1.BacklogSucceeded, v1.BacklogCanceled, v1.BacklogTimedOut:
			dur := time.Duration(-1)
			if backlog.Status.FinishedAt != nil {
				if backlog.Status.StartedAt != nil {
					dur = max(0, backlog.Status.FinishedAt.Sub(backlog.Status.StartedAt.Time))
				} else if !backlog.CreationTimestamp.IsZero() {
					dur = max(0, backlog.Status.FinishedAt.Sub(backlog.CreationTimestamp.Time))
				}
			}
			telemetry.RecordWorkflowBacklogCompleted(ctx, backlog.Status.Phase, backlog.Status.Reason, dur)
		case v1.BacklogPaused:
			telemetry.RecordWorkflowBacklogCompleted(ctx, backlog.Status.Phase, backlog.Status.Reason, -1)
		}
	}
	if len(backlog.Status.Items) > 0 && len(backlog.Status.Items) == len(previous.Items) {
		currItem := backlog.Status.Items[len(backlog.Status.Items)-1]
		prevItem := previous.Items[len(previous.Items)-1]
		if len(currItem.Attempts) == len(prevItem.Attempts)+1 && len(prevItem.Attempts) > 0 {
			last := prevItem.Attempts[len(prevItem.Attempts)-1]
			switch {
			case last.Reason == reasonTargetAdvanced:
				telemetry.RecordWorkflowBacklogRetry(ctx, "target_advanced", last.Reason)
			case repairableRejection(last.Reason):
				telemetry.RecordWorkflowBacklogRetry(ctx, "repair", last.Reason)
			case transientFailure(&last):
				telemetry.RecordWorkflowBacklogRetry(ctx, "transient", last.Reason)
			}
		}
	}
}

func (s backlogState) advance(ctx context.Context) (ctrl.Result, error) {
	b := s.backlog
	if b.Status.Phase == v1.BacklogStopping {
		return s.stop(ctx)
	}
	switch {
	case b.Spec.Cancel || !b.DeletionTimestamp.IsZero():
		b.Status.Phase, b.Status.Reason = v1.BacklogStopping, "Canceled"
		b.Status.NextRetryAt = nil
		return soon(), nil
	case b.Status.Deadline != nil && !s.now().Before(b.Status.Deadline.Time):
		b.Status.Phase, b.Status.Reason = v1.BacklogStopping, reasonDeadlineExceeded
		b.Status.NextRetryAt = nil
		return soon(), nil
	case b.Status.Phase == v1.BacklogPaused:
		return s.wait(), nil
	case b.Status.Deadline == nil:
		if err := validateBacklog(b.Spec); err != nil {
			return s.pause("InvalidBacklog", err), nil
		}
		b.Status.Deadline = new(metav1.NewTime(b.CreationTimestamp.Add(time.Duration(b.Spec.TimeoutSeconds) * time.Second)))
		b.Status.Phase = v1.BacklogRunning
		b.Status.StartedAt = new(metav1.NewTime(s.now()))
		return soon(), nil
	}

	current, attempt := s.current()
	switch {
	case attempt == nil:
		return s.plan(ctx, 0, nil, "")
	case !attempt.Phase.Terminal():
		return s.observe(ctx, current, attempt, true)
	default:
		return s.advanceAfterRun(ctx, current, attempt)
	}
}

func validateBacklog(spec v1.WorkflowBacklogSpec) error {
	hasRepo := spec.Repository != ""
	hasBranch := spec.TargetBranch != ""
	hasScope := spec.Scope != ""
	if hasRepo != hasBranch {
		return errors.New("repository and targetBranch must be set together")
	}
	if hasScope && hasRepo {
		return errors.New("set at most one of scope and repository")
	}
	if spec.GitCredentialsSecretRef != nil && !hasRepo {
		return errors.New("gitCredentialsSecretRef requires repository")
	}
	if hasScope && (len(spec.Scope) > 253 || !scopeKeyPattern.MatchString(spec.Scope)) {
		return errors.New("scope must be a domain/path key without a scheme")
	}
	if hasRepo {
		if _, err := change.RepositoryKey(spec.Repository); err != nil {
			return err
		}
		if err := change.ValidateBranch(spec.TargetBranch); err != nil {
			return err
		}
	}
	if bad := validation.IsDNS1123Subdomain(spec.AgentSet); len(bad) != 0 {
		return fmt.Errorf("agentSet: %s", strings.Join(bad, ", "))
	}
	if len(spec.Items) < 1 || len(spec.Items) > 32 || spec.TimeoutSeconds < 1 || spec.TimeoutSeconds > 86400 {
		return errors.New("a backlog needs one to 32 items and a timeout from 1 second to 24 hours")
	}
	names := make(map[string]bool, len(spec.Items))
	for _, item := range spec.Items {
		if names[item.Name] || len(validation.IsDNS1123Label(item.Name)) != 0 {
			return fmt.Errorf("invalid or repeated item name %q", item.Name)
		}
		if err := validateBacklogItem(item, hasRepo || hasScope); err != nil {
			return fmt.Errorf("item %q: %w", item.Name, err)
		}
		names[item.Name] = true
	}
	return nil
}

func validateBacklogItem(item v1.WorkflowBacklogItem, hasLeaseTarget bool) error {
	if item.RepairAttempts < 0 || item.RepairAttempts > 3 {
		return errors.New("repairAttempts must be between 0 and 3")
	}
	if item.TransientRetries < 0 || item.TransientRetries > 5 {
		return errors.New("transientRetries must be between 0 and 5")
	}
	if item.TransientBackoffSeconds != nil && (*item.TransientBackoffSeconds < 0 || *item.TransientBackoffSeconds > 600) {
		return errors.New("transientBackoffSeconds must be between 0 and 600")
	}
	if item.Lease == nil {
		return nil
	}
	if !hasLeaseTarget {
		return errors.New("lease override requires repository or scope")
	}
	if item.Lease.Mode != "" && item.Lease.Mode != v1.PathLeaseOrdered && item.Lease.Mode != v1.PathLeaseExclusive {
		return errors.New("lease mode must be Ordered or Exclusive")
	}
	writes := item.Lease.Writes
	if len(writes) == 0 {
		writes = []v1.PathPattern{"**"}
	}
	return change.ValidateLeasePaths(item.Lease.Reads, writes)
}

func (s backlogState) current() (*v1.WorkflowBacklogItemStatus, *v1.WorkflowBacklogAttempt) {
	items := s.backlog.Status.Items
	if len(items) == 0 {
		return nil, nil
	}
	item := &items[len(items)-1]
	return item, &item.Attempts[len(item.Attempts)-1]
}

func (s backlogState) plan(
	ctx context.Context, index int, current *v1.WorkflowBacklogItemStatus, retryKind v1.WorkflowBacklogRetryKind,
) (ctrl.Result, error) {
	b := s.backlog
	item := b.Spec.Items[index]
	document, digest, err := s.loadRecipe(ctx, item)
	switch {
	case errors.Is(err, errInvalidRecipe):
		return s.pause("InvalidRecipe", err), nil
	case err != nil:
		return ctrl.Result{}, err
	case current != nil && current.RecipeDigest != digest:
		return s.pause("RecipeChanged", errors.New("the selected recipe's content changed")), nil
	}
	if _, err := renderRecipe(document, b, item, nil); err != nil {
		return s.pause("InvalidRecipe", err), nil
	}
	if current == nil {
		b.Status.Items = append(b.Status.Items, v1.WorkflowBacklogItemStatus{Name: item.Name, RecipeDigest: digest})
		current = &b.Status.Items[index]
	}
	name := fmt.Sprintf("backlog-%s-%d-%d", b.UID, index+1, len(current.Attempts)+1)
	current.Attempts = append(current.Attempts, v1.WorkflowBacklogAttempt{
		RunName:   name,
		RetryKind: retryKind,
		StartedAt: new(metav1.NewTime(s.now())),
	})
	switch retryKind {
	case v1.BacklogRetryRepair:
		current.RepairAttemptsUsed++
	case v1.BacklogRetryTargetAdvanced:
		current.TargetAdvancedRetriesUsed++
	case v1.BacklogRetryTransient:
		current.TransientRetriesUsed++
	}
	b.Status.NextRetryAt = nil
	b.Status.Reason = ""
	b.Status.Message = ""
	return soon(), nil
}

func (s backlogState) observe(
	ctx context.Context, current *v1.WorkflowBacklogItemStatus, attempt *v1.WorkflowBacklogAttempt, create bool,
) (ctrl.Result, error) {
	run, err := s.readRun(ctx, attempt)
	switch {
	case apierrors.IsNotFound(err) && attempt.RunUID == "" && create:
		return s.createRun(ctx, current, attempt)
	case apierrors.IsNotFound(err) && !create && attempt.RunUID == "":
		return s.finishStop(), nil
	case apierrors.IsNotFound(err) || errors.Is(err, errForeignRun):
		attempt.Phase, attempt.Reason = v1.WorkflowRunFailed, reasonRunLost
		attempt.Message = "the active WorkflowRun disappeared or was replaced"
		attempt.FinishedAt = new(metav1.NewTime(s.now()))
		if !create {
			return s.finishStop(), nil
		}
		item := s.backlog.Spec.Items[len(s.backlog.Status.Items)-1]
		if withinTransientBudget(current.Attempts, item.TransientRetries) {
			return soon(), nil
		}
		return s.pause(attempt.Reason, errors.New(attempt.Message)), nil
	case err != nil:
		return ctrl.Result{}, err
	}
	attempt.RunUID = run.UID
	attempt.Phase, attempt.Reason = run.Status.Phase, run.Status.Reason
	attempt.Message = run.Status.Message
	if !attempt.Phase.Terminal() {
		if !create && !run.Spec.Cancel && run.DeletionTimestamp.IsZero() {
			run.Spec.Cancel = true
			return s.wait(), s.Update(ctx, run)
		}
		return s.wait(), nil
	}
	if run.Status.FinishedAt != nil {
		attempt.FinishedAt = run.Status.FinishedAt.DeepCopy()
	} else {
		attempt.FinishedAt = new(metav1.NewTime(s.now()))
	}
	s.recordOutcome(run, attempt)
	// Persist the outcome before releasing the child's deletion protection.
	return soon(), nil
}

func (s backlogState) advanceAfterRun(
	ctx context.Context, current *v1.WorkflowBacklogItemStatus, attempt *v1.WorkflowBacklogAttempt,
) (ctrl.Result, error) {
	run, err := s.releaseRun(ctx, attempt)
	if err != nil {
		return ctrl.Result{}, err
	}
	index := len(s.backlog.Status.Items) - 1
	item := s.backlog.Spec.Items[index]
	hasRepo := s.backlog.Spec.Repository != ""
	expectsLanding := s.expectsLanding(ctx, item, run, hasRepo, attempt)
	completed := attempt.Phase == v1.WorkflowRunSucceeded && (!expectsLanding || attempt.LandedCommit != "")
	switch {
	case completed:
		s.backlog.Status.NextRetryAt = nil
		if index == len(s.backlog.Spec.Items)-1 {
			s.backlog.Status.Phase, s.backlog.Status.Reason = v1.BacklogSucceeded, "Completed"
			s.backlog.Status.FinishedAt = new(metav1.NewTime(s.now()))
			return ctrl.Result{}, nil
		}
		return s.plan(ctx, index+1, nil, "")
	case repairableRejection(attempt.Reason) && withinRepairBudget(current.Attempts, item.RepairAttempts):
		kind := v1.BacklogRetryRepair
		if attempt.Reason == reasonTargetAdvanced {
			kind = v1.BacklogRetryTargetAdvanced
		}
		return s.plan(ctx, index, current, kind)
	case transientFailure(attempt) && withinTransientBudget(current.Attempts, item.TransientRetries):
		return s.scheduleTransientRetry(ctx, index, item, current, attempt)
	default:
		s.backlog.Status.NextRetryAt = nil
		return s.pause("ItemBlocked", fmt.Errorf("item %s: %s", item.Name, outcomeMessage(attempt, expectsLanding))), nil
	}
}

func (s backlogState) expectsLanding(
	ctx context.Context, item v1.WorkflowBacklogItem, run *v1.WorkflowRun, hasRepo bool, attempt *v1.WorkflowBacklogAttempt,
) bool {
	if !hasRepo || attempt.Phase != v1.WorkflowRunSucceeded {
		return false
	}
	if run != nil {
		return hasLandStep(run.Spec.Steps)
	}
	if doc, _, err := s.loadRecipe(ctx, item); err == nil {
		return hasLandStep(doc.Steps)
	}
	return true
}

func (s backlogState) scheduleTransientRetry(
	ctx context.Context, index int, item v1.WorkflowBacklogItem,
	current *v1.WorkflowBacklogItemStatus, attempt *v1.WorkflowBacklogAttempt,
) (ctrl.Result, error) {
	backoff := effectiveTransientBackoff(item)
	now := s.now()
	if backoff > 0 {
		if s.backlog.Status.NextRetryAt == nil {
			base := now
			if attempt.FinishedAt != nil && !attempt.FinishedAt.IsZero() {
				base = attempt.FinishedAt.Time
			}
			retryAt := base.Add(backoff)
			if retryAt.After(now) {
				s.backlog.Status.NextRetryAt = new(metav1.NewTime(retryAt))
				s.backlog.Status.Reason = "WaitingForRetry"
				s.backlog.Status.Message = fmt.Sprintf("retrying item %s after %s", item.Name, attempt.Reason)
				return s.waitUntil(retryAt), nil
			}
		} else if now.Before(s.backlog.Status.NextRetryAt.Time) {
			return s.waitUntil(s.backlog.Status.NextRetryAt.Time), nil
		}
	}
	return s.plan(ctx, index, current, v1.BacklogRetryTransient)
}

func effectiveTransientBackoff(item v1.WorkflowBacklogItem) time.Duration {
	if item.TransientBackoffSeconds != nil {
		return time.Duration(*item.TransientBackoffSeconds) * time.Second
	}
	return defaultTransientBackoff
}

// Attempt reasons that let an item retry instead of pausing.
const (
	reasonVerificationRejected            = "VerificationRejected"
	reasonGateRejected                    = "GateRejected"
	reasonTargetAdvanced                  = "TargetAdvanced"
	reasonVerificationInfrastructureError = "VerificationInfrastructureError"
	reasonVerificationLost                = "VerificationLost"
	reasonRunLost                         = "RunLost"
	reasonAssignmentLost                  = "AssignmentLost"
	reasonLeaseLost                       = "LeaseLost"
	reasonAssignmentFailed                = "AssignmentFailed"
	reasonDeadlineExceeded                = "DeadlineExceeded"
)

func repairableRejection(reason string) bool {
	return reason == reasonVerificationRejected || reason == reasonGateRejected || reason == reasonTargetAdvanced
}

// withinRepairBudget reports whether an item may retry after a repairable rejection.
// Only rejections of the candidate itself (VerificationRejected, GateRejected) spend
// RepairAttempts. TargetAdvanced means the target branch moved under an otherwise
// acceptable candidate; with several items landing in parallel it is routine and says
// nothing about the candidate, so it draws on a separate allowance of twice the repair
// budget. That still bounds the loop and keeps RepairAttempts=0 meaning "no retries".
func withinRepairBudget(attempts []v1.WorkflowBacklogAttempt, repairAttempts int32) bool {
	rejected, advanced := 0, 0
	for _, a := range attempts {
		switch a.Reason {
		case reasonVerificationRejected, reasonGateRejected:
			rejected++
		case reasonTargetAdvanced:
			advanced++
		}
	}
	return rejected <= int(repairAttempts) && advanced <= 2*int(repairAttempts)
}

func transientFailure(attempt *v1.WorkflowBacklogAttempt) bool {
	if attempt == nil || attempt.Phase != v1.WorkflowRunFailed {
		return false
	}
	switch attempt.Reason {
	case reasonVerificationInfrastructureError, reasonVerificationLost,
		reasonRunLost, reasonAssignmentLost, reasonLeaseLost:
		return true
	case reasonAssignmentFailed:
		return isTransientAssignmentFailure(attempt.Message)
	default:
		return false
	}
}

func isTransientAssignmentFailure(msg string) bool {
	rest := msg
	if after, ok := strings.CutPrefix(rest, "step "); ok {
		if _, afterColon, found := strings.Cut(after, ": "); found {
			rest = afterColon
		}
	}
	subReason := rest
	if before, _, found := strings.Cut(rest, ":"); found {
		subReason = before
	}
	switch strings.TrimSpace(subReason) {
	case "SessionLost", "ClaimLost", "TaskLost", "FAILED":
		return true
	default:
		return false
	}
}

func withinTransientBudget(attempts []v1.WorkflowBacklogAttempt, transientRetries int32) bool {
	if transientRetries <= 0 {
		return false
	}
	transient := 0
	for i := range attempts {
		if transientFailure(&attempts[i]) {
			transient++
		}
	}
	return transient <= int(transientRetries)
}

func outcomeMessage(attempt *v1.WorkflowBacklogAttempt, hasRepo bool) string {
	if attempt.Message != "" {
		return attempt.Message
	}
	if attempt.Reason != "" {
		return attempt.Reason
	}
	if hasRepo {
		return "workflow did not confirm publication"
	}
	return "workflow did not succeed"
}

func (s backlogState) stop(ctx context.Context) (ctrl.Result, error) {
	current, attempt := s.current()
	if attempt == nil {
		return s.finishStop(), nil
	}
	if !attempt.Phase.Terminal() {
		return s.observe(ctx, current, attempt, false)
	}
	if _, err := s.releaseRun(ctx, attempt); err != nil {
		return ctrl.Result{}, err
	}
	return s.finishStop(), nil
}

func (s backlogState) finishStop() ctrl.Result {
	s.backlog.Status.Phase = v1.BacklogCanceled
	if s.backlog.Status.Reason == reasonDeadlineExceeded {
		s.backlog.Status.Phase = v1.BacklogTimedOut
	}
	s.backlog.Status.NextRetryAt = nil
	s.backlog.Status.FinishedAt = new(metav1.NewTime(s.now()))
	// Terminal reconciliation also handles deletion of the backlog itself.
	return soon()
}

func (s backlogState) pause(reason string, err error) ctrl.Result {
	s.backlog.Status.Phase, s.backlog.Status.Reason = v1.BacklogPaused, reason
	s.backlog.Status.NextRetryAt = nil
	detail := err.Error()
	if len(detail) > 1024 {
		detail = strings.ToValidUTF8(detail[:1024], "") + "…"
	}
	s.backlog.Status.Message = detail
	return s.wait()
}

func terminal(phase string) bool {
	return phase == v1.BacklogSucceeded || phase == v1.BacklogCanceled || phase == v1.BacklogTimedOut
}

func (s backlogState) wait() ctrl.Result {
	if s.backlog.Status.Phase == v1.BacklogStopping {
		return ctrl.Result{RequeueAfter: waitInterval}
	}
	if s.backlog.Status.Deadline == nil {
		return ctrl.Result{}
	}
	return ctrl.Result{RequeueAfter: max(reconcileSoon, min(waitInterval, s.backlog.Status.Deadline.Sub(s.now())))}
}

func (s backlogState) waitUntil(target time.Time) ctrl.Result {
	delay := target.Sub(s.now())
	if s.backlog.Status.Deadline != nil {
		delay = min(delay, s.backlog.Status.Deadline.Sub(s.now()))
	}
	return ctrl.Result{RequeueAfter: max(reconcileSoon, delay)}
}

func soon() ctrl.Result {
	return ctrl.Result{RequeueAfter: reconcileSoon}
}

func syncReadyCondition(b *v1.WorkflowBacklog) {
	if b.Status.Phase == "" {
		return
	}
	status := metav1.ConditionFalse
	reason := b.Status.Reason
	msg := b.Status.Message
	switch b.Status.Phase {
	case v1.BacklogSucceeded:
		status = metav1.ConditionTrue
		if reason == "" {
			reason = "Completed"
		}
		if msg == "" {
			msg = "all backlog items completed"
		}
	case v1.BacklogRunning:
		if reason == "" {
			reason = v1.BacklogRunning
		}
		if msg == "" {
			msg = "backlog is running"
		}
	case v1.BacklogPaused:
		if reason == "" {
			reason = v1.BacklogPaused
		}
		if msg == "" {
			msg = "backlog is paused"
		}
	case v1.BacklogStopping:
		if reason == "" {
			reason = v1.BacklogStopping
		}
		if msg == "" {
			msg = "backlog is stopping"
		}
	case v1.BacklogCanceled:
		if reason == "" {
			reason = v1.BacklogCanceled
		}
		if msg == "" {
			msg = "backlog was canceled"
		}
	case v1.BacklogTimedOut:
		if reason == "" {
			reason = reasonDeadlineExceeded
		}
		if msg == "" {
			msg = "backlog deadline exceeded"
		}
	}
	meta.SetStatusCondition(&b.Status.Conditions, metav1.Condition{
		Type:               v1.WorkflowBacklogConditionReady,
		Status:             status,
		Reason:             reason,
		Message:            msg,
		ObservedGeneration: b.Generation,
	})
}

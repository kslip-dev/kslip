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

// Package workflow sequences agent assignments and Git landing.
package workflow

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/tools/events"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/predicate"

	v1 "github.com/kslip-dev/kslip/api/v1alpha1"
	"github.com/kslip-dev/kslip/internal/gitlimit"
	"github.com/kslip-dev/kslip/internal/telemetry"
)

const (
	runFinalizer         = "kslip.dev/workflowrun"
	waitInterval         = 5 * time.Second
	reconcileSoon        = time.Millisecond
	maxMessage           = 1024
	leaseRunAnnotation   = v1.AnnotationWorkflowRun
	reasonTimedOut       = "TimedOut"
	deadlineExceededText = "the workflow exceeded its deadline"
)

// Reconciler advances a run from durable step results and side-effect intents.
type Reconciler struct {
	client.Client
	// APIReader reads live ownership, cancellation, and scheduling state.
	APIReader  client.Reader
	queueCache client.Reader
	Recorder   events.EventRecorder
	// GitLimiter bounds Git work across both orchestration controllers.
	GitLimiter *gitlimit.Limiter
	// Verifiers maps operator-defined names to immutable verifier images.
	Verifiers map[string]string
	// VerifierPods holds operator-controlled verifier Pod configuration.
	VerifierPods VerifierPodOptions
	// PodLogs reads bounded container logs from verifier Pods for diagnostics.
	PodLogs  PodLogReader
	gitSlots gitlimit.Limiter
}

type runState struct {
	*Reconciler
	run    *v1.WorkflowRun
	stored *v1.WorkflowRunStatus
}

var errRunStopping = errors.New("workflow is stopping")

// +kubebuilder:rbac:groups=kslip.dev,resources=workflowruns,verbs=get;list;watch;update;patch
// +kubebuilder:rbac:groups=kslip.dev,resources=workflowruns/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=kslip.dev,resources=workflowruns/finalizers,verbs=update
// +kubebuilder:rbac:groups="",resources=configmaps,verbs=get

// Reconcile advances one run and persists observable progress.
func (r *Reconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	run := &v1.WorkflowRun{}
	if err := r.reader().Get(ctx, req.NamespacedName, run); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	if run.Status.Phase.Terminal() {
		state := runState{Reconciler: r, run: run}
		if err := state.releaseRepository(ctx); err != nil {
			return ctrl.Result{}, err
		}
		if run.DeletionTimestamp != nil && controllerutil.RemoveFinalizer(run, runFinalizer) {
			return ctrl.Result{}, r.Update(ctx, run)
		}
		return ctrl.Result{}, nil
	}
	if !controllerutil.ContainsFinalizer(run, runFinalizer) {
		if run.DeletionTimestamp != nil {
			return ctrl.Result{}, nil
		}
		controllerutil.AddFinalizer(run, runFinalizer)
		return ctrl.Result{RequeueAfter: reconcileSoon}, r.Update(ctx, run)
	}

	state := runState{Reconciler: r, run: run, stored: run.Status.DeepCopy()}
	result, err := state.advance(ctx)
	return result, errors.Join(err, state.save(ctx))
}

// SetupWithManager watches workflow-owned work, lease progress, and seat availability.
func (r *Reconciler) SetupWithManager(mgr ctrl.Manager) error {
	if err := indexSeatWaiters(mgr.GetFieldIndexer()); err != nil {
		return err
	}
	if r.PodLogs == nil && mgr.GetConfig() != nil {
		podLogs, err := newKubePodLogReader(mgr.GetConfig())
		if err != nil {
			return err
		}
		r.PodLogs = podLogs
	}
	r.queueCache = mgr.GetCache()
	return ctrl.NewControllerManagedBy(mgr).
		For(&v1.WorkflowRun{}).
		Owns(&v1.Assignment{}).
		Owns(&batchv1.Job{}).
		Watches(&v1.PathLease{}, handler.EnqueueRequestsFromMapFunc(enqueueLeaseRun)).
		Watches(&v1.AgentSet{}, handler.EnqueueRequestsFromMapFunc(r.enqueueAgentSetWaiters),
			builder.WithPredicates(predicate.GenerationChangedPredicate{})).
		Watches(&v1.AgentClaim{}, handler.EnqueueRequestsFromMapFunc(r.enqueueAvailableSeat),
			builder.WithPredicates(seatAvailablePredicate())).
		Watches(&v1.Assignment{}, handler.EnqueueRequestsFromMapFunc(r.enqueueAssignmentRelease),
			builder.WithPredicates(assignmentReleasePredicate())).
		WithOptions(controller.Options{MaxConcurrentReconciles: 4}).
		Complete(r)
}

func enqueueLeaseRun(_ context.Context, object client.Object) []ctrl.Request {
	name := object.GetAnnotations()[leaseRunAnnotation]
	if name == "" {
		return nil
	}
	key := client.ObjectKey{Namespace: object.GetNamespace(), Name: name}
	return []ctrl.Request{{NamespacedName: key}}
}

func (r *Reconciler) reader() client.Reader {
	if r.APIReader != nil {
		return r.APIReader
	}
	return r.Client
}

func (r *Reconciler) gitLimiter() *gitlimit.Limiter {
	if r.GitLimiter != nil {
		return r.GitLimiter
	}
	return &r.gitSlots
}

func (s runState) save(ctx context.Context) error {
	syncWorkflowTimestamps(s.run, metav1.NewTime(time.Now()))
	syncWorkflowRunCondition(s.run)
	if equality.Semantic.DeepEqual(s.stored, &s.run.Status) {
		return nil
	}
	previous := s.stored.DeepCopy()
	// Update a copy to keep pointers to individual steps valid after the call.
	snapshot := s.run.DeepCopy()
	if err := s.Status().Update(ctx, snapshot); err != nil {
		return err
	}
	snapshot.Status.DeepCopyInto(s.stored)
	s.run.ResourceVersion = snapshot.ResourceVersion
	recordWorkflowMetrics(ctx, snapshot, previous)
	s.recordWorkflowTransition(snapshot, previous.Phase)
	return nil
}

func recordWorkflowMetrics(ctx context.Context, run *v1.WorkflowRun, previous *v1.WorkflowRunStatus) {
	if previous.Phase != run.Status.Phase && run.Status.Phase.Terminal() {
		telemetry.RecordWorkflowRunCompleted(ctx, string(run.Status.Phase), run.Status.Reason, runDuration(run))
	}
	if run.Spec.RepositoryLease != nil && previous.BaseCommit == "" && run.Status.BaseCommit != "" && run.Status.StartedAt != nil {
		telemetry.RecordWorkflowRunLeaseWait(ctx, "repository", time.Since(run.Status.StartedAt.Time))
	}
	if run.Spec.Lease != nil && run.Status.StartedAt != nil &&
		!anyStepStarted(previous.Steps) && anyStepStarted(run.Status.Steps) {
		telemetry.RecordWorkflowRunLeaseWait(ctx, "scope", time.Since(run.Status.StartedAt.Time))
	}
	for i := range run.Status.Steps {
		if i >= len(run.Spec.Steps) {
			break
		}
		curr := &run.Status.Steps[i]
		var prev *v1.WorkflowStepStatus
		if i < len(previous.Steps) {
			prev = &previous.Steps[i]
		}
		recordStepMetrics(ctx, run.Spec.Steps[i], curr, prev)
	}
}

func recordStepMetrics(ctx context.Context, spec v1.WorkflowStep, curr, prev *v1.WorkflowStepStatus) {
	if (prev == nil || prev.Phase != curr.Phase) && stepTerminal(curr.Phase) {
		dur := time.Duration(-1)
		if curr.StartedAt != nil && curr.FinishedAt != nil {
			dur = max(0, curr.FinishedAt.Sub(curr.StartedAt.Time))
		}
		telemetry.RecordWorkflowStepCompleted(ctx, stepKind(spec), string(curr.Phase), curr.Reason, dur)
	}
	if curr.Verification == nil {
		return
	}
	var prevAttempts []v1.WorkflowVerificationAttempt
	if prev != nil && prev.Verification != nil {
		prevAttempts = prev.Verification.Attempts
	}
	vKind := inputsFieldKey
	if curr.Verification.CandidateCommit != "" {
		vKind = "candidate"
	}
	for j, attempt := range curr.Verification.Attempts {
		if attempt.Outcome == "" {
			continue
		}
		if j < len(prevAttempts) && prevAttempts[j].Outcome != "" {
			continue
		}
		dur := time.Duration(-1)
		if attempt.StartedAt != nil && attempt.FinishedAt != nil {
			dur = max(0, attempt.FinishedAt.Sub(attempt.StartedAt.Time))
		}
		telemetry.RecordVerifierAttempt(ctx, verifierMetricOutcome(attempt.Outcome), vKind, dur)
	}
}

func runDuration(run *v1.WorkflowRun) time.Duration {
	if run.Status.FinishedAt == nil {
		return -1
	}
	if run.Status.StartedAt != nil {
		return max(0, run.Status.FinishedAt.Sub(run.Status.StartedAt.Time))
	}
	if !run.CreationTimestamp.IsZero() {
		return max(0, run.Status.FinishedAt.Sub(run.CreationTimestamp.Time))
	}
	return -1
}

func anyStepStarted(steps []v1.WorkflowStepStatus) bool {
	return slices.ContainsFunc(steps, func(step v1.WorkflowStepStatus) bool { return step.StartedAt != nil })
}

func stepTerminal(phase v1.WorkflowStepPhase) bool {
	return phase == v1.WorkflowStepSucceeded || phase == v1.WorkflowStepFailed || phase == v1.WorkflowStepCanceled
}

func stepKind(spec v1.WorkflowStep) string {
	switch {
	case spec.Agent != nil:
		return "agent"
	case spec.Verify != nil:
		return "verify"
	case spec.Land != nil:
		return "land"
	default:
		return "unknown"
	}
}

func verifierMetricOutcome(outcome string) string {
	switch outcome {
	case verificationPassed:
		return "passed"
	case verificationRejected:
		return "rejected"
	default:
		return "infrastructure_error"
	}
}

func syncWorkflowTimestamps(run *v1.WorkflowRun, now metav1.Time) {
	if run.Status.StartedAt == nil && run.Status.Phase == v1.WorkflowRunRunning {
		run.Status.StartedAt = new(now)
	}
	if run.Status.FinishedAt == nil && run.Status.Phase.Terminal() {
		run.Status.FinishedAt = new(now)
	}
	for i := range run.Status.Steps {
		step := &run.Status.Steps[i]
		if step.StartedAt == nil &&
			(step.Phase == v1.WorkflowStepDispatching || step.Phase == v1.WorkflowStepRunning ||
				step.Phase == v1.WorkflowStepSucceeded || step.Phase == v1.WorkflowStepFailed) {
			step.StartedAt = new(now)
		}
		if step.FinishedAt == nil &&
			(step.Phase == v1.WorkflowStepSucceeded || step.Phase == v1.WorkflowStepFailed ||
				step.Phase == v1.WorkflowStepCanceled) {
			step.FinishedAt = new(now)
		}
	}
}

func syncWorkflowRunCondition(run *v1.WorkflowRun) {
	run.Status.ObservedGeneration = run.Generation
	condStatus := metav1.ConditionFalse
	if run.Status.Phase == v1.WorkflowRunSucceeded {
		condStatus = metav1.ConditionTrue
	}
	reason := run.Status.Reason
	if reason == "" {
		reason = string(run.Status.Phase)
	}
	if reason == "" {
		reason = string(v1.WorkflowRunPending)
	}
	meta.SetStatusCondition(&run.Status.Conditions, metav1.Condition{
		Type:               v1.WorkflowRunConditionReady,
		Status:             condStatus,
		Reason:             reason,
		Message:            run.Status.Message,
		ObservedGeneration: run.Generation,
	})
}

func (s runState) recordWorkflowTransition(run *v1.WorkflowRun, previous v1.WorkflowRunPhase) {
	if s.Recorder == nil || previous == run.Status.Phase {
		return
	}
	reason := run.Status.Reason
	if reason == "" {
		reason = string(run.Status.Phase)
	}
	detail := run.Status.Message
	if detail == "" {
		detail = fmt.Sprintf("WorkflowRun entered phase %s", run.Status.Phase)
	}
	switch run.Status.Phase {
	case v1.WorkflowRunRunning:
		s.Recorder.Eventf(run, nil, corev1.EventTypeNormal, reason, "Start", "%s", detail)
	case v1.WorkflowRunSucceeded:
		s.Recorder.Eventf(run, nil, corev1.EventTypeNormal, reason, "Complete", "%s", detail)
	case v1.WorkflowRunFailed:
		s.Recorder.Eventf(run, nil, corev1.EventTypeWarning, reason, "Fail", "%s", detail)
	case v1.WorkflowRunCanceled:
		s.Recorder.Eventf(run, nil, corev1.EventTypeNormal, reason, "Cancel", "%s", detail)
	}
}

func (s runState) advance(ctx context.Context) (ctrl.Result, error) {
	if s.run.Status.Phase == v1.WorkflowRunStopping {
		return s.cleanup(ctx)
	}
	if s.run.Spec.Cancel || s.run.DeletionTimestamp != nil {
		return s.stop("Canceled", "the workflow was canceled"), nil
	}
	if deadline := s.run.Status.Deadline; deadline != nil && !time.Now().Before(deadline.Time) {
		return s.timeout(), nil
	}
	schemas, err := s.outputSchemas(ctx)
	switch {
	case errors.Is(err, errInvalidSchemaReference):
		return s.stop("InvalidWorkflow", err.Error()), nil
	case errors.Is(err, errSchemaResolutionTimedOut):
		return s.timeout(), nil
	case err != nil:
		return ctrl.Result{}, err
	}
	plan, err := validateSpec(s.run.Spec, schemas)
	if err != nil {
		return s.stop("InvalidWorkflow", err.Error()), nil
	}
	if s.run.Status.Deadline == nil {
		deadline := s.run.CreationTimestamp.Add(plan.timeout)
		if limit := s.run.Spec.FinishBy; limit != nil && limit.Time.Before(deadline) {
			deadline = limit.Time
		}
		if !time.Now().Before(deadline) {
			return s.timeout(), nil
		}
		s.run.Status.Deadline = new(metav1.NewTime(deadline))
		s.run.Status.OutputSchemas = schemas
		s.run.Status.Phase = v1.WorkflowRunRunning
		for _, step := range s.run.Spec.Steps {
			s.run.Status.Steps = append(s.run.Status.Steps, v1.WorkflowStepStatus{
				Name: step.Name, Phase: v1.WorkflowStepPending, RecipePath: step.RecipePath,
			})
		}
		return ctrl.Result{RequeueAfter: reconcileSoon}, nil
	}
	if s.run.Spec.RepositoryLease != nil {
		ready, err := s.reserveRepository(ctx)
		if err != nil {
			return ctrl.Result{}, err
		}
		if !ready {
			return s.wait(), nil
		}
	}
	if s.run.Spec.Lease != nil {
		ready, err := s.reserveScope(ctx)
		if err != nil {
			return ctrl.Result{}, err
		}
		if !ready {
			return s.wait(), nil
		}
	}
	return s.advanceSteps(ctx, plan)
}

func (s runState) wait() ctrl.Result {
	delay := min(waitInterval, time.Until(s.run.Status.Deadline.Time))
	return ctrl.Result{RequeueAfter: max(reconcileSoon, delay)}
}

func (s runState) advanceSteps(ctx context.Context, plan *runSpec) (ctrl.Result, error) {
	var seats seatSelection
	var pending, progressed bool
	for i, spec := range s.run.Spec.Steps {
		step := &s.run.Status.Steps[i]
		if step.Phase == v1.WorkflowStepSucceeded {
			continue
		}
		pending = true
		if !s.dependenciesReady(plan, spec) {
			continue
		}
		var changed bool
		var err error
		switch {
		case spec.Agent != nil:
			changed, err = s.advanceAgent(ctx, &seats, spec, step, plan.contracts[spec.Name])
		case spec.Verify != nil:
			changed, err = s.advanceVerification(ctx, spec, step)
		default:
			changed, err = s.advanceLand(ctx, spec, step)
		}
		if errors.Is(err, errRunStopping) {
			return ctrl.Result{RequeueAfter: reconcileSoon}, nil
		}
		if err != nil {
			return ctrl.Result{}, err
		}
		if s.run.Status.Phase == v1.WorkflowRunStopping {
			return ctrl.Result{RequeueAfter: reconcileSoon}, nil
		}
		progressed = progressed || changed
	}
	switch {
	case !pending:
		s.run.Status.Phase = v1.WorkflowRunSucceeded
		s.run.Status.Reason = "Completed"
		if s.run.Spec.RepositoryLease != nil || s.run.Spec.Lease != nil {
			return ctrl.Result{RequeueAfter: reconcileSoon}, nil
		}
		return ctrl.Result{}, nil
	case progressed:
		return ctrl.Result{RequeueAfter: reconcileSoon}, nil
	default:
		// A step may spend the rest of the deadline without making progress.
		return s.wait(), nil
	}
}

func (s runState) dependenciesReady(plan *runSpec, spec v1.WorkflowStep) bool {
	return slices.IndexFunc(spec.DependsOn, func(name string) bool {
		// Success must be saved before any downstream step uses the result.
		return s.stored.Steps[plan.steps[name]].Phase != v1.WorkflowStepSucceeded
	}) == -1
}

func (s runState) checkActive(ctx context.Context) error {
	live := &v1.WorkflowRun{}
	if err := s.reader().Get(ctx, client.ObjectKeyFromObject(s.run), live); err != nil {
		return err
	}
	if live.UID != s.run.UID || live.Spec.Cancel || live.DeletionTimestamp != nil ||
		live.Status.Phase != v1.WorkflowRunRunning || !time.Now().Before(s.run.Status.Deadline.Time) {
		return errRunStopping
	}
	return nil
}

func (s runState) fail(step *v1.WorkflowStepStatus, reason string, err error) bool {
	step.Phase = v1.WorkflowStepFailed
	step.Reason = reason
	step.Message = message(err.Error())
	s.stop(reason, "step "+step.Name+": "+step.Message)
	return true
}

func (s runState) timeout() ctrl.Result {
	var active []string
	for _, step := range s.run.Status.Steps {
		if step.Phase == v1.WorkflowStepDispatching || step.Phase == v1.WorkflowStepRunning {
			active = append(active, step.Name)
		}
	}
	return s.stop(reasonTimedOut, formatTimeoutMessage(active))
}

func formatTimeoutMessage(steps []string) string {
	switch len(steps) {
	case 0:
		return deadlineExceededText
	case 1:
		return "step " + steps[0] + ": " + deadlineExceededText
	default:
		return "steps " + strings.Join(steps, ", ") + ": " + deadlineExceededText
	}
}

func (s runState) stop(reason, detail string) ctrl.Result {
	s.run.Status.Phase = v1.WorkflowRunStopping
	s.run.Status.Reason = reason
	s.run.Status.Message = message(detail)
	return ctrl.Result{RequeueAfter: reconcileSoon}
}

func (s runState) cleanup(ctx context.Context) (ctrl.Result, error) {
	var unresolved []string
	var errs error
	for i := range s.run.Status.Steps {
		step := &s.run.Status.Steps[i]
		wait, err := s.stopAssignment(ctx, step)
		if s.run.Spec.Steps[i].Verify != nil {
			wait, err = s.stopVerification(ctx, step)
		}
		errs = errors.Join(errs, err)
		switch {
		case err != nil:
			unresolved = append(unresolved, step.Name+": "+err.Error())
		case wait:
			unresolved = append(unresolved, step.Name+": "+step.Message)
		}
	}
	for i := range s.run.Status.Steps {
		step := &s.run.Status.Steps[i]
		wait, err := s.stopLanding(ctx, s.run.Spec.Steps[i], step)
		errs = errors.Join(errs, err)
		switch {
		case err != nil:
			unresolved = append(unresolved, step.Name+": "+err.Error())
		case wait:
			unresolved = append(unresolved, step.Name+": waiting for Git readback")
		}
	}
	s.run.Status.CleanupMessage = message(strings.Join(unresolved, ". "))
	if len(unresolved) > 0 {
		return ctrl.Result{RequeueAfter: waitInterval}, errs
	}
	if err := s.releaseRepository(ctx); err != nil {
		return ctrl.Result{}, err
	}
	var timedOut []string
	for i := range s.run.Status.Steps {
		step := &s.run.Status.Steps[i]
		if step.Phase == v1.WorkflowStepSucceeded || step.Phase == v1.WorkflowStepFailed {
			continue
		}
		if s.run.Status.Reason == reasonTimedOut &&
			(step.Phase == v1.WorkflowStepDispatching || step.Phase == v1.WorkflowStepRunning) {
			step.Phase = v1.WorkflowStepFailed
			step.Reason = reasonTimedOut
			step.Message = deadlineExceededText
			timedOut = append(timedOut, step.Name)
			continue
		}
		step.Phase = v1.WorkflowStepCanceled
		step.Reason = "WorkflowStopped"
	}
	if s.run.Status.Reason == reasonTimedOut {
		s.run.Status.Message = message(formatTimeoutMessage(timedOut))
	}
	s.run.Status.Phase = v1.WorkflowRunFailed
	if s.run.Status.Reason == "Canceled" {
		s.run.Status.Phase = v1.WorkflowRunCanceled
	}
	return ctrl.Result{}, nil
}

func (s runState) owner() metav1.OwnerReference {
	return *metav1.NewControllerRef(s.run, v1.GroupVersion.WithKind("WorkflowRun"))
}

func (s runState) childKey(kind, step string) client.ObjectKey {
	return client.ObjectKey{Namespace: s.run.Namespace, Name: fmt.Sprintf("workflow-%s-%s-%s", s.run.UID, kind, step)}
}

func message(detail string) string {
	if len(detail) > maxMessage {
		return strings.ToValidUTF8(detail[:maxMessage], "") + "…"
	}
	return detail
}

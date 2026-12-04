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

// Package schedule runs WorkflowRun recipes on a recurring interval or continuous loop.
package schedule

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/client-go/tools/events"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1 "github.com/kslip-dev/kslip/api/v1alpha1"
	"github.com/kslip-dev/kslip/internal/backlog"
	"github.com/kslip-dev/kslip/internal/change"
	"github.com/kslip-dev/kslip/internal/telemetry"
)

const (
	defaultCooldownSeconds       = 10
	defaultFailureBackoffSeconds = 60
	defaultHistoryLimit          = 10
	maxCarryForwardBytes         = 4096
	reconcileSoon                = time.Millisecond
	waitInterval                 = 5 * time.Second
	recipeDigestAnnotation       = "kslip.dev/recipe-digest"
	recipeNameAnnotation         = "kslip.dev/recipe"
	scheduleCycleAnnotation      = "kslip.dev/schedule-cycle"
	scheduleReplacedAnnotation   = "kslip.dev/schedule-replaced"
	reasonReplaced               = "Replaced"
	reasonTargetAdvanced         = "TargetAdvanced"
)

var scopeKeyPattern = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]*(:[0-9]{1,5})?(/[A-Za-z0-9._-]+)+$`)

// Reconciler drives recurring and continuous WorkflowRun cycles for WorkflowSchedules.
type Reconciler struct {
	client.Client
	APIReader client.Reader
	Recorder  events.EventRecorder
	Now       func() time.Time
}

// +kubebuilder:rbac:groups=kslip.dev,resources=workflowschedules,verbs=get;list;watch;update;patch
// +kubebuilder:rbac:groups=kslip.dev,resources=workflowschedules/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=kslip.dev,resources=workflowschedules/finalizers,verbs=update
// +kubebuilder:rbac:groups=kslip.dev,resources=workflowruns,verbs=get;list;watch;create;update;delete

// SetupWithManager watches WorkflowSchedules and their owned WorkflowRuns.
func (r *Reconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).For(&v1.WorkflowSchedule{}).Owns(&v1.WorkflowRun{}).Complete(r)
}

func (r *Reconciler) reader() client.Reader {
	if r.APIReader != nil {
		return r.APIReader
	}
	return r.Client
}

func (r *Reconciler) now() time.Time {
	if r.Now != nil {
		return r.Now()
	}
	return time.Now()
}

// Reconcile observes any active run, records settled outcomes, prunes old history,
// and launches the next cycle when due.
func (r *Reconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	sched := &v1.WorkflowSchedule{}
	if err := r.reader().Get(ctx, req.NamespacedName, sched); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	if !sched.DeletionTimestamp.IsZero() {
		return ctrl.Result{}, nil
	}
	stored := sched.Status.DeepCopy()
	sched.Status.ObservedGeneration = sched.Generation
	result, err := r.advance(ctx, sched)
	if !equality.Semantic.DeepEqual(stored, &sched.Status) {
		updateErr := r.Status().Update(ctx, sched)
		if updateErr == nil {
			recordScheduleMetrics(ctx, sched, stored)
		}
		err = errors.Join(err, updateErr)
	}
	return result, err
}

func recordScheduleMetrics(ctx context.Context, sched *v1.WorkflowSchedule, previous *v1.WorkflowScheduleStatus) {
	last := sched.Status.LastRun
	if last == nil || (previous.LastRun != nil && previous.LastRun.Cycle == last.Cycle) {
		return
	}
	dur := time.Duration(-1)
	if previous.LastScheduledTime != nil && last.FinishedAt != nil {
		dur = max(0, last.FinishedAt.Sub(previous.LastScheduledTime.Time))
	}
	telemetry.RecordWorkflowScheduleCycle(ctx, string(sched.Spec.Mode), string(last.Phase), last.Reason, dur)
}

func (r *Reconciler) advance(ctx context.Context, sched *v1.WorkflowSchedule) (ctrl.Result, error) {
	if err := validateSchedule(sched.Spec); err != nil {
		setReady(sched, metav1.ConditionFalse, "InvalidSchedule", err.Error())
		sched.Status.NextRunTime = nil
		return ctrl.Result{}, nil
	}
	now := r.now()

	justSettled := false
	if sched.Status.ActiveRun != "" {
		done, res, err := r.observeActive(ctx, sched, now)
		if err != nil || !done {
			return res, err
		}
		if pruneErr := r.pruneHistory(ctx, sched); pruneErr != nil {
			return ctrl.Result{}, pruneErr
		}
		justSettled = true
	} else if sched.Status.Cycles > int64(effectiveHistoryLimit(sched)) {
		if pruneErr := r.pruneHistory(ctx, sched); pruneErr != nil {
			return ctrl.Result{}, pruneErr
		}
	}

	if sched.Spec.Suspend {
		setReady(sched, metav1.ConditionFalse, "Suspended", "schedule is suspended")
		sched.Status.NextRunTime = nil
		return ctrl.Result{}, nil
	}
	if sched.Spec.MaxCycles > 0 && sched.Status.Cycles >= sched.Spec.MaxCycles {
		setReady(sched, metav1.ConditionTrue, "Completed", fmt.Sprintf("reached maxCycles (%d)", sched.Spec.MaxCycles))
		sched.Status.NextRunTime = nil
		return ctrl.Result{}, nil
	}

	nextAt := nextRunTime(sched, now)
	if !manualTriggerPending(sched) && now.Before(nextAt) {
		sched.Status.NextRunTime = new(metav1.NewTime(nextAt))
		setReady(sched, metav1.ConditionTrue, "Scheduled", fmt.Sprintf("next cycle at %s", nextAt.UTC().Format(time.RFC3339)))
		return ctrl.Result{RequeueAfter: max(reconcileSoon, nextAt.Sub(now))}, nil
	}
	if justSettled {
		// Persist the settled cycle and cleared ActiveRun before creating the
		// next cycle's WorkflowRun so a status conflict cannot orphan a run.
		return ctrl.Result{RequeueAfter: reconcileSoon}, nil
	}
	return r.launchNextCycle(ctx, sched, now)
}

func manualTriggerPending(sched *v1.WorkflowSchedule) bool {
	return sched.Spec.TriggerNonce != "" && sched.Spec.TriggerNonce != sched.Status.LastHandledTriggerNonce
}

func (r *Reconciler) observeActive(
	ctx context.Context, sched *v1.WorkflowSchedule, now time.Time,
) (bool, ctrl.Result, error) {
	run := &v1.WorkflowRun{}
	key := client.ObjectKey{Namespace: sched.Namespace, Name: sched.Status.ActiveRun}
	err := r.reader().Get(ctx, key, run)
	switch {
	case apierrors.IsNotFound(err):
		r.recordFinished(sched, &v1.WorkflowScheduleLastRun{
			Cycle:      sched.Status.Cycles,
			RunName:    sched.Status.ActiveRun,
			RunUID:     sched.Status.ActiveRunUID,
			Phase:      v1.WorkflowRunFailed,
			Reason:     "RunLost",
			Message:    "the active WorkflowRun disappeared",
			FinishedAt: new(metav1.NewTime(now)),
		})
		return true, ctrl.Result{RequeueAfter: reconcileSoon}, nil
	case err != nil:
		return false, ctrl.Result{}, err
	case !metav1.IsControlledBy(run, sched) || (sched.Status.ActiveRunUID != "" && run.UID != sched.Status.ActiveRunUID):
		r.recordFinished(sched, &v1.WorkflowScheduleLastRun{
			Cycle:      sched.Status.Cycles,
			RunName:    sched.Status.ActiveRun,
			RunUID:     sched.Status.ActiveRunUID,
			Phase:      v1.WorkflowRunFailed,
			Reason:     "RunLost",
			Message:    "the active WorkflowRun identity changed",
			FinishedAt: new(metav1.NewTime(now)),
		})
		return true, ctrl.Result{RequeueAfter: reconcileSoon}, nil
	}

	sched.Status.ActiveRunUID = run.UID
	if !run.Status.Phase.Terminal() {
		if r.shouldReplace(sched, now) && !run.Spec.Cancel {
			if run.Annotations == nil {
				run.Annotations = map[string]string{}
			}
			run.Annotations[scheduleReplacedAnnotation] = "true"
			run.Spec.Cancel = true
			if err := r.Update(ctx, run); err != nil {
				return false, ctrl.Result{}, err
			}
		}
		setReady(sched, metav1.ConditionTrue, "Running", fmt.Sprintf("cycle %d active (%s)", sched.Status.Cycles, run.Name))
		return false, ctrl.Result{RequeueAfter: waitInterval}, nil
	}

	reason := run.Status.Reason
	if run.Status.Phase == v1.WorkflowRunCanceled && run.Annotations[scheduleReplacedAnnotation] == "true" {
		reason = reasonReplaced
	}
	last := &v1.WorkflowScheduleLastRun{
		Cycle:        sched.Status.Cycles,
		RunName:      run.Name,
		RunUID:       run.UID,
		Phase:        run.Status.Phase,
		Reason:       reason,
		Message:      run.Status.Message,
		LandedCommit: landedCommit(run),
		FinishedAt:   new(metav1.NewTime(now)),
	}
	if sched.Spec.CarryForwardOutput {
		out, stepName, outBytes, dropped := selectCarryForwardOutput(run, sched.Spec.CarryForwardStep)
		last.Output = out
		last.OutputBytes = outBytes
		last.OutputDropped = dropped
		if r.Recorder != nil {
			switch {
			case dropped:
				r.Recorder.Eventf(sched, nil, corev1.EventTypeWarning, "CarryForwardDropped", "Truncate",
					"Cycle %d (%s) step %q output (%d bytes) exceeds the %d-byte carry-forward limit and was omitted",
					last.Cycle, last.RunName, stepName, outBytes, maxCarryForwardBytes)
			case sched.Spec.CarryForwardStep != "" && stepName == "" && last.Phase == v1.WorkflowRunSucceeded:
				r.Recorder.Eventf(sched, nil, corev1.EventTypeWarning, "CarryForwardStepMissing", "CarryForward",
					"Cycle %d (%s) produced no JSON output for carryForwardStep %q",
					last.Cycle, last.RunName, sched.Spec.CarryForwardStep)
			}
		}
	}
	switch {
	case last.LandedCommit != "":
		sched.Status.LastPublishedCommit = last.LandedCommit
	case last.Reason == reasonTargetAdvanced:
		sched.Status.LastPublishedCommit = ""
	}
	r.recordFinished(sched, last)
	return true, ctrl.Result{RequeueAfter: reconcileSoon}, nil
}

func (r *Reconciler) recordFinished(sched *v1.WorkflowSchedule, last *v1.WorkflowScheduleLastRun) {
	sched.Status.LastRun = last
	sched.Status.ActiveRun = ""
	sched.Status.ActiveRunUID = ""
	if r.Recorder == nil {
		return
	}
	if last.Phase == v1.WorkflowRunSucceeded {
		r.Recorder.Eventf(sched, nil, corev1.EventTypeNormal, "CycleSucceeded", "Complete",
			"Cycle %d (%s) succeeded", last.Cycle, last.RunName)
	} else {
		r.Recorder.Eventf(sched, nil, corev1.EventTypeWarning, "CycleFailed", "Fail",
			"Cycle %d (%s) ended %s/%s", last.Cycle, last.RunName, last.Phase, last.Reason)
	}
}

func (r *Reconciler) shouldReplace(sched *v1.WorkflowSchedule, now time.Time) bool {
	if sched.Spec.Suspend ||
		(sched.Spec.MaxCycles > 0 && sched.Status.Cycles >= sched.Spec.MaxCycles) ||
		sched.Spec.Mode == v1.WorkflowScheduleContinuous ||
		sched.Spec.ConcurrencyPolicy != v1.WorkflowScheduleReplace ||
		sched.Status.LastScheduledTime == nil || sched.Spec.IntervalSeconds <= 0 {
		return false
	}
	due := sched.Status.LastScheduledTime.Add(time.Duration(sched.Spec.IntervalSeconds) * time.Second)
	return !now.Before(due)
}

func effectiveHistoryLimit(sched *v1.WorkflowSchedule) int32 {
	if sched.Spec.HistoryLimit > 0 {
		return sched.Spec.HistoryLimit
	}
	return defaultHistoryLimit
}

func (r *Reconciler) launchNextCycle(ctx context.Context, sched *v1.WorkflowSchedule, now time.Time) (ctrl.Result, error) {
	nextCycle := sched.Status.Cycles + 1
	cycleCtx := backlog.ScheduleCycleContext{Cycle: nextCycle}
	if sched.Spec.CarryForwardOutput && sched.Status.LastRun != nil {
		cycleCtx.LastPhase = string(sched.Status.LastRun.Phase)
		cycleCtx.LastReason = sched.Status.LastRun.Reason
		cycleCtx.LastMessage = sched.Status.LastRun.Message
		if sched.Status.LastRun.Output != "" {
			cycleCtx.PriorOutput = json.RawMessage(sched.Status.LastRun.Output)
		}
	}
	spec, digest, err := backlog.LoadAndRenderScheduleRecipe(ctx, r.reader(), sched, cycleCtx)
	if err != nil {
		if errors.Is(err, backlog.ErrInvalidRecipe) {
			setReady(sched, metav1.ConditionFalse, "InvalidRecipe", err.Error())
			sched.Status.NextRunTime = nil
			return ctrl.Result{RequeueAfter: waitInterval}, nil
		}
		return ctrl.Result{}, err
	}

	runName := fmt.Sprintf("sched-%s-%d", sched.UID, nextCycle)
	runLabels := map[string]string{
		v1.LabelOwnerKind: "WorkflowSchedule",
	}
	if len(validation.IsValidLabelValue(sched.Name)) == 0 {
		runLabels[v1.LabelOwnerName] = sched.Name
		runLabels[v1.LabelScheduleName] = sched.Name
	}
	run := &v1.WorkflowRun{
		Name:      runName,
		Namespace: sched.Namespace,
		Labels:    runLabels,
		OwnerReferences: []metav1.OwnerReference{
			*metav1.NewControllerRef(sched, v1.GroupVersion.WithKind("WorkflowSchedule")),
		},
		Annotations: map[string]string{
			recipeDigestAnnotation:  digest,
			recipeNameAnnotation:    sched.Spec.Recipe.Name + "/" + sched.Spec.Recipe.Key,
			scheduleCycleAnnotation: fmt.Sprintf("%d", nextCycle),
		},
		Spec: spec,
	}
	err = r.Create(ctx, run)
	switch {
	case apierrors.IsAlreadyExists(err):
		existing := &v1.WorkflowRun{}
		if getErr := r.reader().Get(ctx, client.ObjectKeyFromObject(run), existing); getErr != nil {
			return ctrl.Result{}, getErr
		}
		if !metav1.IsControlledBy(existing, sched) {
			setReady(sched, metav1.ConditionFalse, "InvalidWorkflowRun",
				fmt.Sprintf("WorkflowRun %s already exists and is not owned by this schedule", existing.Name))
			return ctrl.Result{RequeueAfter: waitInterval}, nil
		}
		run = existing
	case apierrors.IsInvalid(err), apierrors.IsForbidden(err):
		setReady(sched, metav1.ConditionFalse, "InvalidWorkflowRun", err.Error())
		return ctrl.Result{RequeueAfter: waitInterval}, nil
	case err != nil:
		return ctrl.Result{}, err
	}

	sched.Status.Cycles = nextCycle
	sched.Status.ActiveRun = run.Name
	sched.Status.ActiveRunUID = run.UID
	sched.Status.LastScheduledTime = new(metav1.NewTime(now))
	sched.Status.NextRunTime = nil
	if sched.Spec.TriggerNonce != "" {
		sched.Status.LastHandledTriggerNonce = sched.Spec.TriggerNonce
	}
	setReady(sched, metav1.ConditionTrue, "Running", fmt.Sprintf("started cycle %d (%s)", nextCycle, run.Name))
	if r.Recorder != nil {
		r.Recorder.Eventf(sched, nil, corev1.EventTypeNormal, "CycleStarted", "Start",
			"Started cycle %d (%s)", nextCycle, run.Name)
	}
	return ctrl.Result{RequeueAfter: waitInterval}, nil
}

func (r *Reconciler) pruneHistory(ctx context.Context, sched *v1.WorkflowSchedule) error {
	limit := int(sched.Spec.HistoryLimit)
	if limit <= 0 {
		limit = defaultHistoryLimit
	}
	list := &v1.WorkflowRunList{}
	if err := r.reader().List(ctx, list, client.InNamespace(sched.Namespace)); err != nil {
		return err
	}
	var finished []v1.WorkflowRun
	for _, run := range list.Items {
		if metav1.IsControlledBy(&run, sched) && run.Status.Phase.Terminal() && run.DeletionTimestamp == nil {
			finished = append(finished, run)
		}
	}
	if len(finished) <= limit {
		return nil
	}
	slices.SortFunc(finished, func(a, b v1.WorkflowRun) int {
		if c := a.CreationTimestamp.Compare(b.CreationTimestamp.Time); c != 0 {
			return c
		}
		return cmp.Compare(a.Name, b.Name)
	})
	for i := range len(finished) - limit {
		if err := client.IgnoreNotFound(r.Delete(ctx, &finished[i])); err != nil {
			return err
		}
	}
	return nil
}

func nextRunTime(sched *v1.WorkflowSchedule, now time.Time) time.Time {
	if sched.Status.Cycles == 0 {
		return now
	}
	mode := sched.Spec.Mode
	if mode == "" {
		mode = v1.WorkflowScheduleInterval
	}
	cooldown := time.Duration(defaultCooldownSeconds) * time.Second
	if sched.Spec.CooldownSeconds != nil {
		cooldown = time.Duration(*sched.Spec.CooldownSeconds) * time.Second
	}
	backoff := time.Duration(defaultFailureBackoffSeconds) * time.Second
	if sched.Spec.FailureBackoffSeconds != nil {
		backoff = time.Duration(*sched.Spec.FailureBackoffSeconds) * time.Second
	}
	lastReplaced := sched.Status.LastRun != nil &&
		sched.Status.LastRun.Phase == v1.WorkflowRunCanceled &&
		sched.Status.LastRun.Reason == reasonReplaced
	lastFailed := sched.Status.LastRun != nil && sched.Status.LastRun.Phase != v1.WorkflowRunSucceeded && !lastReplaced
	var finishedAt time.Time
	if sched.Status.LastRun != nil && sched.Status.LastRun.FinishedAt != nil {
		finishedAt = sched.Status.LastRun.FinishedAt.Time
	}

	if mode == v1.WorkflowScheduleContinuous {
		delay := cooldown
		if lastFailed {
			delay = backoff
		}
		if finishedAt.IsZero() {
			return now
		}
		return finishedAt.Add(delay)
	}
	var next time.Time
	if sched.Status.LastScheduledTime != nil {
		next = sched.Status.LastScheduledTime.Add(time.Duration(sched.Spec.IntervalSeconds) * time.Second)
	}
	if lastFailed && !finishedAt.IsZero() {
		if retryAt := finishedAt.Add(backoff); retryAt.After(next) {
			next = retryAt
		}
	}
	return next
}

func validateSchedule(spec v1.WorkflowScheduleSpec) error {
	if bad := validation.IsDNS1123Subdomain(spec.AgentSet); len(bad) != 0 {
		return fmt.Errorf("agentSet: %s", strings.Join(bad, ", "))
	}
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
	mode := spec.Mode
	if mode == "" {
		mode = v1.WorkflowScheduleInterval
	}
	if mode != v1.WorkflowScheduleInterval && mode != v1.WorkflowScheduleContinuous {
		return fmt.Errorf("unsupported schedule mode %q", mode)
	}
	if spec.ConcurrencyPolicy != "" &&
		spec.ConcurrencyPolicy != v1.WorkflowScheduleForbid &&
		spec.ConcurrencyPolicy != v1.WorkflowScheduleReplace {
		return fmt.Errorf("unsupported concurrencyPolicy %q", spec.ConcurrencyPolicy)
	}
	if mode == v1.WorkflowScheduleInterval && spec.IntervalSeconds < 10 {
		return errors.New("intervalSeconds must be at least 10 for Interval mode")
	}
	if spec.CarryForwardStep != "" {
		if !spec.CarryForwardOutput {
			return errors.New("carryForwardStep requires carryForwardOutput")
		}
		if len(spec.CarryForwardStep) > 63 {
			return errors.New("carryForwardStep must be at most 63 characters")
		}
	}
	return nil
}

func setReady(sched *v1.WorkflowSchedule, status metav1.ConditionStatus, reason, msg string) {
	meta.SetStatusCondition(&sched.Status.Conditions, metav1.Condition{
		Type:               v1.WorkflowScheduleConditionReady,
		Status:             status,
		Reason:             reason,
		Message:            msg,
		ObservedGeneration: sched.Generation,
	})
}

func landedCommit(run *v1.WorkflowRun) string {
	for _, step := range slices.Backward(run.Status.Steps) {
		if step.LandedCommit != "" {
			return step.LandedCommit
		}
	}
	return ""
}

func selectCarryForwardOutput(run *v1.WorkflowRun, stepName string) (string, string, int32, bool) {
	if stepName != "" {
		for _, step := range run.Status.Steps {
			if step.Name != stepName {
				continue
			}
			return compactCarryForwardOutput(step)
		}
		return "", "", 0, false
	}
	for _, step := range slices.Backward(run.Status.Steps) {
		if step.Output == nil || len(step.Output.Raw) == 0 {
			continue
		}
		return compactCarryForwardOutput(step)
	}
	return "", "", 0, false
}

func compactCarryForwardOutput(step v1.WorkflowStepStatus) (string, string, int32, bool) {
	if step.Output == nil || len(step.Output.Raw) == 0 {
		return "", "", 0, false
	}
	var compact bytes.Buffer
	if err := json.Compact(&compact, step.Output.Raw); err != nil {
		return "", step.Name, 0, false
	}
	size := int32(compact.Len())
	if compact.Len() > maxCarryForwardBytes {
		return "", step.Name, size, true
	}
	return compact.String(), step.Name, size, false
}

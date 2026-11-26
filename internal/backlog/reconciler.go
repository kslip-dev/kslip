/*
Copyright The Slipway Authors.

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
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/validation"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	v1 "github.com/tflynn3/slipway/api/v1alpha1"
	"github.com/tflynn3/slipway/internal/change"
)

const (
	backlogFinalizer = "slipway.dev/workflowbacklog"
	runFinalizer     = "slipway.dev/backlog-run"
	reconcileSoon    = time.Millisecond
	waitInterval     = 5 * time.Second
)

// Reconciler advances one child at a time and records its outcome before advancing.
type Reconciler struct {
	client.Client
	APIReader client.Reader
}

type backlogState struct {
	*Reconciler
	backlog *v1.WorkflowBacklog
}

var errStopping = errors.New("backlog is stopping")

// +kubebuilder:rbac:groups=slipway.dev,resources=workflowbacklogs,verbs=get;list;watch;update;patch
// +kubebuilder:rbac:groups=slipway.dev,resources=workflowbacklogs/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=slipway.dev,resources=workflowbacklogs/finalizers,verbs=update
// +kubebuilder:rbac:groups=slipway.dev,resources=workflowruns,verbs=create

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
	result, err := (backlogState{Reconciler: r, backlog: object}).advance(ctx)
	if !equality.Semantic.DeepEqual(stored, &object.Status) {
		err = errors.Join(err, r.Status().Update(ctx, object))
	}
	return result, err
}

func (s backlogState) advance(ctx context.Context) (ctrl.Result, error) {
	b := s.backlog
	if b.Status.Phase == v1.BacklogStopping {
		return s.stop(ctx)
	}
	switch {
	case b.Spec.Cancel || !b.DeletionTimestamp.IsZero():
		b.Status.Phase, b.Status.Reason = v1.BacklogStopping, "Canceled"
		return soon(), nil
	case b.Status.Deadline != nil && !time.Now().Before(b.Status.Deadline.Time):
		b.Status.Phase, b.Status.Reason = v1.BacklogStopping, "DeadlineExceeded"
		return soon(), nil
	case b.Status.Phase == v1.BacklogPaused:
		return s.wait(), nil
	case b.Status.Deadline == nil:
		if err := validateBacklog(b.Spec); err != nil {
			return s.pause("InvalidBacklog", err), nil
		}
		b.Status.Deadline = new(metav1.NewTime(b.CreationTimestamp.Add(time.Duration(b.Spec.TimeoutSeconds) * time.Second)))
		b.Status.Phase = v1.BacklogRunning
		return soon(), nil
	}

	current, attempt := s.current()
	switch {
	case attempt == nil:
		return s.plan(ctx, 0, nil)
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
		names[item.Name] = true
	}
	return nil
}

func (s backlogState) current() (*v1.WorkflowBacklogItemStatus, *v1.WorkflowBacklogAttempt) {
	items := s.backlog.Status.Items
	if len(items) == 0 {
		return nil, nil
	}
	item := &items[len(items)-1]
	return item, &item.Attempts[len(item.Attempts)-1]
}

func (s backlogState) plan(ctx context.Context, index int, current *v1.WorkflowBacklogItemStatus) (ctrl.Result, error) {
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
	current.Attempts = append(current.Attempts, v1.WorkflowBacklogAttempt{RunName: name})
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
		attempt.Phase, attempt.Reason = v1.WorkflowRunFailed, "RunLost"
		attempt.Message = "the active WorkflowRun disappeared or was replaced"
		if !create {
			return s.finishStop(), nil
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
	s.recordOutcome(run, attempt)
	// Persist the outcome before releasing the child's deletion protection.
	return soon(), nil
}

func (s backlogState) advanceAfterRun(
	ctx context.Context, current *v1.WorkflowBacklogItemStatus, attempt *v1.WorkflowBacklogAttempt,
) (ctrl.Result, error) {
	if err := s.releaseRun(ctx, attempt); err != nil {
		return ctrl.Result{}, err
	}
	index := len(s.backlog.Status.Items) - 1
	item := s.backlog.Spec.Items[index]
	hasRepo := s.backlog.Spec.Repository != ""
	completed := attempt.Phase == v1.WorkflowRunSucceeded && (!hasRepo || attempt.LandedCommit != "")
	switch {
	case completed:
		if index == len(s.backlog.Spec.Items)-1 {
			s.backlog.Status.Phase, s.backlog.Status.Reason = v1.BacklogSucceeded, "Completed"
			return ctrl.Result{}, nil
		}
		return s.plan(ctx, index+1, nil)
	case repairableRejection(attempt.Reason) && withinRepairBudget(current.Attempts, item.RepairAttempts):
		return s.plan(ctx, index, current)
	default:
		return s.pause("ItemBlocked", fmt.Errorf("item %s: %s", item.Name, outcomeMessage(attempt, hasRepo))), nil
	}
}

// Attempt reasons that let an item retry instead of pausing.
const (
	reasonVerificationRejected = "VerificationRejected"
	reasonGateRejected         = "GateRejected"
	reasonTargetAdvanced       = "TargetAdvanced"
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
	if err := s.releaseRun(ctx, attempt); err != nil {
		return ctrl.Result{}, err
	}
	return s.finishStop(), nil
}

func (s backlogState) finishStop() ctrl.Result {
	s.backlog.Status.Phase = v1.BacklogCanceled
	if s.backlog.Status.Reason == "DeadlineExceeded" {
		s.backlog.Status.Phase = v1.BacklogTimedOut
	}
	// Terminal reconciliation also handles deletion of the backlog itself.
	return soon()
}

func (s backlogState) pause(reason string, err error) ctrl.Result {
	s.backlog.Status.Phase, s.backlog.Status.Reason = v1.BacklogPaused, reason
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
	if s.backlog.Status.Deadline == nil {
		return ctrl.Result{}
	}
	return ctrl.Result{RequeueAfter: max(reconcileSoon, min(waitInterval, time.Until(s.backlog.Status.Deadline.Time)))}
}

func soon() ctrl.Result {
	return ctrl.Result{RequeueAfter: reconcileSoon}
}

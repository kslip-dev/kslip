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

// Package seat dispatches queued assignments to the Sessions of AgentClaims.
package seat

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/events"
	"k8s.io/client-go/util/workqueue"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
	"sigs.k8s.io/controller-runtime/pkg/source"

	kslipv1alpha1 "github.com/kslip-dev/kslip/api/v1alpha1"
	"github.com/kslip-dev/kslip/internal/kagent"
	"github.com/kslip-dev/kslip/internal/telemetry"
)

const (
	callbackPath           = "/a2a/callbacks/"
	claimField             = "spec.claimName"
	phaseField             = "status.phase"
	pollInterval           = 10 * time.Second
	defaultDeadlineSeconds = 1800

	// A send's local deadline bounds attempts by another reconciler. kagent
	// also fences an uncommitted send when its two-minute reservation expires.
	sendTimeout         = 30 * time.Second
	dispatchReservation = 2 * time.Minute
	maxResultText       = 32 << 10
	maxStatusMessage    = 1 << 10
	maxEncodedData      = 512 << 10
	maxJSONResultText   = 256 << 10

	stopRequested          = "Canceled"
	stopDeadline           = "DeadlineExceeded"
	stopInputDeadline      = "InputTimedOut"
	stopWorkflowLost       = "WorkflowLost"
	stopWorkflowStopped    = "WorkflowStopped"
	stopUnconfirmedMessage = "The seat is waiting for kagent to confirm that the task stopped"
)

// Reconciler processes each seat's queue with one admitted Assignment at a time.
type Reconciler struct {
	client.Client
	// APIReader makes admission and cancellation decisions from current state.
	APIReader       client.Reader
	Tasks           kagent.Tasks
	Sessions        kagent.Sessions
	Recorder        events.EventRecorder
	CallbackBaseURL string
	Notices         *NoticeQueue
}

// +kubebuilder:rbac:groups=kslip.dev,resources=assignments,verbs=get;list;watch;update;patch;delete
// +kubebuilder:rbac:groups=kslip.dev,resources=assignments/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=kslip.dev,resources=assignments/finalizers,verbs=update

// Reconcile reads the queue for one AgentClaim. The claim's status serializes
// admission with Session replacement and identifies the reserved binding.
func (r *Reconciler) Reconcile(ctx context.Context, request ctrl.Request) (ctrl.Result, error) {
	readSource := readAfterWatchOrPoll
	if r.Notices.take(request.NamespacedName) {
		notificationReconciles.Inc()
		readSource = readAfterNotification
	}
	reader := r.reader()
	queue := &kslipv1alpha1.AssignmentList{}
	if err := reader.List(ctx, queue, client.InNamespace(request.Namespace),
		client.MatchingFieldsSelector{Selector: queueSelector(request.Name)}); err != nil {
		return ctrl.Result{}, err
	}
	claim := &kslipv1alpha1.AgentClaim{}
	if err := reader.Get(ctx, request.NamespacedName, claim); err != nil {
		if !apierrors.IsNotFound(err) {
			return ctrl.Result{}, err
		}
		claim = nil
	}
	slices.SortFunc(queue.Items, func(a, b kslipv1alpha1.Assignment) int {
		if age := a.CreationTimestamp.Compare(b.CreationTimestamp.Time); age != 0 {
			return age
		}
		return cmp.Compare(a.Name, b.Name)
	})

	now := time.Now()
	active := reservedAssignment(claim, queue.Items)

	// Finish queued cancellations and recover admitted work even when a claim
	// has been deleted or its binding is gone.
	var first *kslipv1alpha1.Assignment
	for i := range queue.Items {
		work := &queue.Items[i]
		if work == active {
			continue
		}
		if reason := stopReason(claim, work, now); work.Status.SessionID != "" || reason != "" {
			return r.stop(ctx, work, now, reason)
		}
		if work.Status.Phase == "" {
			return changed(), r.status(ctx, work, kslipv1alpha1.AssignmentPending, "Queued", "")
		}
		if first == nil {
			first = work
		}
	}

	if active != nil {
		return r.advance(ctx, claim, active, now, readSource)
	}
	if claim != nil && claim.Status.ActiveAssignment != nil {
		// Admission can commit after the queue list. Read the reservation's
		// object separately before clearing it, so another owner cannot
		// discard a live reservation based on that older list.
		work := &kslipv1alpha1.Assignment{}
		reservation := claim.Status.ActiveAssignment
		err := reader.Get(ctx, client.ObjectKey{Namespace: claim.Namespace, Name: reservation.Name}, work)
		if err != nil && !apierrors.IsNotFound(err) {
			return ctrl.Result{}, err
		}
		if err == nil && string(work.UID) == reservation.UID && !work.Status.Phase.Terminal() {
			return poll(), nil
		}
		if shouldResetSession(claim, work, err == nil && string(work.UID) == reservation.UID, reservation.SessionID) {
			claim.Status.ResetSessionID = reservation.SessionID
		}
		claim.Status.ActiveAssignment = nil
		return changed(), r.Status().Update(ctx, claim)
	}
	return r.admit(ctx, claim, first)
}

func shouldResetSession(
	claim *kslipv1alpha1.AgentClaim, work *kslipv1alpha1.Assignment, found bool, sessionID string,
) bool {
	if claim.Status.Session == nil || claim.Status.Session.ID != sessionID {
		return false
	}
	switch claim.Spec.ResetPolicy {
	case kslipv1alpha1.ResetAfterAssignment:
		return true
	case kslipv1alpha1.ResetOnFailure:
		return !found || work.Status.Phase != kslipv1alpha1.AssignmentSucceeded
	default:
		return false
	}
}

func queueSelector(claim string) fields.Selector {
	return fields.AndSelectors(fields.OneTermEqualSelector(claimField, claim), nonterminalAssignments())
}

func nonterminalAssignments() fields.Selector {
	return fields.AndSelectors(
		fields.OneTermNotEqualSelector(phaseField, string(kslipv1alpha1.AssignmentSucceeded)),
		fields.OneTermNotEqualSelector(phaseField, string(kslipv1alpha1.AssignmentFailed)),
		fields.OneTermNotEqualSelector(phaseField, string(kslipv1alpha1.AssignmentCanceled)),
	)
}

func reservedAssignment(claim *kslipv1alpha1.AgentClaim, queue []kslipv1alpha1.Assignment) *kslipv1alpha1.Assignment {
	if claim == nil || claim.Status.ActiveAssignment == nil {
		return nil
	}
	reservation := claim.Status.ActiveAssignment
	for i := range queue {
		work := &queue[i]
		if work.Name == reservation.Name && string(work.UID) == reservation.UID && !work.Status.Phase.Terminal() {
			return work
		}
	}
	return nil
}

func stopReason(claim *kslipv1alpha1.AgentClaim, work *kslipv1alpha1.Assignment, now time.Time) string {
	if work.Status.StopReason != "" {
		return work.Status.StopReason
	}
	if work.Spec.Cancel || !work.DeletionTimestamp.IsZero() {
		return stopRequested
	}
	if work.Status.SessionID != "" && (claim == nil || !claim.DeletionTimestamp.IsZero()) {
		return "ClaimLost"
	}
	if work.Status.SessionID != "" && (claim.Status.Session == nil || claim.Status.Session.ID != work.Status.SessionID ||
		string(claim.UID) != work.Status.ClaimUID) {
		return "SessionLost"
	}
	seconds := int32(defaultDeadlineSeconds)
	if work.Spec.DeadlineSeconds != nil {
		seconds = *work.Spec.DeadlineSeconds
	}
	if !work.CreationTimestamp.IsZero() && !now.Before(work.CreationTimestamp.Add(time.Duration(seconds)*time.Second)) {
		return stopDeadline
	}
	if work.Status.InputDeadline != nil && !now.Before(work.Status.InputDeadline.Time) {
		return stopInputDeadline
	}
	return ""
}

// stop keeps the reservation until kagent confirms cancellation. When an
// opening send has no task ID yet, recover it only in the selected Session.
func (r *Reconciler) stop(
	ctx context.Context, work *kslipv1alpha1.Assignment, now time.Time, reason string,
) (ctrl.Result, error) {
	if reason == "" {
		reason = "SessionLost"
	}
	waiting := kagent.TaskState(reason).Waiting()
	if work.Status.SessionID != "" && work.Status.Phase != kslipv1alpha1.AssignmentStopping {
		work.Status.StopReason = reason
		return changed(), r.status(ctx, work, kslipv1alpha1.AssignmentStopping, reason, "")
	}
	task, stopped, err := r.stopTask(ctx, work, now)
	if err != nil {
		if work.Status.Reason != "StopUnconfirmed" {
			detail := stopUnconfirmedMessage
			if waiting && work.Status.Message != "" {
				detail = work.Status.Message
			}
			err = errors.Join(err, r.status(ctx, work, kslipv1alpha1.AssignmentStopping,
				"StopUnconfirmed", detail))
		}
		return ctrl.Result{}, err
	}
	if !stopped {
		return poll(), nil
	}
	work.Status.SendUntil, work.Status.SendingReply = nil, nil
	if task != nil && task.State != kagent.TaskCanceled {
		// Preserve the agent's outcome if it settled before the stop.
		return r.observe(ctx, work, task, "")
	}
	if task != nil {
		work.Status.TaskID = task.ID
	}
	phase, message := stopOutcome(reason)
	if waiting && work.Status.Message != "" && work.Status.Message != stopUnconfirmedMessage {
		message = work.Status.Message
	}
	return changed(), r.status(ctx, work, phase, reason, message)
}

func (r *Reconciler) stopTask(ctx context.Context, work *kslipv1alpha1.Assignment, now time.Time) (*kagent.Task, bool, error) {
	id, session := work.Status.TaskID, work.Status.SessionID
	if id == "" {
		if work.Status.SendUntil == nil {
			return nil, true, nil
		}
		task, err := r.Tasks.FindTaskByOpeningMessage(ctx, session, string(work.UID))
		if errors.Is(err, kagent.ErrNotFound) {
			return nil, true, nil
		}
		if err != nil {
			if r.fastFailDeadSession(ctx, session, err) {
				return nil, true, nil
			}
			return nil, false, err
		}
		if task == nil {
			// A canceled activity's response can precede a late kagent save.
			// Only the server's dispatch expiry excludes a late acceptance.
			return nil, !now.Before(work.Status.SendUntil.Add(dispatchReservation)), nil
		}
		if task.State.Settled() && !task.State.Waiting() {
			return task, true, nil
		}
		id = task.ID
	}
	task, err := r.Tasks.Cancel(ctx, session, id)
	if errors.Is(err, kagent.ErrNotFound) {
		return nil, true, nil
	}
	if err != nil {
		if r.fastFailDeadSession(ctx, session, err) {
			return nil, true, nil
		}
		return nil, false, err
	}
	if !task.State.Settled() || task.State.Waiting() {
		return nil, false, fmt.Errorf("task %s is still %s after cancellation", id, task.State)
	}
	return task, true, nil
}

// fastFailDeadSession reports whether a failed stop RPC targeted a Session that
// kagent already confirms is crashed, failed, deleted, or gone — or whose actor
// explicitly reported ACTOR_STATE_CRASHED — so the seat does not wedge forever
// waiting for a dead runtime to confirm cancellation. When the Session itself is
// crashed or failed, it is best-effort force-deleted so AgentClaimReconciler can
// rebind cleanly without blocking on ErrBusy / RebindWaitingForIdle.
func (r *Reconciler) fastFailDeadSession(ctx context.Context, sessionID string, rpcErr error) bool {
	crashedErr := isCrashedActorError(rpcErr)
	dead, state := r.sessionCannotRun(ctx, sessionID)
	if !dead && !crashedErr {
		return false
	}
	if r.Sessions != nil && sessionID != "" &&
		(crashedErr || state == kagent.SessionCrashed || state == kagent.SessionFailed) {
		_ = r.Sessions.Delete(ctx, sessionID, true)
	}
	return true
}

func (r *Reconciler) sessionCannotRun(ctx context.Context, sessionID string) (bool, kagent.SessionState) {
	if r.Sessions == nil || sessionID == "" {
		return false, ""
	}
	sess, err := r.Sessions.Get(ctx, sessionID)
	if errors.Is(err, kagent.ErrNotFound) {
		return true, kagent.SessionDeleted
	}
	if err != nil {
		return false, ""
	}
	switch sess.State {
	case kagent.SessionCrashed, kagent.SessionFailed, kagent.SessionDeleted:
		return true, sess.State
	default:
		return false, sess.State
	}
}

func isCrashedActorError(err error) bool {
	return err != nil && strings.Contains(err.Error(), "ACTOR_STATE_CRASHED")
}

func stopOutcome(reason string) (kslipv1alpha1.AssignmentPhase, string) {
	switch reason {
	case stopRequested:
		return kslipv1alpha1.AssignmentCanceled, "The assignment was canceled"
	case stopDeadline:
		return kslipv1alpha1.AssignmentFailed, "The assignment reached its deadline"
	case stopInputDeadline:
		return kslipv1alpha1.AssignmentFailed, "The assignment did not receive input or authorization in time"
	case stopWorkflowLost:
		return kslipv1alpha1.AssignmentFailed, "The owning WorkflowRun is no longer available"
	case stopWorkflowStopped:
		return kslipv1alpha1.AssignmentFailed, "The owning WorkflowRun does not allow dispatch"
	case string(kagent.TaskInputRequired), string(kagent.TaskAuthRequired):
		return kslipv1alpha1.AssignmentFailed, "The assignment stopped because it needed an answer"
	case "ReplyRejected":
		return kslipv1alpha1.AssignmentFailed, "kagent rejected the reply"
	default:
		return kslipv1alpha1.AssignmentFailed, "The seat lost its selected Session"
	}
}

func (r *Reconciler) admit(ctx context.Context, claim *kslipv1alpha1.AgentClaim, work *kslipv1alpha1.Assignment) (ctrl.Result, error) {
	switch {
	case work == nil:
		return ctrl.Result{}, nil
	case claim == nil, !claim.DeletionTimestamp.IsZero(), claim.Status.Phase != kslipv1alpha1.AgentClaimBound,
		claim.Status.Session == nil, claim.Status.Replacing, claim.Status.PendingReset():
		return poll(), nil
	}
	if controllerutil.AddFinalizer(work, kslipv1alpha1.AssignmentFinalizer) {
		return changed(), r.Update(ctx, work)
	}
	claim.Status.ActiveAssignment = &kslipv1alpha1.SeatAssignment{
		Name: work.Name, UID: string(work.UID), SessionID: claim.Status.Session.ID,
	}
	return changed(), r.Status().Update(ctx, claim)
}

func (r *Reconciler) advance(
	ctx context.Context, claim *kslipv1alpha1.AgentClaim, work *kslipv1alpha1.Assignment, now time.Time, readSource string,
) (ctrl.Result, error) {
	if reason := stopReason(claim, work, now); reason != "" {
		return r.stop(ctx, work, now, reason)
	}
	if work.Status.SessionID == "" {
		work.Status.ClaimUID = string(claim.UID)
		work.Status.SessionID = claim.Status.ActiveAssignment.SessionID
		return changed(), r.status(ctx, work, kslipv1alpha1.AssignmentSending, "Admitted", "")
	}
	if work.Status.Phase == kslipv1alpha1.AssignmentSending {
		return r.send(ctx, work, now)
	}
	if work.Status.Phase == kslipv1alpha1.AssignmentInputRequired || work.Status.Phase == kslipv1alpha1.AssignmentAuthRequired {
		if reply := work.Spec.Reply; reply != nil && reply.ID != work.Status.LastReplyID {
			work.Status.SendingReply = reply.DeepCopy()
			work.Status.InputDeadline = nil
			return changed(), r.status(ctx, work, kslipv1alpha1.AssignmentSending, "Replying", "")
		}
	}
	task, err := r.Tasks.Get(ctx, work.Status.SessionID, work.Status.TaskID)
	if errors.Is(err, kagent.ErrNotFound) {
		err := r.status(ctx, work, kslipv1alpha1.AssignmentFailed, "TaskLost", "The task is no longer available")
		recordTaskRead(readSource, readLost, err)
		return changed(), err
	}
	if err != nil {
		recordTaskRead(readSource, "", err)
		if isCrashedActorError(err) {
			return r.stop(ctx, work, now, "SessionLost")
		}
		if dead, state := r.sessionCannotRun(ctx, work.Status.SessionID); dead && state != kagent.SessionCrashed {
			return r.stop(ctx, work, now, "SessionLost")
		}
		return ctrl.Result{}, err
	}
	return r.observe(ctx, work, task, readSource)
}

// send records an attempt before opening the task. A failed or interrupted
// attempt retries with the same message and the same Session even after a
// controller restart or a revision change.
func (r *Reconciler) send(ctx context.Context, work *kslipv1alpha1.Assignment, now time.Time) (ctrl.Result, error) {
	if until := work.Status.SendUntil; until != nil && now.Before(until.Time) {
		return ctrl.Result{RequeueAfter: min(pollInterval, until.Sub(now))}, nil
	}
	workflowDeadline, reason, err := r.workflowCutoff(ctx, work)
	if err != nil {
		return ctrl.Result{}, err
	}
	if reason != "" {
		return r.stop(ctx, work, time.Now(), reason)
	}
	work.Status.SendUntil = new(metav1.NewTime(now.Add(sendTimeout)))
	if err := r.Status().Update(ctx, work); err != nil {
		return ctrl.Result{}, err
	}
	message := kagent.Message{
		ID: string(work.UID), Text: work.Spec.Text, CallbackURL: r.callbackURL(work),
	}
	if reply := work.Status.SendingReply; reply != nil {
		message.ID += "-" + reply.ID
		message.Text, message.TaskID = reply.Text, work.Status.TaskID
	}
	deadline := work.Status.SendUntil.Time
	if !workflowDeadline.IsZero() && workflowDeadline.Before(deadline) {
		deadline = workflowDeadline
	}
	sendCtx, cancel := context.WithDeadline(ctx, deadline)
	defer cancel()
	started := time.Now()
	task, err := r.Tasks.Send(sendCtx, work.Status.SessionID, message)
	recordSend(started, message.TaskID != "", err)
	switch {
	case errors.Is(err, kagent.ErrNotFound):
		return changed(), r.status(ctx, work, kslipv1alpha1.AssignmentFailed, "TaskLost", "The selected Session or task is no longer available")
	case errors.Is(err, kagent.ErrInvalid):
		if work.Status.SendingReply != nil {
			// The task could have ended while accepting the reply. Read its
			// actual outcome before letting another assignment use the seat.
			work.Status.StopReason = "ReplyRejected"
			return changed(), r.status(ctx, work, kslipv1alpha1.AssignmentStopping, "ReplyRejected", "kagent rejected the reply")
		}
		return changed(), r.status(ctx, work, kslipv1alpha1.AssignmentFailed, "SendRejected", "kagent rejected the assignment")
	case err != nil:
		return ctrl.Result{}, err
	}
	work.Status.SendUntil = nil
	if reply := work.Status.SendingReply; reply != nil {
		work.Status.LastReplyID = reply.ID
		work.Status.SendingReply = nil
	}
	return r.observe(ctx, work, task, "")
}

// workflowCutoff checks the live owner before a queued Assignment sends work.
func (r *Reconciler) workflowCutoff(
	ctx context.Context, work *kslipv1alpha1.Assignment,
) (time.Time, string, error) {
	owner := metav1.GetControllerOfNoCopy(work)
	if owner == nil || owner.Kind != "WorkflowRun" ||
		schema.FromAPIVersionAndKind(owner.APIVersion, owner.Kind).Group != kslipv1alpha1.GroupVersion.Group {
		return time.Time{}, "", nil
	}
	run := &kslipv1alpha1.WorkflowRun{}
	key := client.ObjectKey{Namespace: work.Namespace, Name: owner.Name}
	err := r.reader().Get(ctx, key, run)
	switch {
	case apierrors.IsNotFound(err):
		return time.Time{}, stopWorkflowLost, nil
	case err != nil:
		return time.Time{}, "", fmt.Errorf("read owning WorkflowRun %s: %w", key, err)
	case run.UID != owner.UID:
		return time.Time{}, stopWorkflowLost, nil
	case run.Spec.Cancel || !run.DeletionTimestamp.IsZero() || run.Status.Phase == kslipv1alpha1.WorkflowRunCanceled:
		return time.Time{}, stopRequested, nil
	case run.Status.Deadline != nil && !time.Now().Before(run.Status.Deadline.Time):
		return time.Time{}, stopDeadline, nil
	case run.Status.Phase != kslipv1alpha1.WorkflowRunRunning || run.Status.Deadline == nil:
		return time.Time{}, stopWorkflowStopped, nil
	default:
		if run.Spec.RepositoryLease != nil {
			if reason, err := r.checkWorkflowLease(
				ctx, run.Namespace, run.RepositoryLeaseName(), run.RepositoryLeaseHolder(), run.Status.RepositoryLeaseUID,
			); err != nil || reason != "" {
				return time.Time{}, reason, err
			}
		}
		if run.Spec.Lease != nil {
			if reason, err := r.checkWorkflowLease(
				ctx, run.Namespace, run.ScopeLeaseName(), run.ScopeLeaseHolder(), run.Status.LeaseUID,
			); err != nil || reason != "" {
				return time.Time{}, reason, err
			}
		}
		return run.Status.Deadline.Time, "", nil
	}
}

func (r *Reconciler) checkWorkflowLease(
	ctx context.Context, namespace, name, expectedHolder string, expectedUID types.UID,
) (string, error) {
	lease := &kslipv1alpha1.PathLease{}
	key := client.ObjectKey{Namespace: namespace, Name: name}
	err := r.reader().Get(ctx, key, lease)
	switch {
	case apierrors.IsNotFound(err):
		return stopWorkflowStopped, nil
	case err != nil:
		return "", fmt.Errorf("read workflow lease: %w", err)
	case expectedUID == "" || lease.UID != expectedUID || !kslipv1alpha1.LeaseHolderMatches(lease.Spec.Holder, expectedHolder, key.Name, true):
		return stopWorkflowStopped, nil
	case !lease.DeletionTimestamp.IsZero() || lease.Status.Phase == kslipv1alpha1.PathLeaseExpired || !time.Now().Before(lease.ExpiresAt()):
		return stopWorkflowStopped, nil
	case lease.Status.Phase != kslipv1alpha1.PathLeaseHeld || lease.Status.ObservedGeneration != lease.Generation:
		return "", errors.New("waiting for current workflow lease decision")
	default:
		return "", nil
	}
}

func (r *Reconciler) observe(
	ctx context.Context, work *kslipv1alpha1.Assignment, task *kagent.Task, readSource string,
) (ctrl.Result, error) {
	previous := work.Status.DeepCopy()
	work.Status.TaskID = task.ID
	work.Status.Phase = phaseFor(task.State)
	work.Status.Reason = string(task.State)
	work.Status.Message = assignmentMessage(task)
	setResult(work, task)
	switch {
	case !task.State.Waiting():
		work.Status.InputDeadline = nil
	case work.Spec.CancelOnWait:
		work.Status.StopReason = string(task.State)
		work.Status.Phase = kslipv1alpha1.AssignmentStopping
	case work.Status.InputDeadline == nil && work.Spec.InputTimeoutSeconds != nil && *work.Spec.InputTimeoutSeconds > 0:
		duration := time.Duration(*work.Spec.InputTimeoutSeconds) * time.Second
		work.Status.InputDeadline = new(metav1.NewTime(time.Now().Add(duration)))
	}
	if work.Status.Phase.Terminal() {
		finishAssignment(work)
	}
	syncAssignmentCondition(work)
	if equality.Semantic.DeepEqual(previous, &work.Status) {
		recordTaskRead(readSource, readUnchanged, nil)
		return poll(), nil
	}
	err := r.Status().Update(ctx, work)
	recordTaskRead(readSource, readChanged, err)
	if err == nil {
		if previous.TaskID == "" && task.ID != "" {
			recordDispatch(work)
		}
		r.recordAssignmentTransition(ctx, work, previous.Phase)
	}
	return changed(), err
}

func setResult(work *kslipv1alpha1.Assignment, task *kagent.Task) {
	work.Status.Text = shorten(strings.ToValidUTF8(task.Text, ""), maxResultText)
	work.Status.Data = ""
	data := task.Data
	if len(data) == 0 && task.State == kagent.TaskCompleted && len(task.Text) > maxResultText && len(task.Text) <= maxJSONResultText {
		if json.Valid([]byte(task.Text)) {
			data = json.RawMessage(task.Text)
		}
	}
	if len(data) == 0 {
		return
	}
	// A JSON string can be significantly larger than its raw input.
	encoded, err := json.Marshal(string(data))
	if err == nil && len(encoded) <= maxEncodedData {
		work.Status.Data = string(data)
	} else if task.State == kagent.TaskCompleted {
		work.Status.Phase = kslipv1alpha1.AssignmentFailed
		work.Status.Reason = "ResultTooLarge"
		work.Status.Message = "The structured result exceeds the Assignment limit"
	}
}

func assignmentMessage(task *kagent.Task) string {
	switch task.State {
	case kagent.TaskFailed, kagent.TaskRejected, kagent.TaskInputRequired, kagent.TaskAuthRequired:
		detail := strings.TrimSpace(strings.ToValidUTF8(task.StatusMessage, "�"))
		if detail != "" {
			return shorten(detail, maxStatusMessage)
		}
		if !task.State.Waiting() {
			return "The kagent task " + strings.ToLower(string(task.State))
		}
	}
	return ""
}

func phaseFor(state kagent.TaskState) kslipv1alpha1.AssignmentPhase {
	switch state {
	case kagent.TaskCompleted:
		return kslipv1alpha1.AssignmentSucceeded
	case kagent.TaskFailed, kagent.TaskRejected:
		return kslipv1alpha1.AssignmentFailed
	case kagent.TaskCanceled:
		return kslipv1alpha1.AssignmentCanceled
	case kagent.TaskInputRequired:
		return kslipv1alpha1.AssignmentInputRequired
	case kagent.TaskAuthRequired:
		return kslipv1alpha1.AssignmentAuthRequired
	default:
		return kslipv1alpha1.AssignmentRunning
	}
}

func (r *Reconciler) status(
	ctx context.Context, work *kslipv1alpha1.Assignment, phase kslipv1alpha1.AssignmentPhase, reason, message string,
) error {
	previous := work.Status.Phase
	work.Status.Phase, work.Status.Reason, work.Status.Message = phase, reason, message
	if phase.Terminal() {
		finishAssignment(work)
	}
	syncAssignmentCondition(work)
	if err := r.Status().Update(ctx, work); err != nil {
		return err
	}
	r.recordAssignmentTransition(ctx, work, previous)
	return nil
}

func syncAssignmentCondition(work *kslipv1alpha1.Assignment) {
	work.Status.ObservedGeneration = work.Generation
	condStatus := metav1.ConditionFalse
	if work.Status.Phase == kslipv1alpha1.AssignmentSucceeded {
		condStatus = metav1.ConditionTrue
	}
	meta.SetStatusCondition(&work.Status.Conditions, metav1.Condition{
		Type:               kslipv1alpha1.AssignmentConditionReady,
		Status:             condStatus,
		Reason:             conditionReason(work.Status.Reason, string(work.Status.Phase)),
		Message:            work.Status.Message,
		ObservedGeneration: work.Generation,
	})
}

func (r *Reconciler) recordAssignmentTransition(
	ctx context.Context, work *kslipv1alpha1.Assignment, previous kslipv1alpha1.AssignmentPhase,
) {
	if previous == work.Status.Phase {
		return
	}
	if work.Status.Phase.Terminal() {
		dur := time.Duration(-1)
		if !work.CreationTimestamp.IsZero() {
			dur = max(0, time.Since(work.CreationTimestamp.Time))
		}
		telemetry.RecordAssignmentCompleted(ctx, string(work.Status.Phase), work.Status.Reason, dur)
	}
	if r.Recorder == nil {
		return
	}
	reason := conditionReason(work.Status.Reason, string(work.Status.Phase))
	detail := work.Status.Message
	if detail == "" {
		detail = fmt.Sprintf("Assignment entered phase %s", work.Status.Phase)
	}
	switch work.Status.Phase {
	case kslipv1alpha1.AssignmentSucceeded:
		r.Recorder.Eventf(work, nil, corev1.EventTypeNormal, reason, "Complete", "%s", detail)
	case kslipv1alpha1.AssignmentFailed:
		r.Recorder.Eventf(work, nil, corev1.EventTypeWarning, reason, "Fail", "%s", detail)
	case kslipv1alpha1.AssignmentCanceled:
		r.Recorder.Eventf(work, nil, corev1.EventTypeNormal, reason, "Cancel", "%s", detail)
	case kslipv1alpha1.AssignmentInputRequired, kslipv1alpha1.AssignmentAuthRequired:
		r.Recorder.Eventf(work, nil, corev1.EventTypeNormal, reason, "WaitForInput", "%s", detail)
	}
}

func conditionReason(reason, fallback string) string {
	raw := strings.TrimSpace(reason)
	if raw == "" {
		raw = fallback
	}
	if raw == "" {
		return "Pending"
	}
	var b strings.Builder
	upper := true
	for _, ch := range raw {
		switch {
		case ch >= 'A' && ch <= 'Z', ch >= 'a' && ch <= 'z', ch >= '0' && ch <= '9', ch == '_':
			if upper && ch >= 'a' && ch <= 'z' {
				ch -= 'a' - 'A'
			}
			b.WriteRune(ch)
			upper = false
		default:
			upper = true
		}
	}
	if b.Len() == 0 {
		return "Pending"
	}
	return b.String()
}

// changed follows a durable transition promptly, including when its watch
// notification reaches the work queue after this reconcile has returned.
func changed() ctrl.Result {
	return ctrl.Result{RequeueAfter: time.Millisecond}
}

func poll() ctrl.Result {
	return ctrl.Result{RequeueAfter: pollInterval}
}

func shorten(text string, limit int) string {
	if len(text) <= limit {
		return text
	}
	for limit > 0 && !utf8.RuneStart(text[limit]) {
		limit--
	}
	return text[:limit]
}

func (r *Reconciler) callbackURL(work *kslipv1alpha1.Assignment) string {
	if r.CallbackBaseURL == "" {
		return ""
	}
	return strings.TrimSuffix(r.CallbackBaseURL, "/") + callbackPath +
		url.PathEscape(work.Namespace) + "/" + url.PathEscape(work.Spec.ClaimName)
}

func (r *Reconciler) reader() client.Reader {
	if r.APIReader != nil {
		return r.APIReader
	}
	return r.Client
}

// SetupWithManager watches changes to the binding and the queue. Notices wake
// the same seat key as an object change.
func (r *Reconciler) SetupWithManager(mgr ctrl.Manager) error {
	queue := ctrl.NewControllerManagedBy(mgr).
		Named("assignment").
		For(&kslipv1alpha1.AgentClaim{}).
		Watches(&kslipv1alpha1.Assignment{}, handler.EnqueueRequestsFromMapFunc(claimOf)).
		WithOptions(controller.Options{
			MaxConcurrentReconciles: 32,
			RateLimiter:             workqueue.NewTypedItemExponentialFailureRateLimiter[reconcile.Request](time.Second, time.Minute),
		})
	if r.Notices != nil {
		queue.WatchesRawSource(source.Channel(r.Notices.events, &handler.EnqueueRequestForObject{}))
	}
	if err := queue.Complete(r); err != nil {
		return err
	}
	return r.setupRetention(mgr)
}

func claimOf(_ context.Context, object client.Object) []reconcile.Request {
	work := object.(*kslipv1alpha1.Assignment)
	return []reconcile.Request{{Namespace: work.Namespace, Name: work.Spec.ClaimName}}
}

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

// Package controller holds the kslip reconcilers.
package controller

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	kagentv1alpha3 "github.com/kagent-dev/kagent/go/api/v1alpha3"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/events"
	"k8s.io/client-go/util/workqueue"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	kslipv1alpha1 "github.com/kslip-dev/kslip/api/v1alpha1"
	"github.com/kslip-dev/kslip/internal/kagent"
	"github.com/kslip-dev/kslip/internal/telemetry"
)

const (
	// agentRefIndex indexes AgentClaims by the name of the Agent they
	// reference.
	agentRefIndex = "spec.agentRef.name"

	// defaultRetryInterval paces a claim that waits for kagent to finish an
	// operation.
	defaultRetryInterval = 5 * time.Second
	// defaultIdleRetryInterval paces a claim that waits for its Session's
	// active turn to end.
	defaultIdleRetryInterval = 30 * time.Second

	// sessionNameLimit is the longest display name kagent accepts.
	sessionNameLimit = 200
)

// AgentClaimReconciler binds each AgentClaim to a kagent Session and keeps it
// bound as Sessions are lost or outdated.
type AgentClaimReconciler struct {
	client.Client
	// Sessions manages kagent Sessions under the identity that owns every
	// seat.
	Sessions kagent.Sessions
	// Recorder publishes events about claims.
	Recorder events.EventRecorder
	// ResyncPeriod is how often a claim's Session is read again. kagent
	// offers no way to watch Sessions.
	ResyncPeriod time.Duration
	// RetryInterval paces a claim that waits for kagent to finish an
	// operation. Zero selects five seconds.
	RetryInterval time.Duration
	// IdleRetryInterval paces a claim that waits for its Session's active
	// turn to end. Zero selects thirty seconds.
	IdleRetryInterval time.Duration
}

// +kubebuilder:rbac:groups=kslip.dev,resources=agentclaims,verbs=get;list;watch;update;patch
// +kubebuilder:rbac:groups=kslip.dev,resources=agentclaims/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=kslip.dev,resources=agentclaims/finalizers,verbs=update
// +kubebuilder:rbac:groups=api.kagent.dev,resources=agents,verbs=get;list;watch
// +kubebuilder:rbac:groups=events.k8s.io,resources=events,verbs=create;patch

// Reconcile moves one AgentClaim toward a Session that accepts work.
func (r *AgentClaimReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	claim := &kslipv1alpha1.AgentClaim{}
	if err := r.Get(ctx, req.NamespacedName, claim); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	if !claim.DeletionTimestamp.IsZero() {
		return r.release(ctx, claim)
	}
	if controllerutil.AddFinalizer(claim, kslipv1alpha1.AgentClaimFinalizer) {
		if err := r.Update(ctx, claim); err != nil {
			return ctrl.Result{}, err
		}
	}

	stored := claim.Status.DeepCopy()
	result, err := r.bind(ctx, claim, stored)
	claim.Status.ObservedGeneration = claim.Generation
	claim.Status.Phase = kslipv1alpha1.AgentClaimPending
	if meta.IsStatusConditionTrue(claim.Status.Conditions, kslipv1alpha1.AgentClaimConditionBound) {
		claim.Status.Phase = kslipv1alpha1.AgentClaimBound
	}
	if updateErr := r.store(ctx, claim, stored); updateErr != nil {
		return ctrl.Result{}, errors.Join(err, updateErr)
	}
	return result, err
}

// store writes the claim's status when it differs from the stored copy, and
// brings the stored copy up to date.
func (r *AgentClaimReconciler) store(
	ctx context.Context, claim *kslipv1alpha1.AgentClaim, stored *kslipv1alpha1.AgentClaimStatus,
) error {
	if equality.Semantic.DeepEqual(&claim.Status, stored) {
		return nil
	}
	if err := r.Status().Update(ctx, claim); err != nil {
		return err
	}
	claim.Status.DeepCopyInto(stored)
	return nil
}

// bind brings the claim to a Session that accepts work, replacing a Session
// that is lost or outdated.
func (r *AgentClaimReconciler) bind(
	ctx context.Context, claim *kslipv1alpha1.AgentClaim, stored *kslipv1alpha1.AgentClaimStatus,
) (ctrl.Result, error) {
	agent := &kagentv1alpha3.Agent{}
	err := r.Get(ctx, types.NamespacedName{Namespace: claim.Namespace, Name: claim.Spec.AgentRef.Name}, agent)
	switch {
	case apierrors.IsNotFound(err):
		agent = nil
	case err != nil:
		return ctrl.Result{}, err
	}

	if claim.Status.Session != nil {
		result, settled, err := r.observe(ctx, claim, stored, agent)
		if settled || err != nil {
			return result, err
		}
	}
	return r.request(ctx, claim, stored, agent)
}

// observe reads the claim's Session and acts on its state. It reports
// settled once the claim needs nothing more in this pass. Otherwise the
// Session of the claim's latest request is to be requested from kagent.
func (r *AgentClaimReconciler) observe(
	ctx context.Context, claim *kslipv1alpha1.AgentClaim, stored *kslipv1alpha1.AgentClaimStatus, agent *kagentv1alpha3.Agent,
) (ctrl.Result, bool, error) {
	id := claim.Status.Session.ID
	session, err := r.Sessions.Get(ctx, id)
	switch {
	case errors.Is(err, kagent.ErrNotFound):
		return r.replace(ctx, claim, stored, "lost", corev1.EventTypeWarning, fmt.Sprintf("Session %s no longer exists", id))
	case err != nil:
		return ctrl.Result{}, true, r.failed(claim, err)
	}

	switch session.State {
	case kagent.SessionReady:
		return r.ready(ctx, claim, stored, agent, session)
	case kagent.SessionCreating:
		if agent != nil && claim.Status.Session.AgentUID != "" && claim.Status.Session.AgentUID != string(agent.UID) {
			if err := r.discard(ctx, id); err != nil {
				return ctrl.Result{}, true, r.failed(claim, err)
			}
			message := fmt.Sprintf("Agent %q was created again; Session %s belongs to its predecessor", agent.Name, id)
			return r.replace(ctx, claim, stored, "agent_recreated", corev1.EventTypeWarning, message)
		}
		// Repeating the request drives the creation forward.
		return ctrl.Result{}, false, nil
	case kagent.SessionCrashed:
		return r.recover(ctx, claim, stored, agent, session)
	case kagent.SessionDeleted:
		return r.replace(ctx, claim, stored, "deleted", corev1.EventTypeWarning, fmt.Sprintf("Session %s was deleted", id))
	default:
		if err := r.discard(ctx, id); err != nil {
			return ctrl.Result{}, true, r.failed(claim, err)
		}
		message := fmt.Sprintf("Session %s failed: %s", id, session.FailureReason)
		return r.replace(ctx, claim, stored, "failed", corev1.EventTypeWarning, message)
	}
}

// ready records a Session that accepts work, and replaces it when the Agent
// it came from is gone or has moved to another revision.
func (r *AgentClaimReconciler) ready(
	ctx context.Context, claim *kslipv1alpha1.AgentClaim, stored *kslipv1alpha1.AgentClaimStatus,
	agent *kagentv1alpha3.Agent, session *kagent.Session,
) (ctrl.Result, bool, error) {
	bound := claim.Status.Session
	claim.Status.Replacing = false
	if agent == nil {
		message := fmt.Sprintf("Agent %q does not exist", claim.Spec.AgentRef.Name)
		r.condition(claim, kslipv1alpha1.AgentClaimConditionBound, metav1.ConditionFalse, kslipv1alpha1.ReasonAgentNotFound, message)
		r.condition(claim, kslipv1alpha1.AgentClaimConditionRevisionCurrent, metav1.ConditionUnknown,
			kslipv1alpha1.ReasonAgentNotFound, message)
		return ctrl.Result{RequeueAfter: r.ResyncPeriod}, true, nil
	}
	if bound.AgentUID != string(agent.UID) {
		// The Agent was deleted and created again. The Session belongs to the
		// Agent that is gone.
		if err := r.discard(ctx, session.ID); err != nil {
			return ctrl.Result{}, true, r.failed(claim, err)
		}
		message := fmt.Sprintf("Agent %q was created again; Session %s belongs to its predecessor", agent.Name, session.ID)
		return r.replace(ctx, claim, stored, "agent_recreated", corev1.EventTypeWarning, message)
	}

	bound.Revision = session.Revision
	r.condition(claim, kslipv1alpha1.AgentClaimConditionBound, metav1.ConditionTrue, kslipv1alpha1.ReasonSessionReady,
		fmt.Sprintf("Session %s accepts work", session.ID))

	if claim.Status.PendingReset() {
		return r.resetSession(ctx, claim, stored, session)
	}
	if claim.Status.ResetSessionID != "" {
		claim.Status.ResetSessionID = ""
	}

	latest := agent.Status.LatestSuccessfulRevision
	switch {
	case latest == session.Revision:
		r.condition(claim, kslipv1alpha1.AgentClaimConditionRevisionCurrent, metav1.ConditionTrue,
			kslipv1alpha1.ReasonRevisionCurrent, "The Session pins the Agent's latest successful revision")
		return ctrl.Result{RequeueAfter: r.ResyncPeriod}, true, nil
	case latest == "":
		r.condition(claim, kslipv1alpha1.AgentClaimConditionRevisionCurrent, metav1.ConditionUnknown,
			kslipv1alpha1.ReasonAgentNotReady, "The Agent reports no successful revision")
		return ctrl.Result{RequeueAfter: r.ResyncPeriod}, true, nil
	case claim.Spec.RebindPolicy == kslipv1alpha1.RebindOnLoss:
		r.condition(claim, kslipv1alpha1.AgentClaimConditionRevisionCurrent, metav1.ConditionFalse,
			kslipv1alpha1.ReasonRevisionPinned,
			fmt.Sprintf("The Session pins revision %s and the rebind policy keeps it there; the Agent's latest is %s", session.Revision, latest))
		return ctrl.Result{RequeueAfter: r.ResyncPeriod}, true, nil
	}

	if claim.Status.ActiveAssignment != nil {
		r.condition(claim, kslipv1alpha1.AgentClaimConditionRevisionCurrent, metav1.ConditionFalse,
			kslipv1alpha1.ReasonRebindWaitingForIdle, "The Session is reserved by an assignment")
		return ctrl.Result{RequeueAfter: r.IdleRetryInterval}, true, nil
	}
	// Announce the replacement with the same resource version used to check
	// for admissions. A concurrent Assignment either acquires the reservation
	// first, or sees this claim as Pending before selecting a Session.
	claim.Status.Replacing = true
	if err := r.store(ctx, claim, stored); err != nil {
		return ctrl.Result{}, true, err
	}

	// A delete without force succeeds only while no turn is active, so work in
	// flight finishes on the revision it started on.
	err := r.Sessions.Delete(ctx, session.ID, false)
	switch {
	case errors.Is(err, kagent.ErrBusy):
		claim.Status.Replacing = false
		r.condition(claim, kslipv1alpha1.AgentClaimConditionRevisionCurrent, metav1.ConditionFalse,
			kslipv1alpha1.ReasonRebindWaitingForIdle,
			fmt.Sprintf("The Session pins revision %s and is replaced once its active turn ends; the Agent's latest is %s",
				session.Revision, latest))
		return ctrl.Result{RequeueAfter: r.IdleRetryInterval}, true, nil
	case err != nil && !errors.Is(err, kagent.ErrNotFound):
		return ctrl.Result{}, true, r.failed(claim, err)
	}
	message := fmt.Sprintf("Agent %q compiled revision %s; replacing Session %s, which pins %s",
		agent.Name, latest, session.ID, session.Revision)
	return r.replace(ctx, claim, stored, "revision_update", corev1.EventTypeNormal, message)
}

// resetSession replaces a ready Session that an Assignment marked for reset
// under the claim's resetPolicy once no turn is active.
func (r *AgentClaimReconciler) resetSession(
	ctx context.Context, claim *kslipv1alpha1.AgentClaim, stored *kslipv1alpha1.AgentClaimStatus, session *kagent.Session,
) (ctrl.Result, bool, error) {
	if claim.Status.ActiveAssignment != nil {
		return ctrl.Result{RequeueAfter: r.IdleRetryInterval}, true, nil
	}
	claim.Status.Replacing = true
	if err := r.store(ctx, claim, stored); err != nil {
		return ctrl.Result{}, true, err
	}
	err := r.Sessions.Delete(ctx, session.ID, false)
	switch {
	case errors.Is(err, kagent.ErrBusy):
		claim.Status.Replacing = false
		return ctrl.Result{RequeueAfter: r.IdleRetryInterval}, true, nil
	case err != nil && !errors.Is(err, kagent.ErrNotFound):
		return ctrl.Result{}, true, r.failed(claim, err)
	}
	message := fmt.Sprintf("Resetting Session %s after assignment per resetPolicy %s", session.ID, claim.Spec.ResetPolicy)
	return r.replace(ctx, claim, stored, "reset", corev1.EventTypeNormal, message)
}

// recover restores a crashed Session to its last snapshot, and replaces it
// when it is beyond recovery.
func (r *AgentClaimReconciler) recover(
	ctx context.Context, claim *kslipv1alpha1.AgentClaim, stored *kslipv1alpha1.AgentClaimStatus,
	agent *kagentv1alpha3.Agent, session *kagent.Session,
) (ctrl.Result, bool, error) {
	recovering := func() {
		r.condition(claim, kslipv1alpha1.AgentClaimConditionBound, metav1.ConditionFalse, kslipv1alpha1.ReasonSessionRecovering,
			fmt.Sprintf("Session %s crashed and is being restored to its last snapshot", session.ID))
	}
	reverted, err := r.Sessions.Revert(ctx, session.ID)
	switch {
	case errors.Is(err, kagent.ErrPrecondition):
		if err := r.discard(ctx, session.ID); err != nil {
			return ctrl.Result{}, true, r.failed(claim, err)
		}
		telemetry.RecordAgentClaimRecovery(ctx, "failed")
		return r.replace(ctx, claim, stored, "crashed", corev1.EventTypeWarning, fmt.Sprintf("Session %s crashed beyond recovery", session.ID))
	case errors.Is(err, kagent.ErrNotFound):
		telemetry.RecordAgentClaimRecovery(ctx, "failed")
		return r.replace(ctx, claim, stored, "lost", corev1.EventTypeWarning, fmt.Sprintf("Session %s no longer exists", session.ID))
	case errors.Is(err, kagent.ErrBusy):
		recovering()
		return ctrl.Result{RequeueAfter: r.RetryInterval}, true, nil
	case err != nil:
		recovering()
		return ctrl.Result{}, true, r.failed(claim, err)
	}
	if reverted.State != kagent.SessionReady {
		recovering()
		return ctrl.Result{RequeueAfter: r.RetryInterval}, true, nil
	}
	telemetry.RecordAgentClaimRecovery(ctx, "recovered")
	r.Recorder.Eventf(claim, nil, corev1.EventTypeNormal, "SessionRecovered", "Recover",
		"Restored Session %s to its last snapshot after a crash", session.ID)
	return r.ready(ctx, claim, stored, agent, reverted)
}

// replace drops the claim's Session and stores the intent to request another
// before anything is requested, so a request is never repeated under a number
// that an earlier Session used.
func (r *AgentClaimReconciler) replace(
	ctx context.Context, claim *kslipv1alpha1.AgentClaim, stored *kslipv1alpha1.AgentClaimStatus,
	rebindReason, eventType, message string,
) (ctrl.Result, bool, error) {
	claim.Status.Session = nil
	claim.Status.Replacing = false
	claim.Status.ResetSessionID = ""
	claim.Status.Bindings++
	r.condition(claim, kslipv1alpha1.AgentClaimConditionBound, metav1.ConditionFalse, kslipv1alpha1.ReasonSessionLost, message)
	r.condition(claim, kslipv1alpha1.AgentClaimConditionRevisionCurrent, metav1.ConditionUnknown, kslipv1alpha1.ReasonUnbound,
		"The claim has no Session")
	claim.Status.Phase = kslipv1alpha1.AgentClaimPending
	if err := r.store(ctx, claim, stored); err != nil {
		return ctrl.Result{}, true, err
	}
	telemetry.RecordAgentClaimRebind(ctx, rebindReason)
	r.Recorder.Eventf(claim, nil, eventType, "Rebinding", "Rebind", "%s", message)
	return ctrl.Result{}, false, nil
}

// request asks kagent for the Session of the claim's latest request and
// records it. Repeating a request returns the same Session, so a pass that is
// interrupted after kagent acts leaves nothing behind.
func (r *AgentClaimReconciler) request(
	ctx context.Context, claim *kslipv1alpha1.AgentClaim, stored *kslipv1alpha1.AgentClaimStatus, agent *kagentv1alpha3.Agent,
) (ctrl.Result, error) {
	unbound := func(reason, message string) {
		r.condition(claim, kslipv1alpha1.AgentClaimConditionBound, metav1.ConditionFalse, reason, message)
		r.condition(claim, kslipv1alpha1.AgentClaimConditionRevisionCurrent, metav1.ConditionUnknown, kslipv1alpha1.ReasonUnbound,
			"The claim has no Session")
	}
	if agent == nil {
		unbound(kslipv1alpha1.ReasonAgentNotFound, fmt.Sprintf("Agent %q does not exist", claim.Spec.AgentRef.Name))
		return ctrl.Result{RequeueAfter: r.ResyncPeriod}, nil
	}
	if agent.Status.LatestSuccessfulRevision == "" {
		unbound(kslipv1alpha1.ReasonAgentNotReady, fmt.Sprintf("Agent %q has no successful revision to run", agent.Name))
		return ctrl.Result{RequeueAfter: r.ResyncPeriod}, nil
	}

	if claim.Status.Bindings == 0 {
		claim.Status.Bindings = 1
		unbound(kslipv1alpha1.ReasonSessionCreating, "Requesting a Session")
		claim.Status.Phase = kslipv1alpha1.AgentClaimPending
		if err := r.store(ctx, claim, stored); err != nil {
			return ctrl.Result{}, err
		}
	}

	session, err := r.Sessions.Create(ctx, client.ObjectKeyFromObject(agent), requestID(claim), sessionName(claim))
	switch {
	case errors.Is(err, kagent.ErrPrecondition), errors.Is(err, kagent.ErrRequestConflict), errors.Is(err, kagent.ErrNotFound):
		// The Agent has a revision to run, so the request itself is spent: its
		// Session was deleted, or its number names another Session. The next
		// number starts clean. Return the error so repeated failures back off.
		claim.Status.Session = nil
		claim.Status.Bindings++
		unbound(kslipv1alpha1.ReasonSessionLost, fmt.Sprintf("Request %d cannot produce a Session: %v", claim.Status.Bindings-1, err))
		claim.Status.Phase = kslipv1alpha1.AgentClaimPending
		if storeErr := r.store(ctx, claim, stored); storeErr != nil {
			return ctrl.Result{}, storeErr
		}
		telemetry.RecordAgentClaimBinding(ctx, "failed")
		telemetry.RecordAgentClaimRebind(ctx, "request_spent")
		return ctrl.Result{}, err
	case errors.Is(err, kagent.ErrBusy):
		unbound(kslipv1alpha1.ReasonSessionCreating, "kagent is creating the Session")
		return ctrl.Result{RequeueAfter: r.RetryInterval}, nil
	case err != nil:
		return ctrl.Result{}, r.failed(claim, err)
	}

	wasBound := meta.IsStatusConditionTrue(stored.Conditions, kslipv1alpha1.AgentClaimConditionBound)
	claim.Status.Session = &kslipv1alpha1.BoundSession{ID: session.ID, Revision: session.Revision, AgentUID: string(agent.UID)}
	if session.State != kagent.SessionReady {
		r.condition(claim, kslipv1alpha1.AgentClaimConditionBound, metav1.ConditionFalse, kslipv1alpha1.ReasonSessionCreating,
			fmt.Sprintf("kagent is creating Session %s", session.ID))
		r.condition(claim, kslipv1alpha1.AgentClaimConditionRevisionCurrent, metav1.ConditionUnknown, kslipv1alpha1.ReasonUnbound,
			"The claim has no Session that accepts work")
		return ctrl.Result{RequeueAfter: r.RetryInterval}, nil
	}
	if !wasBound {
		telemetry.RecordAgentClaimBinding(ctx, "bound")
		r.Recorder.Eventf(claim, nil, corev1.EventTypeNormal, "Bound", "Bind",
			"Bound to Session %s at revision %s", session.ID, session.Revision)
	}
	result, settled, err := r.ready(ctx, claim, stored, agent, session)
	if !settled && err == nil && result.RequeueAfter == 0 {
		result.RequeueAfter = r.RetryInterval
	}
	return result, err
}

// release deletes the claim's Session and lets the claim go.
func (r *AgentClaimReconciler) release(ctx context.Context, claim *kslipv1alpha1.AgentClaim) (ctrl.Result, error) {
	if !controllerutil.ContainsFinalizer(claim, kslipv1alpha1.AgentClaimFinalizer) {
		return ctrl.Result{}, nil
	}

	id := ""
	switch {
	case claim.Status.Session != nil:
		id = claim.Status.Session.ID
	case claim.Status.Bindings > 0:
		// The latest request may have produced a Session that was never
		// recorded. Repeating it names that Session so it can be deleted.
		agent := types.NamespacedName{Namespace: claim.Namespace, Name: claim.Spec.AgentRef.Name}
		session, err := r.Sessions.Create(ctx, agent, requestID(claim), sessionName(claim))
		switch {
		case err == nil:
			id = session.ID
		case errors.Is(err, kagent.ErrPrecondition), errors.Is(err, kagent.ErrRequestConflict), errors.Is(err, kagent.ErrNotFound):
			// No Session exists for the request and none can be created.
		case errors.Is(err, kagent.ErrBusy):
			return ctrl.Result{RequeueAfter: r.RetryInterval}, nil
		default:
			return ctrl.Result{}, err
		}
	}

	if id != "" {
		err := r.Sessions.Delete(ctx, id, true)
		switch {
		case errors.Is(err, kagent.ErrBusy):
			return ctrl.Result{RequeueAfter: r.RetryInterval}, nil
		case err != nil && !errors.Is(err, kagent.ErrNotFound):
			return ctrl.Result{}, err
		}
	}

	controllerutil.RemoveFinalizer(claim, kslipv1alpha1.AgentClaimFinalizer)
	return ctrl.Result{}, r.Update(ctx, claim)
}

// discard deletes a Session that cannot accept work, ending any turn in it.
func (r *AgentClaimReconciler) discard(ctx context.Context, id string) error {
	if err := r.Sessions.Delete(ctx, id, true); err != nil && !errors.Is(err, kagent.ErrNotFound) {
		return err
	}
	return nil
}

// failed records a kagent failure on the claim and returns the error, so the
// pass is retried with backoff. A claim that holds a Session keeps its
// conditions through a failure that says nothing about the Session.
func (r *AgentClaimReconciler) failed(claim *kslipv1alpha1.AgentClaim, err error) error {
	reason := kslipv1alpha1.ReasonKagentUnavailable
	if errors.Is(err, kagent.ErrDenied) {
		reason = kslipv1alpha1.ReasonKagentAccessDenied
	}
	if claim.Status.Session == nil || reason == kslipv1alpha1.ReasonKagentAccessDenied {
		r.condition(claim, kslipv1alpha1.AgentClaimConditionBound, metav1.ConditionFalse, reason, err.Error())
	}
	r.Recorder.Eventf(claim, nil, corev1.EventTypeWarning, reason, "CallKagent", "%v", err)
	return err
}

// condition sets one condition on the claim.
func (r *AgentClaimReconciler) condition(
	claim *kslipv1alpha1.AgentClaim, conditionType string, status metav1.ConditionStatus, reason, message string,
) {
	meta.SetStatusCondition(&claim.Status.Conditions, metav1.Condition{
		Type:               conditionType,
		Status:             status,
		Reason:             reason,
		Message:            message,
		ObservedGeneration: claim.Generation,
	})
}

// requestID identifies the claim's latest Session request to kagent.
func requestID(claim *kslipv1alpha1.AgentClaim) string {
	return fmt.Sprintf("%s-%d", claim.UID, claim.Status.Bindings)
}

// sessionName is the display name of the claim's Sessions in kagent.
func sessionName(claim *kslipv1alpha1.AgentClaim) string {
	name := claim.Namespace + "/" + claim.Name
	if len(name) > sessionNameLimit {
		name = name[:sessionNameLimit]
	}
	return name
}

// SetupWithManager registers the reconciler with the manager.
func (r *AgentClaimReconciler) SetupWithManager(mgr ctrl.Manager) error {
	if r.RetryInterval == 0 {
		r.RetryInterval = defaultRetryInterval
	}
	if r.IdleRetryInterval == 0 {
		r.IdleRetryInterval = defaultIdleRetryInterval
	}
	err := mgr.GetFieldIndexer().IndexField(context.Background(), &kslipv1alpha1.AgentClaim{}, agentRefIndex,
		func(object client.Object) []string {
			return []string{object.(*kslipv1alpha1.AgentClaim).Spec.AgentRef.Name}
		})
	if err != nil {
		return fmt.Errorf("index AgentClaims by Agent: %w", err)
	}

	// A claim's own status writes say nothing the reconciler acts on.
	specOrLifecycle := predicate.Funcs{
		UpdateFunc: func(update event.UpdateEvent) bool {
			return update.ObjectOld.GetGeneration() != update.ObjectNew.GetGeneration() ||
				!update.ObjectOld.GetDeletionTimestamp().Equal(update.ObjectNew.GetDeletionTimestamp()) ||
				!slices.Equal(update.ObjectOld.GetFinalizers(), update.ObjectNew.GetFinalizers()) ||
				assignmentReleased(update)
		},
	}

	return ctrl.NewControllerManagedBy(mgr).
		Named("agentclaim").
		For(&kslipv1alpha1.AgentClaim{}, builder.WithPredicates(specOrLifecycle)).
		Watches(&kagentv1alpha3.Agent{}, handler.EnqueueRequestsFromMapFunc(r.claimsOf)).
		WithOptions(controller.Options{
			// A kagent outage is retried at most a minute apart.
			RateLimiter: workqueue.NewTypedItemExponentialFailureRateLimiter[reconcile.Request](time.Second, time.Minute),
		}).
		Complete(r)
}

// assignmentReleased lets a revision change or post-assignment reset proceed
// once an active assignment ends.
func assignmentReleased(update event.UpdateEvent) bool {
	before := update.ObjectOld.(*kslipv1alpha1.AgentClaim)
	after := update.ObjectNew.(*kslipv1alpha1.AgentClaim)
	return (before.Status.ActiveAssignment != nil && after.Status.ActiveAssignment == nil) ||
		(before.Status.ResetSessionID != after.Status.ResetSessionID && after.Status.ResetSessionID != "")
}

// claimsOf lists the claims that reference an Agent.
func (r *AgentClaimReconciler) claimsOf(ctx context.Context, agent client.Object) []reconcile.Request {
	claims := &kslipv1alpha1.AgentClaimList{}
	err := r.List(ctx, claims, client.InNamespace(agent.GetNamespace()), client.MatchingFields{agentRefIndex: agent.GetName()})
	if err != nil {
		ctrl.LoggerFrom(ctx).Error(err, "Failed to list the AgentClaims of an Agent", "agent", client.ObjectKeyFromObject(agent))
		return nil
	}
	requests := make([]reconcile.Request, 0, len(claims.Items))
	for i := range claims.Items {
		requests = append(requests, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(&claims.Items[i])})
	}
	return requests
}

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

package workflow

import (
	"context"
	"fmt"
	"maps"
	"slices"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/predicate"

	v1 "github.com/tflynn3/slipway/api/v1alpha1"
)

const (
	seatWaitIndex         = "workflow.seatWait"
	queuedAssignmentIndex = "workflow.queuedAssignment"
)

func indexSeatWaiters(indexer client.FieldIndexer) error {
	ctx := context.Background()
	if err := indexer.IndexField(ctx, &v1.WorkflowRun{}, seatWaitIndex, waitingSeatKeys); err != nil {
		return fmt.Errorf("index WorkflowRun seat waiters: %w", err)
	}
	if err := indexer.IndexField(ctx, &v1.Assignment{}, queuedAssignmentIndex, queuedAssignmentClaim); err != nil {
		return fmt.Errorf("index queued Assignments by claim: %w", err)
	}
	return nil
}

func waitingSeatKeys(object client.Object) []string {
	run := object.(*v1.WorkflowRun)
	if run.Status.Phase != v1.WorkflowRunRunning || run.Spec.Cancel || !run.DeletionTimestamp.IsZero() {
		return nil
	}
	keys := make(map[string]struct{})
	for i := range min(len(run.Status.Steps), len(run.Spec.Steps)) {
		step := run.Status.Steps[i]
		agent := run.Spec.Steps[i].Agent
		if agent != nil && step.Phase == v1.WorkflowStepPending &&
			(step.Reason == waitingForSeat || step.Reason == waitingForAgentSet) {
			keys[run.Spec.AgentSet] = struct{}{}
			keys[run.Spec.AgentSet+"/"+agent.Group] = struct{}{}
		}
	}
	return slices.Collect(maps.Keys(keys))
}

func queuedAssignmentClaim(object client.Object) []string {
	work := object.(*v1.Assignment)
	if work.Status.Phase.Terminal() {
		return nil
	}
	return []string{work.Spec.ClaimName}
}

func availableClaimGroup(claim *v1.AgentClaim) string {
	if !claim.DeletionTimestamp.IsZero() || claim.Status.Phase != v1.AgentClaimBound || claim.Status.Session == nil ||
		claim.Status.Replacing || claim.Status.ActiveAssignment != nil {
		return ""
	}
	owner := metav1.GetControllerOfNoCopy(claim)
	if owner == nil || owner.Kind != "AgentSet" ||
		schema.FromAPIVersionAndKind(owner.APIVersion, owner.Kind).Group != v1.GroupVersion.Group {
		return ""
	}
	group := claim.Labels[v1.LabelClaimGroup]
	if group == "" || claim.Labels[v1.LabelAgentSetName] != owner.Name {
		return ""
	}
	return owner.Name + "/" + group
}

func seatAvailablePredicate() predicate.Predicate {
	return predicate.Funcs{
		UpdateFunc: func(update event.UpdateEvent) bool {
			before := update.ObjectOld.(*v1.AgentClaim)
			after := update.ObjectNew.(*v1.AgentClaim)
			group := availableClaimGroup(after)
			return group != "" && (before.UID != after.UID || group != availableClaimGroup(before))
		},
		DeleteFunc: func(event.DeleteEvent) bool { return false },
	}
}

func assignmentReleasePredicate() predicate.Predicate {
	return predicate.Funcs{
		CreateFunc: func(event.CreateEvent) bool { return false },
		UpdateFunc: func(update event.UpdateEvent) bool {
			before := update.ObjectOld.(*v1.Assignment)
			after := update.ObjectNew.(*v1.Assignment)
			return !before.Status.Phase.Terminal() && after.Status.Phase.Terminal()
		},
		DeleteFunc: func(del event.DeleteEvent) bool {
			return !del.Object.(*v1.Assignment).Status.Phase.Terminal()
		},
	}
}

func (r *Reconciler) enqueueAgentSetWaiters(ctx context.Context, object client.Object) []ctrl.Request {
	return r.enqueueSeatWaiters(ctx, object.GetNamespace(), object.GetName())
}

func (r *Reconciler) enqueueAssignmentRelease(ctx context.Context, object client.Object) []ctrl.Request {
	work := object.(*v1.Assignment)
	claim := &v1.AgentClaim{}
	key := client.ObjectKey{Namespace: work.Namespace, Name: work.Spec.ClaimName}
	if err := r.Get(ctx, key, claim); err != nil {
		if !apierrors.IsNotFound(err) {
			log.FromContext(ctx).Error(err, "Read claim for Assignment release", "claim", key)
		}
		return nil
	}
	return r.enqueueAvailableSeat(ctx, claim)
}

func (r *Reconciler) enqueueAvailableSeat(ctx context.Context, object client.Object) []ctrl.Request {
	claim := object.(*v1.AgentClaim)
	group := availableClaimGroup(claim)
	if group == "" {
		return nil
	}
	// Both the claim reservation and its queue must be clear. Whichever
	// becomes available last provides a wakeup. Selection still reads live.
	queue := &v1.AssignmentList{}
	err := r.List(ctx, queue, client.InNamespace(claim.Namespace),
		client.MatchingFields{queuedAssignmentIndex: claim.Name}, client.Limit(1))
	if err != nil {
		log.FromContext(ctx).Error(err, "Read queue for available seat", "claim", client.ObjectKeyFromObject(claim))
		return nil
	}
	if len(queue.Items) != 0 {
		return nil
	}
	return r.enqueueSeatWaiters(ctx, claim.Namespace, group)
}

func (r *Reconciler) enqueueSeatWaiters(ctx context.Context, namespace, group string) []ctrl.Request {
	waiters := &v1.WorkflowRunList{}
	err := r.List(ctx, waiters, client.InNamespace(namespace), client.MatchingFields{seatWaitIndex: group})
	if err != nil {
		log.FromContext(ctx).Error(err, "List waiting WorkflowRuns", "namespace", namespace, "seatGroup", group)
		return nil
	}
	requests := make([]ctrl.Request, 0, len(waiters.Items))
	for _, run := range waiters.Items {
		requests = append(requests, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(&run)})
	}
	return requests
}

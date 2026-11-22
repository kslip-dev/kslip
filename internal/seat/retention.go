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

package seat

import (
	"context"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/predicate"

	v1 "github.com/tflynn3/slipway/api/v1alpha1"
)

const assignmentRetention = 24 * time.Hour

func finishAssignment(work *v1.Assignment) {
	work.Status.FinishedAt = new(metav1.Now())
	work.Status.InputDeadline = nil
	work.Status.SendUntil = nil
	work.Status.SendingReply = nil
}

func (r *Reconciler) setupRetention(mgr ctrl.Manager) error {
	terminal := predicate.NewPredicateFuncs(func(object client.Object) bool {
		return object.(*v1.Assignment).Status.Phase.Terminal()
	})
	return ctrl.NewControllerManagedBy(mgr).
		Named("assignment-retention").
		For(&v1.Assignment{}, builder.WithPredicates(terminal)).
		Complete(&assignmentRetentionReconciler{Reconciler: r})
}

type assignmentRetentionReconciler struct {
	*Reconciler
}

func (r *assignmentRetentionReconciler) Reconcile(ctx context.Context, request ctrl.Request) (ctrl.Result, error) {
	work := &v1.Assignment{}
	if err := r.reader().Get(ctx, request.NamespacedName, work); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	if !work.Status.Phase.Terminal() {
		return ctrl.Result{}, nil
	}
	if controllerutil.RemoveFinalizer(work, v1.AssignmentFinalizer) {
		return changed(), r.Update(ctx, work)
	}
	if !work.DeletionTimestamp.IsZero() {
		return ctrl.Result{}, nil
	}
	if work.Status.FinishedAt == nil {
		// Begin retention when an existing result is first reconciled.
		finishAssignment(work)
		return ctrl.Result{RequeueAfter: assignmentRetention}, r.Status().Update(ctx, work)
	}
	if remaining := time.Until(work.Status.FinishedAt.Add(assignmentRetention)); remaining > 0 {
		return ctrl.Result{RequeueAfter: remaining}, nil
	}
	needed, err := r.ownerNeedsAssignment(ctx, work)
	if err != nil {
		return ctrl.Result{}, err
	}
	if needed {
		return ctrl.Result{RequeueAfter: time.Hour}, nil
	}
	err = r.Delete(ctx, work, client.Preconditions{UID: &work.UID, ResourceVersion: &work.ResourceVersion})
	return ctrl.Result{}, client.IgnoreNotFound(err)
}

func (r *assignmentRetentionReconciler) ownerNeedsAssignment(ctx context.Context, work *v1.Assignment) (bool, error) {
	if needed, err := r.changeNeedsAssignment(ctx, work); needed || err != nil {
		return needed, err
	}
	return r.workflowNeedsAssignment(ctx, work)
}

func (r *assignmentRetentionReconciler) changeNeedsAssignment(ctx context.Context, work *v1.Assignment) (bool, error) {
	name, uid := work.Annotations[v1.ChangeNameAnnotation], work.Annotations[v1.ChangeUIDAnnotation]
	if name == "" || uid == "" {
		return false, nil
	}
	change := &v1.Change{}
	err := r.reader().Get(ctx, client.ObjectKey{Namespace: work.Namespace, Name: name}, change)
	if apierrors.IsNotFound(err) {
		return false, nil
	}
	return err == nil && string(change.UID) == uid && !change.Status.Phase.Terminal(), err
}

func (r *assignmentRetentionReconciler) workflowNeedsAssignment(ctx context.Context, work *v1.Assignment) (bool, error) {
	owner := metav1.GetControllerOfNoCopy(work)
	if owner == nil || owner.Kind != "WorkflowRun" ||
		schema.FromAPIVersionAndKind(owner.APIVersion, owner.Kind).Group != v1.GroupVersion.Group {
		return false, nil
	}
	run := &v1.WorkflowRun{}
	err := r.reader().Get(ctx, client.ObjectKey{Namespace: work.Namespace, Name: owner.Name}, run)
	if apierrors.IsNotFound(err) {
		return false, nil
	}
	return err == nil && run.UID == owner.UID && !run.Status.Phase.Terminal(), err
}

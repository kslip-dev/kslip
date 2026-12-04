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

package controller

import (
	"cmp"
	"context"
	"fmt"
	"slices"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/tools/events"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/metrics"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	kslipv1alpha1 "github.com/kslip-dev/kslip/api/v1alpha1"
	"github.com/kslip-dev/kslip/internal/pathset"
	"github.com/kslip-dev/kslip/internal/telemetry"
)

var (
	pathLeaseGroupSize = prometheus.NewHistogram(prometheus.HistogramOpts{
		Name:    "kslip_pathlease_group_size",
		Help:    "Number of live PathLeases in each repository group evaluated.",
		Buckets: prometheus.ExponentialBuckets(1, 2, 12),
	})
	pathLeasePairsCompared = prometheus.NewHistogram(prometheus.HistogramOpts{
		Name:    "kslip_pathlease_pairs_compared",
		Help:    "Number of lease pairs compared in each completed repository group evaluation.",
		Buckets: prometheus.ExponentialBuckets(1, 4, 12),
	})
)

func init() {
	metrics.Registry.MustRegister(pathLeaseGroupSize, pathLeasePairsCompared)
}

// PathLeaseReconciler decides where each PathLease stands among the leases
// of its repository: held, waiting for earlier leases, or expired.
//
// The leases of one repository in one namespace are decided together. A
// reconcile request names that group, not a single lease: its namespace is
// the namespace of the leases, and its name is their repository.
type PathLeaseReconciler struct {
	client.Client
	// apiReader reads the queue assignments persisted on the API server.
	apiReader client.Reader
	// Recorder publishes events about leases.
	Recorder events.EventRecorder
	// Now returns the present time. Nil selects time.Now.
	Now func() time.Time
}

// +kubebuilder:rbac:groups=kslip.dev,resources=pathleases,verbs=get;list;watch
// +kubebuilder:rbac:groups=kslip.dev,resources=pathleases/status,verbs=get;update;patch

// Reconcile decides the leases of one repository in one namespace.
func (r *PathLeaseReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	reader := r.apiReader
	if reader == nil {
		reader = r.Client
	}
	list := &kslipv1alpha1.PathLeaseList{}
	err := reader.List(ctx, list, client.InNamespace(req.Namespace), client.MatchingFields{"spec.repository": req.Name})
	if err != nil {
		return ctrl.Result{}, err
	}

	leases := list.Items
	slices.SortFunc(leases, compareLeaseQueue)

	now := time.Now()
	if r.Now != nil {
		now = r.Now()
	}

	// An expired lease takes no further part, and stays expired however it is
	// renewed afterwards: leases admitted since may conflict with it.
	live := make([]*claimedPaths, 0, len(leases))
	var nextExpiry time.Time
	var lastPosition int64
	for i := range leases {
		lease := &leases[i]
		if !lease.DeletionTimestamp.IsZero() {
			continue
		}
		expiry := lease.ExpiresAt()
		if lease.Status.Phase == kslipv1alpha1.PathLeaseExpired || !now.Before(expiry) {
			if err := r.report(ctx, lease, expiredStatus(lease)); err != nil {
				return ctrl.Result{}, err
			}
			continue
		}
		if nextExpiry.IsZero() || expiry.Before(nextExpiry) {
			nextExpiry = expiry
		}
		claimed, err := newClaimedPaths(lease)
		if err != nil {
			// The API server admits only well-formed patterns.
			return ctrl.Result{}, fmt.Errorf("lease %s: %w", lease.Name, err)
		}
		live = append(live, claimed)
		lastPosition = max(lastPosition, lease.Status.QueuePosition)
	}
	pathLeaseGroupSize.Observe(float64(len(live)))

	const maxReportedConflicts = 16
	for i, later := range live {
		var waitingFor, mergeAfter []string
		var conflicts []kslipv1alpha1.PathLeaseConflict
		for _, earlier := range live[:i] {
			conflict, ok := later.firstConflict(earlier)
			if !ok {
				continue
			}
			if len(conflicts) < maxReportedConflicts {
				conflicts = append(conflicts, conflict)
			}
			// Either lease being Exclusive holds the later one back. Two
			// Ordered leases proceed together and merge in order.
			if later.lease.Spec.Mode == kslipv1alpha1.PathLeaseExclusive ||
				earlier.lease.Spec.Mode == kslipv1alpha1.PathLeaseExclusive {
				waitingFor = append(waitingFor, earlier.lease.Name)
			} else {
				mergeAfter = append(mergeAfter, earlier.lease.Name)
			}
		}
		status := liveStatus(later.lease, waitingFor, mergeAfter, conflicts)
		if status.QueuePosition == 0 {
			lastPosition++
			status.QueuePosition = lastPosition
		}
		// Persist the position and decision together. If a write fails, the
		// next reconciliation starts from the positions that took effect.
		if err := r.report(ctx, later.lease, status); err != nil {
			return ctrl.Result{}, err
		}
	}
	pathLeasePairsCompared.Observe(float64(len(live)) * float64(len(live)-1) / 2)

	if nextExpiry.IsZero() {
		return ctrl.Result{}, nil
	}
	// Decide again when the next lease expires, which may let others through.
	return ctrl.Result{RequeueAfter: max(nextExpiry.Sub(now), time.Millisecond)}, nil
}

func compareLeaseQueue(a, b kslipv1alpha1.PathLease) int {
	switch {
	case a.Status.QueuePosition != 0 && b.Status.QueuePosition != 0:
		return cmp.Compare(a.Status.QueuePosition, b.Status.QueuePosition)
	case a.Status.QueuePosition != 0:
		return -1
	case b.Status.QueuePosition != 0:
		return 1
	// Keep decisions written without a position ahead of new requests.
	case a.Status.Phase != "" && b.Status.Phase == "":
		return -1
	case a.Status.Phase == "" && b.Status.Phase != "":
		return 1
	}
	if order := a.CreationTimestamp.Compare(b.CreationTimestamp.Time); order != 0 {
		return order
	}
	return cmp.Compare(a.Name, b.Name)
}

// claimedPaths is a lease with its patterns parsed.
type claimedPaths struct {
	lease         *kslipv1alpha1.PathLease
	writes, reads []pathset.Pattern
}

func newClaimedPaths(lease *kslipv1alpha1.PathLease) (*claimedPaths, error) {
	parse := func(patterns []kslipv1alpha1.PathPattern) ([]pathset.Pattern, error) {
		parsed := make([]pathset.Pattern, 0, len(patterns))
		for _, pattern := range patterns {
			one, err := pathset.Parse(string(pattern))
			if err != nil {
				return nil, err
			}
			parsed = append(parsed, one)
		}
		return parsed, nil
	}
	writes, err := parse(lease.Spec.Writes)
	if err != nil {
		return nil, err
	}
	reads, err := parse(lease.Spec.Reads)
	if err != nil {
		return nil, err
	}
	return &claimedPaths{lease: lease, writes: writes, reads: reads}, nil
}

// firstConflict reports the first intersecting pattern pair between two leases
// in a way that matters: both write it, or one writes what the other reads.
// Two leases that only read a path do not conflict.
func (c *claimedPaths) firstConflict(other *claimedPaths) (kslipv1alpha1.PathLeaseConflict, bool) {
	if a, b, ok := pathset.FirstIntersection(c.writes, other.writes); ok {
		return kslipv1alpha1.PathLeaseConflict{
			Lease:              other.lease.Name,
			Kind:               kslipv1alpha1.PathLeaseConflictWriteWrite,
			Pattern:            kslipv1alpha1.PathPattern(a.String()),
			ConflictingPattern: kslipv1alpha1.PathPattern(b.String()),
		}, true
	}
	if a, b, ok := pathset.FirstIntersection(c.writes, other.reads); ok {
		return kslipv1alpha1.PathLeaseConflict{
			Lease:              other.lease.Name,
			Kind:               kslipv1alpha1.PathLeaseConflictWriteRead,
			Pattern:            kslipv1alpha1.PathPattern(a.String()),
			ConflictingPattern: kslipv1alpha1.PathPattern(b.String()),
		}, true
	}
	if a, b, ok := pathset.FirstIntersection(c.reads, other.writes); ok {
		return kslipv1alpha1.PathLeaseConflict{
			Lease:              other.lease.Name,
			Kind:               kslipv1alpha1.PathLeaseConflictReadWrite,
			Pattern:            kslipv1alpha1.PathPattern(a.String()),
			ConflictingPattern: kslipv1alpha1.PathPattern(b.String()),
		}, true
	}
	return kslipv1alpha1.PathLeaseConflict{}, false
}

func expiredStatus(lease *kslipv1alpha1.PathLease) kslipv1alpha1.PathLeaseStatus {
	status := kslipv1alpha1.PathLeaseStatus{
		ObservedGeneration: lease.Generation,
		QueuePosition:      lease.Status.QueuePosition,
		Phase:              kslipv1alpha1.PathLeaseExpired,
		Conditions:         slices.Clone(lease.Status.Conditions),
	}
	message := "The lease was not renewed in time"
	setCondition(&status.Conditions, lease.Generation, kslipv1alpha1.PathLeaseConditionHeld, metav1.ConditionFalse,
		kslipv1alpha1.ReasonLeaseExpired, message)
	setCondition(&status.Conditions, lease.Generation, kslipv1alpha1.PathLeaseConditionMergeReady, metav1.ConditionFalse,
		kslipv1alpha1.ReasonLeaseExpired, message)
	return status
}

func liveStatus(
	lease *kslipv1alpha1.PathLease, waitingFor, mergeAfter []string, conflicts []kslipv1alpha1.PathLeaseConflict,
) kslipv1alpha1.PathLeaseStatus {
	status := kslipv1alpha1.PathLeaseStatus{
		ObservedGeneration: lease.Generation,
		QueuePosition:      lease.Status.QueuePosition,
		Phase:              kslipv1alpha1.PathLeaseHeld,
		WaitingFor:         waitingFor,
		MergeAfter:         mergeAfter,
		Conflicts:          conflicts,
		Conditions:         slices.Clone(lease.Status.Conditions),
	}
	held := func(conditionStatus metav1.ConditionStatus, reason, message string) {
		setCondition(&status.Conditions, lease.Generation, kslipv1alpha1.PathLeaseConditionHeld, conditionStatus, reason, message)
	}
	mergeReady := func(conditionStatus metav1.ConditionStatus, reason, message string) {
		setCondition(&status.Conditions, lease.Generation, kslipv1alpha1.PathLeaseConditionMergeReady, conditionStatus, reason, message)
	}

	if len(waitingFor) > 0 {
		status.Phase = kslipv1alpha1.PathLeasePending
		held(metav1.ConditionFalse, kslipv1alpha1.ReasonWaitingForEarlierLeases,
			"Waiting for earlier leases on the same paths: "+boundedNameList(waitingFor))
		mergeReady(metav1.ConditionFalse, kslipv1alpha1.ReasonLeaseNotHeld, "The lease is not held")
		return status
	}
	held(metav1.ConditionTrue, kslipv1alpha1.ReasonLeaseHeld, "No earlier lease keeps this one waiting")
	if len(mergeAfter) > 0 {
		mergeReady(metav1.ConditionFalse, kslipv1alpha1.ReasonEarlierLeasesMergeFirst,
			"The work of earlier leases on the same paths merges first: "+boundedNameList(mergeAfter))
		return status
	}
	mergeReady(metav1.ConditionTrue, kslipv1alpha1.ReasonNoEarlierConflicts, "No earlier lease on the same paths remains")
	return status
}

// report stores a lease's status when it changed, and publishes the change
// of phase.
func (r *PathLeaseReconciler) report(
	ctx context.Context, lease *kslipv1alpha1.PathLease, status kslipv1alpha1.PathLeaseStatus,
) error {
	if equality.Semantic.DeepEqual(lease.Status, status) {
		return nil
	}
	previous := lease.Status.Phase
	lease.Status = status
	if err := r.Status().Update(ctx, lease); err != nil {
		return client.IgnoreNotFound(err)
	}
	if status.Phase == previous {
		return nil
	}
	telemetry.RecordPathLeaseTransition(ctx, string(status.Phase), string(lease.Spec.Mode))
	if status.Phase == kslipv1alpha1.PathLeaseHeld && !lease.CreationTimestamp.IsZero() {
		now := time.Now()
		if r.Now != nil {
			now = r.Now()
		}
		telemetry.RecordPathLeaseWait(ctx, string(lease.Spec.Mode), now.Sub(lease.CreationTimestamp.Time))
	}
	switch status.Phase {
	case kslipv1alpha1.PathLeaseHeld:
		r.Recorder.Eventf(lease, nil, corev1.EventTypeNormal, "Held", "Hold", "The lease is held")
	case kslipv1alpha1.PathLeasePending:
		r.Recorder.Eventf(lease, nil, corev1.EventTypeNormal, "Waiting", "Wait",
			"Waiting for earlier leases on the same paths: %s", boundedNameList(status.WaitingFor))
	case kslipv1alpha1.PathLeaseExpired:
		r.Recorder.Eventf(lease, nil, corev1.EventTypeWarning, "Expired", "Expire", "The lease was not renewed in time")
	}
	return nil
}

// SetupWithManager registers the reconciler with the manager.
func (r *PathLeaseReconciler) SetupWithManager(mgr ctrl.Manager) error {
	// A subsequent pass must see earlier grants even if the informer has not
	// caught up with their status writes.
	r.apiReader = mgr.GetAPIReader()

	// Every lease event concerns the lease's whole group. A lease's own
	// status writes say nothing the reconciler acts on.
	group := handler.EnqueueRequestsFromMapFunc(func(_ context.Context, object client.Object) []reconcile.Request {
		lease := object.(*kslipv1alpha1.PathLease)
		return []reconcile.Request{{Namespace: lease.Namespace, Name: lease.Spec.Repository}}
	})
	specChanges := predicate.Funcs{
		UpdateFunc: func(update event.UpdateEvent) bool {
			return update.ObjectOld.GetGeneration() != update.ObjectNew.GetGeneration() ||
				update.ObjectOld.GetDeletionTimestamp().IsZero() != update.ObjectNew.GetDeletionTimestamp().IsZero()
		},
	}
	return ctrl.NewControllerManagedBy(mgr).
		Named("pathlease").
		Watches(&kslipv1alpha1.PathLease{}, group, builder.WithPredicates(specChanges)).
		Complete(r)
}

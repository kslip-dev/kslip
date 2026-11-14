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

package change

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	slipwayv1alpha1 "github.com/tflynn3/slipway/api/v1alpha1"
)

var (
	errNoBoundSeats = errors.New("no bound seats")
	errGroupMissing = errors.New("claim group missing")
	// ErrLeaseUnavailable reports a missing, expired or differently owned lease.
	ErrLeaseUnavailable = errors.New("lease unavailable")
)

// Seats identifies the planner and builders resolved from an AgentSet.
type Seats struct {
	Planner  string
	Builders []string
}

// LeaseKey identifies one PathLease and its holder.
type LeaseKey struct {
	Namespace string
	Name      string
	Holder    string
	UID       types.UID
}

// LeaseRequest describes the PathLease that one task needs.
type LeaseRequest struct {
	Key         LeaseKey
	Repository  string
	Reads       []slipwayv1alpha1.PathPattern
	Writes      []slipwayv1alpha1.PathPattern
	Annotations map[string]string
}

// LeaseStatus describes the conditions last observed for scheduling.
type LeaseStatus struct {
	Held       bool
	MergeReady bool
}

const (
	leaseDurationSeconds = int32(5 * time.Minute / time.Second)
	// Start renewing early enough for the controller to retry through an outage.
	leaseRenewWindow = 4 * time.Minute
	// Leave enough time for the Git push and its settlement window.
	mergeLeaseWindow = pushTimeout + PushSettleTime + 5*time.Second
)

// Kubernetes resolves seats and holds leases for managed Git operations.
type Kubernetes struct {
	// Client reads directly from the API server so merge authorization uses
	// the latest lease state.
	Client client.Client
}

// ResolveSeats finds the planner and available builders owned by the AgentSet.
func (k *Kubernetes) ResolveSeats(ctx context.Context, change *slipwayv1alpha1.Change) (Seats, error) {
	input := change.Spec
	key := client.ObjectKey{Namespace: change.Namespace, Name: input.AgentSet}
	set := &slipwayv1alpha1.AgentSet{}
	if err := k.Client.Get(ctx, key, set); err != nil {
		return Seats{}, err
	}
	planners, err := groupOf(set, input.PlannerGroup)
	if err != nil {
		return Seats{}, err
	}
	builders, err := groupOf(set, input.BuilderGroup)
	if err != nil {
		return Seats{}, err
	}
	claims := &slipwayv1alpha1.AgentClaimList{}
	if err := k.Client.List(ctx, claims, client.InNamespace(set.Namespace),
		client.MatchingLabels{slipwayv1alpha1.LabelAgentSetName: set.Name}); err != nil {
		return Seats{}, err
	}
	plannerSeats := boundSeats(set, planners, claims.Items)
	builderSeats := boundSeats(set, builders, claims.Items)
	if len(plannerSeats) == 0 || len(builderSeats) == 0 {
		return Seats{}, fmt.Errorf("%w: AgentSet %s needs a bound seat in each of %q and %q", errNoBoundSeats, key, planners.Name, builders.Name)
	}
	return Seats{Planner: plannerSeats[0], Builders: builderSeats}, nil
}

func groupOf(set *slipwayv1alpha1.AgentSet, name string) (slipwayv1alpha1.ClaimGroup, error) {
	for _, group := range set.Spec.Claims {
		if group.Name == name {
			return group, nil
		}
	}
	err := fmt.Errorf("AgentSet %s/%s has no group %q", set.Namespace, set.Name, name)
	return slipwayv1alpha1.ClaimGroup{}, fmt.Errorf("%w: %v", errGroupMissing, err)
}

func boundSeats(set *slipwayv1alpha1.AgentSet, group slipwayv1alpha1.ClaimGroup, claims []slipwayv1alpha1.AgentClaim) []string {
	bound := BoundClaims(set, group, claims)
	seats := make([]string, len(bound))
	for i, claim := range bound {
		seats[i] = claim.Name
	}
	return seats
}

// BoundClaims returns the current bound claims of a group in replica order.
func BoundClaims(
	set *slipwayv1alpha1.AgentSet, group slipwayv1alpha1.ClaimGroup, claims []slipwayv1alpha1.AgentClaim,
) []*slipwayv1alpha1.AgentClaim {
	replicas := 1
	if group.Replicas != nil {
		replicas = int(*group.Replicas)
	}
	type indexedSeat struct {
		index int
		claim *slipwayv1alpha1.AgentClaim
	}
	var found []indexedSeat
	for i := range claims {
		claim := &claims[i]
		if !claim.DeletionTimestamp.IsZero() || !metav1.IsControlledBy(claim, set) ||
			claim.Labels[slipwayv1alpha1.LabelClaimGroup] != group.Name ||
			claim.Spec.AgentRef != group.Template.Spec.AgentRef ||
			claim.Status.Phase != slipwayv1alpha1.AgentClaimBound || claim.Status.Session == nil {
			continue
		}
		index, err := strconv.Atoi(claim.Labels[slipwayv1alpha1.LabelClaimIndex])
		if err != nil || index < 0 || index >= replicas {
			continue
		}
		found = append(found, indexedSeat{index: index, claim: claim})
	}
	slices.SortFunc(found, func(a, b indexedSeat) int { return cmp.Compare(a.index, b.index) })
	bound := make([]*slipwayv1alpha1.AgentClaim, len(found))
	for i, match := range found {
		bound[i] = match.claim
	}
	return bound
}

// AcquireLease creates the lease. A retry after a lost API response uses the
// same object if its immutable spec matches the request.
func (k *Kubernetes) AcquireLease(ctx context.Context, req LeaseRequest) error {
	key := req.Key
	lease := &slipwayv1alpha1.PathLease{
		Namespace:   key.Namespace,
		Name:        key.Name,
		Annotations: req.Annotations,
		Spec: slipwayv1alpha1.PathLeaseSpec{
			Repository:           req.Repository,
			Writes:               req.Writes,
			Reads:                req.Reads,
			Mode:                 slipwayv1alpha1.PathLeaseOrdered,
			Holder:               key.Holder,
			LeaseDurationSeconds: leaseDurationSeconds,
			RenewTime:            new(metav1.NewMicroTime(time.Now())),
		},
	}
	err := k.Client.Create(ctx, lease)
	switch {
	case apierrors.IsAlreadyExists(err):
		current, err := k.ownedLease(ctx, key)
		if err != nil {
			return err
		}
		if current.Spec.Repository != req.Repository || current.Spec.Mode != slipwayv1alpha1.PathLeaseOrdered ||
			!slices.Equal(current.Spec.Writes, req.Writes) || !slices.Equal(current.Spec.Reads, req.Reads) {
			return leaseError(key, "has a different specification")
		}
		return nil
	default:
		return err
	}
}

// LeaseUID returns the identity of a lease with the expected holder.
func (k *Kubernetes) LeaseUID(ctx context.Context, key LeaseKey) (types.UID, error) {
	lease, err := k.ownedLease(ctx, key)
	if err != nil {
		return "", err
	}
	return lease.UID, nil
}

// ReleaseLease deletes the specified lease if it still belongs to the holder.
func (k *Kubernetes) ReleaseLease(ctx context.Context, key LeaseKey) error {
	lease, err := k.ownedLease(ctx, key)
	switch {
	case apierrors.IsNotFound(err), errors.Is(err, ErrLeaseUnavailable):
		return nil
	case err != nil:
		return err
	}
	return client.IgnoreNotFound(k.Client.Delete(ctx, lease, client.Preconditions{UID: &lease.UID, ResourceVersion: &lease.ResourceVersion}))
}

// RenewLease extends a live lease and reads its admission and merge conditions.
func (k *Kubernetes) RenewLease(ctx context.Context, key LeaseKey) (LeaseStatus, error) {
	lease, err := k.liveLease(ctx, key)
	if err != nil {
		return LeaseStatus{}, err
	}
	status := LeaseStatus{
		Held:       lease.Status.Phase == slipwayv1alpha1.PathLeaseHeld && lease.Status.ObservedGeneration == lease.Generation,
		MergeReady: mergeReady(lease),
	}
	now := time.Now()
	if lease.ExpiresAt().Sub(now) <= leaseRenewWindow || lease.Spec.LeaseDurationSeconds < leaseDurationSeconds {
		lease.Spec.LeaseDurationSeconds = max(lease.Spec.LeaseDurationSeconds, leaseDurationSeconds)
		lease.Spec.RenewTime = new(metav1.NewMicroTime(now))
		if err := k.Client.Update(ctx, lease); err != nil {
			return LeaseStatus{}, err
		}
		// The renewal advances the generation. Defer merge work until the
		// lease controller publishes current authorization.
		status.MergeReady = false
	}
	return status, nil
}

// VerifyMergeLease checks the lease again immediately before the Git operation
// updates the base ref.
func (k *Kubernetes) VerifyMergeLease(ctx context.Context, key LeaseKey) error {
	lease, err := k.liveLease(ctx, key)
	if err != nil {
		return err
	}
	if !mergeReady(lease) {
		return fmt.Errorf("PathLease %s/%s is waiting to merge", key.Namespace, key.Name)
	}
	if time.Until(lease.ExpiresAt()) < mergeLeaseWindow {
		return fmt.Errorf("PathLease %s/%s needs renewal before merging", key.Namespace, key.Name)
	}
	return nil
}

func mergeReady(lease *slipwayv1alpha1.PathLease) bool {
	return lease.Status.Phase == slipwayv1alpha1.PathLeaseHeld && lease.Status.ObservedGeneration == lease.Generation &&
		meta.IsStatusConditionTrue(lease.Status.Conditions, slipwayv1alpha1.PathLeaseConditionMergeReady)
}

func (k *Kubernetes) liveLease(ctx context.Context, key LeaseKey) (*slipwayv1alpha1.PathLease, error) {
	lease, err := k.ownedLease(ctx, key)
	switch {
	case apierrors.IsNotFound(err):
		return nil, leaseError(key, "is missing")
	case err != nil:
		return nil, err
	case !lease.DeletionTimestamp.IsZero() || lease.Status.Phase == slipwayv1alpha1.PathLeaseExpired ||
		!time.Now().Before(lease.ExpiresAt()):
		return nil, leaseError(key, "has expired or is being deleted")
	default:
		return lease, nil
	}
}

func (k *Kubernetes) ownedLease(ctx context.Context, key LeaseKey) (*slipwayv1alpha1.PathLease, error) {
	lease := &slipwayv1alpha1.PathLease{}
	if err := k.Client.Get(ctx, client.ObjectKey{Namespace: key.Namespace, Name: key.Name}, lease); err != nil {
		return nil, err
	}
	if lease.Spec.Holder != key.Holder || key.UID != "" && lease.UID != key.UID {
		return nil, leaseError(key, "has a different holder")
	}
	return lease, nil
}

func leaseError(key LeaseKey, reason string) error {
	return fmt.Errorf("%w: PathLease %s/%s %s", ErrLeaseUnavailable, key.Namespace, key.Name, reason)
}

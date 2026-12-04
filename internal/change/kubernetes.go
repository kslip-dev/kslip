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

package change

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/validation"
	"sigs.k8s.io/controller-runtime/pkg/client"

	kslipv1alpha1 "github.com/kslip-dev/kslip/api/v1alpha1"
	"github.com/kslip-dev/kslip/internal/seat"
)

var (
	errNoAvailableSeats = errors.New("no available seats")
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
	Mode        kslipv1alpha1.PathLeaseMode
	Reads       []kslipv1alpha1.PathPattern
	Writes      []kslipv1alpha1.PathPattern
	Labels      map[string]string
	Annotations map[string]string
}

const maxLeaseHolderLength = 253

// FormatLeaseHolder builds a readable, UID-unique PathLease holder identifier
// within the 253-character CRD limit.
func FormatLeaseHolder(kind, name string, uid types.UID, suffix string) string {
	tail := "/" + string(uid)
	if suffix != "" {
		tail += "/" + suffix
	}
	prefix := kind + "/"
	maxName := maxLeaseHolderLength - len(prefix) - len(tail)
	if maxName <= 0 {
		h := prefix + strings.TrimPrefix(tail, "/")
		if len(h) > maxLeaseHolderLength {
			return h[:maxLeaseHolderLength]
		}
		return h
	}
	if len(name) > maxName {
		name = name[:maxName]
	}
	return prefix + name + tail
}

// LeaseOwnerLabels returns standard kslip lineage labels for a controller-created PathLease.
func LeaseOwnerLabels(kind, name string) map[string]string {
	labels := map[string]string{
		kslipv1alpha1.LabelOwnerKind: kind,
	}
	if len(validation.IsValidLabelValue(name)) == 0 {
		labels[kslipv1alpha1.LabelOwnerName] = name
	}
	return labels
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
	Client     client.Client
	QueueCache client.Reader
}

// ResolveSeats finds an idle planner and the bound seats that set the batch size.
func (k *Kubernetes) ResolveSeats(ctx context.Context, change *kslipv1alpha1.Change) (Seats, error) {
	input := change.Spec
	key := client.ObjectKey{Namespace: change.Namespace, Name: input.AgentSet}
	groups, err := seat.LoadGroupSeats(ctx, k.Client, key)
	if err != nil {
		return Seats{}, err
	}
	planners, err := groups.Bound(input.PlannerGroup)
	if err != nil {
		return Seats{}, err
	}
	builders, err := groups.Bound(input.BuilderGroup)
	if err != nil {
		return Seats{}, err
	}
	planner, err := seat.SelectIdle(ctx, k.Client, k.QueueCache, planners, nil)
	if err != nil {
		return Seats{}, err
	}
	if planner == "" || len(builders) == 0 {
		return Seats{}, fmt.Errorf("%w: AgentSet %s needs an idle %q seat and a bound %q seat",
			errNoAvailableSeats, key, input.PlannerGroup, input.BuilderGroup)
	}
	names := make([]string, len(builders))
	for i, builder := range builders {
		names[i] = builder.Name
	}
	return Seats{Planner: planner, Builders: names}, nil
}

// AcquireLease creates the lease. A retry after a lost API response uses the
// same object if its immutable spec matches the request.
func (k *Kubernetes) AcquireLease(ctx context.Context, req LeaseRequest) error {
	key := req.Key
	mode := req.Mode
	if mode == "" {
		mode = kslipv1alpha1.PathLeaseOrdered
	}
	lease := &kslipv1alpha1.PathLease{
		Namespace:   key.Namespace,
		Name:        key.Name,
		Labels:      req.Labels,
		Annotations: req.Annotations,
		Spec: kslipv1alpha1.PathLeaseSpec{
			Repository:           req.Repository,
			Writes:               req.Writes,
			Reads:                req.Reads,
			Mode:                 mode,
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
		if current.Spec.Repository != req.Repository || current.Spec.Mode != mode ||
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
		Held:       lease.Status.Phase == kslipv1alpha1.PathLeaseHeld && lease.Status.ObservedGeneration == lease.Generation,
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

func mergeReady(lease *kslipv1alpha1.PathLease) bool {
	return lease.Status.Phase == kslipv1alpha1.PathLeaseHeld && lease.Status.ObservedGeneration == lease.Generation &&
		meta.IsStatusConditionTrue(lease.Status.Conditions, kslipv1alpha1.PathLeaseConditionMergeReady)
}

func (k *Kubernetes) liveLease(ctx context.Context, key LeaseKey) (*kslipv1alpha1.PathLease, error) {
	lease, err := k.ownedLease(ctx, key)
	switch {
	case apierrors.IsNotFound(err):
		return nil, leaseError(key, "is missing")
	case err != nil:
		return nil, err
	case !lease.DeletionTimestamp.IsZero() || lease.Status.Phase == kslipv1alpha1.PathLeaseExpired ||
		!time.Now().Before(lease.ExpiresAt()):
		return nil, leaseError(key, "has expired or is being deleted")
	default:
		return lease, nil
	}
}

func (k *Kubernetes) ownedLease(ctx context.Context, key LeaseKey) (*kslipv1alpha1.PathLease, error) {
	lease := &kslipv1alpha1.PathLease{}
	if err := k.Client.Get(ctx, client.ObjectKey{Namespace: key.Namespace, Name: key.Name}, lease); err != nil {
		return nil, err
	}
	if key.UID != "" && lease.UID != key.UID {
		return nil, leaseError(key, "has a different holder")
	}
	// Accept legacy name-only holders when the persisted lease UID already matches,
	// so live controller upgrades do not orphan in-flight leases.
	if lease.Spec.Holder != key.Holder && (key.UID == "" || lease.Spec.Holder != key.Name) {
		return nil, leaseError(key, "has a different holder")
	}
	return lease, nil
}

func leaseError(key LeaseKey, reason string) error {
	return fmt.Errorf("%w: PathLease %s/%s %s", ErrLeaseUnavailable, key.Namespace, key.Name, reason)
}

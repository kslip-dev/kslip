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
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/metrics"

	v1 "github.com/tflynn3/slipway/api/v1alpha1"
)

var (
	seatSelectionCandidates = prometheus.NewHistogram(prometheus.HistogramOpts{
		Name:    "slipway_seat_selection_candidates",
		Help:    "Number of bound seat candidates supplied to each idle seat selection.",
		Buckets: prometheus.ExponentialBuckets(1, 2, 11),
	})
	seatSelectionLists = prometheus.NewHistogram(prometheus.HistogramOpts{
		Name:    "slipway_seat_selection_assignment_lists",
		Help:    "Number of live Assignment list requests attempted by each idle seat selection.",
		Buckets: prometheus.ExponentialBuckets(1, 2, 11),
	})
	seatSelectionDuration = prometheus.NewHistogram(prometheus.HistogramOpts{
		Name: "slipway_seat_selection_duration_seconds",
		Help: "Time spent selecting an idle seat, including Assignment list requests.",
	})
)

func init() {
	metrics.Registry.MustRegister(seatSelectionCandidates, seatSelectionLists, seatSelectionDuration)
}

// ErrGroupMissing reports a group that is not defined by the AgentSet.
var ErrGroupMissing = errors.New("claim group missing")

// GroupSeats holds the live AgentSet and its claims for one reconcile pass.
type GroupSeats struct {
	set    v1.AgentSet
	claims []v1.AgentClaim
}

// LoadGroupSeats reads the team and its labeled claims.
func LoadGroupSeats(ctx context.Context, reader client.Reader, key client.ObjectKey) (*GroupSeats, error) {
	seats := &GroupSeats{}
	if err := reader.Get(ctx, key, &seats.set); err != nil {
		return nil, err
	}
	claims := &v1.AgentClaimList{}
	if err := reader.List(ctx, claims, client.InNamespace(key.Namespace),
		client.MatchingLabels{v1.LabelAgentSetName: key.Name}); err != nil {
		return nil, err
	}
	seats.claims = claims.Items
	return seats, nil
}

// Bound returns the live bound claims of a group in replica order.
func (s *GroupSeats) Bound(name string) ([]*v1.AgentClaim, error) {
	index := slices.IndexFunc(s.set.Spec.Claims, func(group v1.ClaimGroup) bool { return group.Name == name })
	if index < 0 {
		return nil, fmt.Errorf("%w: AgentSet %s/%s has no group %q", ErrGroupMissing, s.set.Namespace, s.set.Name, name)
	}
	group := s.set.Spec.Claims[index]
	replicas := 1
	if group.Replicas != nil {
		replicas = int(*group.Replicas)
	}
	type indexedSeat struct {
		index int
		claim *v1.AgentClaim
	}
	var found []indexedSeat
	for i := range s.claims {
		claim := &s.claims[i]
		if !claim.DeletionTimestamp.IsZero() || !metav1.IsControlledBy(claim, &s.set) ||
			claim.Labels[v1.LabelClaimGroup] != group.Name || claim.Spec.AgentRef != group.Template.Spec.AgentRef ||
			claim.Status.Phase != v1.AgentClaimBound || claim.Status.Session == nil {
			continue
		}
		index, err := strconv.Atoi(claim.Labels[v1.LabelClaimIndex])
		if err != nil || index < 0 || index >= replicas {
			continue
		}
		found = append(found, indexedSeat{index: index, claim: claim})
	}
	slices.SortFunc(found, func(a, b indexedSeat) int { return cmp.Compare(a.index, b.index) })
	bound := make([]*v1.AgentClaim, len(found))
	for i, match := range found {
		bound[i] = match.claim
	}
	return bound, nil
}

// AssignmentQueueIndex is the cached index of nonterminal Assignments by seat.
const AssignmentQueueIndex = "seat.assignmentQueue"

// AssignmentQueueKey indexes the seat a nonterminal Assignment keeps busy.
func AssignmentQueueKey(object client.Object) []string {
	work := object.(*v1.Assignment)
	if work.Status.Phase.Terminal() {
		return nil
	}
	return []string{work.Spec.ClaimName}
}

// HasQueuedAssignment reports whether the indexed cache sees work for a seat.
func HasQueuedAssignment(ctx context.Context, cache client.Reader, seat client.ObjectKey) (bool, error) {
	queue := &v1.AssignmentList{}
	err := cache.List(ctx, queue, client.InNamespace(seat.Namespace),
		client.MatchingFields{AssignmentQueueIndex: seat.Name}, client.Limit(1), client.UnsafeDisableDeepCopy)
	return len(queue.Items) != 0, err
}

// SelectIdle prefers eligible claims whose cache shows an empty queue and
// confirms availability live. A stale cache cannot hide the last idle seat.
// The Assignment controller serializes admission when callers select the same seat.
func SelectIdle(ctx context.Context, reader, cache client.Reader, claims []*v1.AgentClaim, reserved func(string) bool) (string, error) {
	start := time.Now()
	lists := 0
	defer func() {
		seatSelectionCandidates.Observe(float64(len(claims)))
		seatSelectionLists.Observe(float64(lists))
		seatSelectionDuration.Observe(time.Since(start).Seconds())
	}()
	checkLive := func(claim *v1.AgentClaim) (bool, error) {
		queue := &v1.AssignmentList{}
		lists++
		err := reader.List(ctx, queue, client.InNamespace(claim.Namespace),
			client.MatchingFieldsSelector{Selector: queueSelector(claim.Name)}, client.Limit(1))
		return len(queue.Items) != 0, err
	}
	var skipped []*v1.AgentClaim
	for _, claim := range claims {
		if claim.Status.ActiveAssignment != nil || claim.Status.Replacing || claim.Status.PendingReset() ||
			reserved != nil && reserved(claim.Name) {
			continue
		}
		if cache != nil {
			queued, err := HasQueuedAssignment(ctx, cache, client.ObjectKeyFromObject(claim))
			if err == nil && queued {
				skipped = append(skipped, claim)
				continue
			}
		}
		queued, err := checkLive(claim)
		if err != nil {
			return "", err
		}
		if !queued {
			return claim.Name, nil
		}
	}
	if len(skipped) == 0 {
		return "", nil
	}
	if len(skipped) == 1 {
		queued, err := checkLive(skipped[0])
		if queued || err != nil {
			return "", err
		}
		return skipped[0].Name, nil
	}

	// Confirm cached-busy candidates together. If unrelated queues fill
	// the page, check unresolved seats directly to bound API work.
	queue := &v1.AssignmentList{}
	lists++
	if err := reader.List(ctx, queue, client.InNamespace(skipped[0].Namespace),
		client.MatchingFieldsSelector{Selector: nonterminalAssignments()}, client.Limit(128)); err != nil {
		return "", err
	}
	busy := make(map[string]struct{}, len(queue.Items))
	for _, work := range queue.Items {
		busy[work.Spec.ClaimName] = struct{}{}
	}
	for _, claim := range skipped {
		if _, found := busy[claim.Name]; found {
			continue
		}
		if queue.Continue != "" {
			queued, err := checkLive(claim)
			if err != nil {
				return "", err
			}
			if queued {
				continue
			}
		}
		return claim.Name, nil
	}
	return "", nil
}

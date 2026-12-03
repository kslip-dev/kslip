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

package seat

import (
	"context"
	"testing"

	. "github.com/onsi/gomega"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	v1 "github.com/kslip-dev/kslip/api/v1alpha1"
)

// queueReader evaluates field selectors with != terms against fake.Client.
type queueReader struct {
	client.Reader
}

func (q queueReader) List(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error {
	assignments, ok := list.(*v1.AssignmentList)
	if !ok {
		return q.Reader.List(ctx, list, opts...)
	}
	var lo client.ListOptions
	for _, opt := range opts {
		opt.ApplyToList(&lo)
	}
	if lo.FieldSelector == nil {
		return q.Reader.List(ctx, list, opts...)
	}
	var all v1.AssignmentList
	if err := q.Reader.List(ctx, &all, client.InNamespace(lo.Namespace)); err != nil {
		return err
	}
	assignments.Items = nil
	for _, item := range all.Items {
		set := fields.Set{
			"spec.claimName": item.Spec.ClaimName,
			"status.phase":   string(item.Status.Phase),
		}
		if lo.FieldSelector.Matches(set) {
			assignments.Items = append(assignments.Items, item)
			if lo.Limit > 0 && int64(len(assignments.Items)) >= lo.Limit {
				break
			}
		}
	}
	return nil
}

func TestGroupSeatsBoundAndSelectIdle(t *testing.T) {
	g := NewWithT(t)
	scheme := runtime.NewScheme()
	g.Expect(v1.AddToScheme(scheme)).To(Succeed())

	set := &v1.AgentSet{
		Namespace: "team",
		Name:      "crew",
		UID:       types.UID("set-uid"),
		Spec: v1.AgentSetSpec{
			Claims: []v1.ClaimGroup{{
				Name:     "builder",
				Replicas: new(int32(2)),
				Template: v1.AgentClaimTemplate{
					Spec: v1.AgentClaimSpec{AgentRef: v1.AgentReference{Name: "builder-agent"}},
				},
			}},
		},
	}
	ownerRef := *metav1.NewControllerRef(set, v1.GroupVersion.WithKind("AgentSet"))

	claim0 := &v1.AgentClaim{
		Namespace: "team", Name: "crew-builder-0",
		Labels: map[string]string{
			v1.LabelAgentSetName: "crew",
			v1.LabelClaimGroup:   "builder",
			v1.LabelClaimIndex:   "0",
		},
		OwnerReferences: []metav1.OwnerReference{ownerRef},
		Spec:            v1.AgentClaimSpec{AgentRef: v1.AgentReference{Name: "builder-agent"}},
		Status: v1.AgentClaimStatus{
			Phase:   v1.AgentClaimBound,
			Session: &v1.BoundSession{ID: "s-0"},
		},
	}
	claim1 := &v1.AgentClaim{
		Namespace: "team", Name: "crew-builder-1",
		Labels: map[string]string{
			v1.LabelAgentSetName: "crew",
			v1.LabelClaimGroup:   "builder",
			v1.LabelClaimIndex:   "1",
		},
		OwnerReferences: []metav1.OwnerReference{ownerRef},
		Spec:            v1.AgentClaimSpec{AgentRef: v1.AgentReference{Name: "builder-agent"}},
		Status: v1.AgentClaimStatus{
			Phase:   v1.AgentClaimBound,
			Session: &v1.BoundSession{ID: "s-1"},
		},
	}
	// Pending assignment queued on claim0 should steer SelectIdle to claim1.
	queued := &v1.Assignment{
		Namespace: "team", Name: "work-0",
		Spec:   v1.AssignmentSpec{ClaimName: "crew-builder-0", Text: "do work"},
		Status: v1.AssignmentStatus{Phase: v1.AssignmentPending},
	}

	kube := fake.NewClientBuilder().
		WithScheme(scheme).
		WithObjects(set, claim0, claim1, queued).
		WithIndex(&v1.Assignment{}, AssignmentQueueIndex, AssignmentQueueKey).
		WithIndex(&v1.Assignment{}, "spec.claimName", func(o client.Object) []string {
			return []string{o.(*v1.Assignment).Spec.ClaimName}
		}).
		WithIndex(&v1.Assignment{}, "status.phase", func(o client.Object) []string {
			return []string{string(o.(*v1.Assignment).Status.Phase)}
		}).
		Build()

	groups, err := LoadGroupSeats(t.Context(), kube, client.ObjectKeyFromObject(set))
	g.Expect(err).NotTo(HaveOccurred())

	_, err = groups.Bound("missing")
	g.Expect(err).To(MatchError(ErrGroupMissing))

	bound, err := groups.Bound("builder")
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(bound).To(HaveLen(2))

	hasQueued, err := HasQueuedAssignment(t.Context(), kube, client.ObjectKey{Namespace: "team", Name: "crew-builder-0"})
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(hasQueued).To(BeTrue())

	selected, err := SelectIdle(t.Context(), queueReader{kube}, kube, bound, nil)
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(selected).To(Equal("crew-builder-1"))

	// Excluding claim1 leaves no idle seats.
	selected, err = SelectIdle(t.Context(), queueReader{kube}, kube, bound, func(name string) bool { return name == "crew-builder-1" })
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(selected).To(BeEmpty())
}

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
	"context"
	"fmt"
	"testing"

	. "github.com/onsi/gomega"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/events"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	kslipv1alpha1 "github.com/kslip-dev/kslip/api/v1alpha1"
)

func TestBoundedNameListCapsLength(t *testing.T) {
	g := NewWithT(t)
	g.Expect(boundedNameList([]string{"a", "b"})).To(Equal("a, b"))
	many := make([]string, 30)
	for i := range many {
		many[i] = fmt.Sprintf("lease-%02d", i)
	}
	got := boundedNameList(many)
	g.Expect(got).To(HaveSuffix(", and 10 more"))
	g.Expect(len(got)).To(BeNumerically("<", 300))
}

func TestEnsureClaimDoesNotHijackForeignClaimOnCacheMiss(t *testing.T) {
	g := NewWithT(t)
	scheme := runtime.NewScheme()
	g.Expect(kslipv1alpha1.AddToScheme(scheme)).To(Succeed())

	foreign := &kslipv1alpha1.AgentClaim{}
	foreign.Namespace = "team"
	foreign.Name = "crew-builder-0"
	foreign.UID = types.UID("foreign-uid")
	foreign.Spec.AgentRef.Name = "builder"
	foreign.Spec.RebindPolicy = kslipv1alpha1.RebindOnLoss

	set := &kslipv1alpha1.AgentSet{}
	set.Namespace = "team"
	set.Name = "crew"
	set.UID = types.UID("set-uid")
	set.Spec.Claims = []kslipv1alpha1.ClaimGroup{{
		Name:     "builder",
		Replicas: new(int32(1)),
		Template: kslipv1alpha1.AgentClaimTemplate{
			Spec: kslipv1alpha1.AgentClaimSpec{
				AgentRef:     kslipv1alpha1.AgentReference{Name: "builder"},
				RebindPolicy: kslipv1alpha1.RebindAlways,
			},
		},
	}}

	base := fake.NewClientBuilder().WithScheme(scheme).WithObjects(foreign, set).Build()
	r := &AgentSetReconciler{
		Client:   staleNotFoundClient{Client: base, missName: foreign.Name},
		Recorder: events.NewFakeRecorder(8),
	}

	outcome, err := r.ensureClaim(t.Context(), set, &set.Spec.Claims[0], 0, foreign.Name)
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(outcome).To(Equal(claimPending))

	after := &kslipv1alpha1.AgentClaim{}
	g.Expect(base.Get(t.Context(), client.ObjectKeyFromObject(foreign), after)).To(Succeed())
	g.Expect(after.OwnerReferences).To(BeEmpty())
	g.Expect(after.Spec.RebindPolicy).To(Equal(kslipv1alpha1.RebindOnLoss))
}

type staleNotFoundClient struct {
	client.Client
	missName string
}

func (c staleNotFoundClient) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	if key.Name == c.missName {
		return apierrors.NewNotFound(kslipv1alpha1.GroupVersion.WithResource("agentclaims").GroupResource(), key.Name)
	}
	return c.Client.Get(ctx, key, obj, opts...)
}

func TestPathLeaseFirstConflictClassifiesWriteWriteAndSightlines(t *testing.T) {
	g := NewWithT(t)

	earlier, err := newClaimedPaths(&kslipv1alpha1.PathLease{
		Name: "lease-a",
		Spec: kslipv1alpha1.PathLeaseSpec{
			Writes: []kslipv1alpha1.PathPattern{"internal/cart/**"},
			Reads:  []kslipv1alpha1.PathPattern{"api/pricing.proto"},
		},
	})
	g.Expect(err).NotTo(HaveOccurred())

	ww, err := newClaimedPaths(&kslipv1alpha1.PathLease{
		Name: "lease-ww",
		Spec: kslipv1alpha1.PathLeaseSpec{Writes: []kslipv1alpha1.PathPattern{"internal/cart/total.go"}},
	})
	g.Expect(err).NotTo(HaveOccurred())
	c, ok := ww.firstConflict(earlier)
	g.Expect(ok).To(BeTrue())
	g.Expect(c).To(Equal(kslipv1alpha1.PathLeaseConflict{
		Lease:              "lease-a",
		Kind:               kslipv1alpha1.PathLeaseConflictWriteWrite,
		Pattern:            "internal/cart/total.go",
		ConflictingPattern: "internal/cart/**",
	}))

	wr, err := newClaimedPaths(&kslipv1alpha1.PathLease{
		Name: "lease-wr",
		Spec: kslipv1alpha1.PathLeaseSpec{Writes: []kslipv1alpha1.PathPattern{"api/*.proto"}},
	})
	g.Expect(err).NotTo(HaveOccurred())
	c, ok = wr.firstConflict(earlier)
	g.Expect(ok).To(BeTrue())
	g.Expect(c).To(Equal(kslipv1alpha1.PathLeaseConflict{
		Lease:              "lease-a",
		Kind:               kslipv1alpha1.PathLeaseConflictWriteRead,
		Pattern:            "api/*.proto",
		ConflictingPattern: "api/pricing.proto",
	}))

	rw, err := newClaimedPaths(&kslipv1alpha1.PathLease{
		Name: "lease-rw",
		Spec: kslipv1alpha1.PathLeaseSpec{
			Writes: []kslipv1alpha1.PathPattern{"docs/**"},
			Reads:  []kslipv1alpha1.PathPattern{"internal/cart/api.go"},
		},
	})
	g.Expect(err).NotTo(HaveOccurred())
	c, ok = rw.firstConflict(earlier)
	g.Expect(ok).To(BeTrue())
	g.Expect(c).To(Equal(kslipv1alpha1.PathLeaseConflict{
		Lease:              "lease-a",
		Kind:               kslipv1alpha1.PathLeaseConflictReadWrite,
		Pattern:            "internal/cart/api.go",
		ConflictingPattern: "internal/cart/**",
	}))
}

func TestAgentSetTracksCurrentReplicasSeparatelyFromBoundReplicas(t *testing.T) {
	g := NewWithT(t)
	scheme := runtime.NewScheme()
	g.Expect(kslipv1alpha1.AddToScheme(scheme)).To(Succeed())

	set := &kslipv1alpha1.AgentSet{
		Namespace: "team", Name: "core", UID: types.UID("set-1"),
		Spec: kslipv1alpha1.AgentSetSpec{
			Claims: []kslipv1alpha1.ClaimGroup{{
				Name:     "builder",
				Replicas: new(int32(2)),
				Template: kslipv1alpha1.AgentClaimTemplate{
					Spec: kslipv1alpha1.AgentClaimSpec{
						AgentRef:     kslipv1alpha1.AgentReference{Name: "builder"},
						RebindPolicy: kslipv1alpha1.RebindAlways,
						ResetPolicy:  kslipv1alpha1.ResetNever,
					},
				},
			}},
		},
	}

	makeClaim := func(idx string, current bool) *kslipv1alpha1.AgentClaim {
		condStatus := metav1.ConditionTrue
		reason := kslipv1alpha1.ReasonRevisionCurrent
		if !current {
			condStatus = metav1.ConditionFalse
			reason = kslipv1alpha1.ReasonRebindWaitingForIdle
		}
		return &kslipv1alpha1.AgentClaim{
			Namespace: "team",
			Name:      "core-builder-" + idx,
			Labels: map[string]string{
				kslipv1alpha1.LabelAgentSetName: "core",
				kslipv1alpha1.LabelClaimGroup:   "builder",
				kslipv1alpha1.LabelClaimIndex:   idx,
			},
			OwnerReferences: []metav1.OwnerReference{
				*metav1.NewControllerRef(set, kslipv1alpha1.GroupVersion.WithKind("AgentSet")),
			},
			Spec: set.Spec.Claims[0].Template.Spec,
			Status: kslipv1alpha1.AgentClaimStatus{
				Phase: kslipv1alpha1.AgentClaimBound,
				Conditions: []metav1.Condition{{
					Type:   kslipv1alpha1.AgentClaimConditionRevisionCurrent,
					Status: condStatus,
					Reason: reason,
				}},
			},
		}
	}

	kube := fake.NewClientBuilder().WithScheme(scheme).
		WithStatusSubresource(&kslipv1alpha1.AgentSet{}, &kslipv1alpha1.AgentClaim{}).
		WithObjects(set, makeClaim("0", true), makeClaim("1", false)).Build()

	r := &AgentSetReconciler{Client: kube, Recorder: events.NewFakeRecorder(8)}
	_, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(set)})
	g.Expect(err).NotTo(HaveOccurred())

	var got kslipv1alpha1.AgentSet
	g.Expect(kube.Get(t.Context(), client.ObjectKeyFromObject(set), &got)).To(Succeed())
	g.Expect(got.Status.Replicas).To(Equal(int32(2)))
	g.Expect(got.Status.BoundReplicas).To(Equal(int32(2)))
	g.Expect(got.Status.CurrentReplicas).To(Equal(int32(1)))
	g.Expect(got.Status.Claims).To(HaveLen(1))
	g.Expect(got.Status.Claims[0].Bound).To(Equal(int32(2)))
	g.Expect(got.Status.Claims[0].Current).To(Equal(int32(1)))
}

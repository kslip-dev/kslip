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
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/events"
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

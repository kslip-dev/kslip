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

package controller_test

import (
	"slices"
	"strings"
	"testing"

	. "github.com/onsi/gomega"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	kslipv1alpha1 "github.com/kslip-dev/kslip/api/v1alpha1"
)

// team is one test's namespace and AgentSet.
type team struct {
	*seat
	set *kslipv1alpha1.AgentSet
}

// newTeam creates a namespace for one test, and removes the test's set and
// claims when the test ends. The test control plane runs no garbage
// collector, so nothing else deletes a set's claims.
func newTeam(t *testing.T) *team {
	t.Helper()
	tm := &team{seat: newSeat(t)}
	t.Cleanup(func() {
		g := tm.g
		if tm.set != nil {
			g.Expect(client.IgnoreNotFound(kube.Delete(ctx, tm.set))).To(Succeed())
		}
		g.Expect(kube.DeleteAllOf(ctx, &kslipv1alpha1.AgentClaim{}, client.InNamespace(tm.namespace))).To(Succeed())
		g.Eventually(func(g Gomega) {
			g.Expect(tm.claims(g)).To(BeEmpty())
		}).Should(Succeed())
	})
	return tm
}

// group describes a group of claims for an Agent.
func group(name string, replicas int32, agent string) kslipv1alpha1.ClaimGroup {
	claims := kslipv1alpha1.ClaimGroup{Name: name, Replicas: &replicas}
	claims.Template.Spec.AgentRef.Name = agent
	return claims
}

// declare creates the test's AgentSet, named crew.
func (tm *team) declare(groups ...kslipv1alpha1.ClaimGroup) {
	tm.t.Helper()
	set := &kslipv1alpha1.AgentSet{}
	set.Namespace, set.Name = tm.namespace, "crew"
	set.Spec.Claims = groups
	tm.g.Expect(kube.Create(ctx, set)).To(Succeed())
	tm.set = set
}

// change applies a change to the set's spec.
func (tm *team) change(mutate func(spec *kslipv1alpha1.AgentSetSpec)) {
	tm.t.Helper()
	tm.g.Eventually(func(g Gomega) {
		g.Expect(kube.Get(ctx, client.ObjectKeyFromObject(tm.set), tm.set)).To(Succeed())
		mutate(&tm.set.Spec)
		g.Expect(kube.Update(ctx, tm.set)).To(Succeed())
	}).Should(Succeed())
}

// claims returns every claim in the test's namespace, by name.
func (tm *team) claims(g Gomega) map[string]kslipv1alpha1.AgentClaim {
	list := &kslipv1alpha1.AgentClaimList{}
	g.Expect(kube.List(ctx, list, client.InNamespace(tm.namespace))).To(Succeed())
	claims := map[string]kslipv1alpha1.AgentClaim{}
	for _, claim := range list.Items {
		claims[claim.Name] = claim
	}
	return claims
}

// settled waits until the set's claims are exactly the named ones, all bound,
// and the set reports itself ready. It returns the claims.
func (tm *team) settled(names ...string) map[string]kslipv1alpha1.AgentClaim {
	tm.t.Helper()
	var claims map[string]kslipv1alpha1.AgentClaim
	tm.g.Eventually(func(g Gomega) {
		claims = tm.claims(g)
		found := make([]string, 0, len(claims))
		for name, claim := range claims {
			found = append(found, name)
			g.Expect(claim.DeletionTimestamp).To(BeNil(), "%s is being deleted", name)
			g.Expect(claim.Status.Phase).To(Equal(kslipv1alpha1.AgentClaimBound), name)
		}
		g.Expect(found).To(ConsistOf(names))

		g.Expect(kube.Get(ctx, client.ObjectKeyFromObject(tm.set), tm.set)).To(Succeed())
		g.Expect(tm.set.Status.ObservedGeneration).To(Equal(tm.set.Generation))
		g.Expect(tm.set.Status.Replicas).To(BeEquivalentTo(len(names)))
		g.Expect(tm.set.Status.BoundReplicas).To(BeEquivalentTo(len(names)))
		ready := meta.FindStatusCondition(tm.set.Status.Conditions, kslipv1alpha1.AgentSetConditionReady)
		g.Expect(ready).NotTo(BeNil())
		g.Expect(ready.Status).To(Equal(metav1.ConditionTrue), ready.Message)
		g.Expect(ready.Reason).To(Equal(kslipv1alpha1.ReasonAllClaimsBound))
	}).Should(Succeed())
	return claims
}

// ready waits until the set's Ready condition holds the given status and
// reason.
func (tm *team) ready(status metav1.ConditionStatus, reason string) *metav1.Condition {
	tm.t.Helper()
	var ready *metav1.Condition
	tm.g.Eventually(func(g Gomega) {
		g.Expect(kube.Get(ctx, client.ObjectKeyFromObject(tm.set), tm.set)).To(Succeed())
		g.Expect(tm.set.Status.ObservedGeneration).To(Equal(tm.set.Generation))
		ready = meta.FindStatusCondition(tm.set.Status.Conditions, kslipv1alpha1.AgentSetConditionReady)
		g.Expect(ready).NotTo(BeNil())
		g.Expect(ready.Status).To(Equal(status), ready.Message)
		g.Expect(ready.Reason).To(Equal(reason), ready.Message)
	}).Should(Succeed())
	return ready
}

func TestSetCreatesItsClaims(t *testing.T) {
	tm := newTeam(t)
	tm.addAgent("planner", "rev-1")
	tm.addAgent("builder", "rev-1")
	tm.declare(group("planner", 1, "planner"), group("builder", 2, "builder"))

	claims := tm.settled("crew-planner-0", "crew-builder-0", "crew-builder-1")

	second := claims["crew-builder-1"]
	tm.g.Expect(second.Spec.AgentRef.Name).To(Equal("builder"))
	tm.g.Expect(second.Labels).To(Equal(map[string]string{
		kslipv1alpha1.LabelAgentSetName: "crew",
		kslipv1alpha1.LabelClaimGroup:   "builder",
		kslipv1alpha1.LabelClaimIndex:   "1",
	}))
	tm.g.Expect(second.OwnerReferences).To(HaveLen(1))
	owner := second.OwnerReferences[0]
	tm.g.Expect(owner.UID).To(Equal(tm.set.UID))
	tm.g.Expect(owner.Kind).To(Equal("AgentSet"))
	tm.g.Expect(owner.Controller).To(HaveValue(BeTrue()), "the set controls the claim")
	tm.g.Expect(owner.BlockOwnerDeletion).To(HaveValue(BeTrue()))
	tm.g.Expect(claims["crew-planner-0"].Spec.AgentRef.Name).To(Equal("planner"))

	tm.g.Expect(tm.set.Status.CurrentReplicas).To(BeEquivalentTo(3))
	tm.g.Expect(tm.set.Status.Claims).To(Equal([]kslipv1alpha1.ClaimGroupStatus{
		{Name: "planner", Replicas: 1, Bound: 1, Current: 1},
		{Name: "builder", Replicas: 2, Bound: 2, Current: 2},
	}))

	sessions := map[string]bool{}
	for _, claim := range claims {
		sessions[claim.Status.Session.ID] = true
	}
	tm.g.Expect(sessions).To(HaveLen(3), "each claim has a Session of its own")
}

func TestSetDefaultsAGroupToOneClaim(t *testing.T) {
	tm := newTeam(t)
	tm.addAgent("builder", "rev-1")
	claims := kslipv1alpha1.ClaimGroup{Name: "builder"}
	claims.Template.Spec.AgentRef.Name = "builder"
	tm.declare(claims)

	tm.settled("crew-builder-0")
	tm.g.Expect(tm.set.Spec.Claims[0].Replicas).To(HaveValue(BeEquivalentTo(1)))
}

func TestSetScales(t *testing.T) {
	tm := newTeam(t)
	tm.addAgent("builder", "rev-1")
	tm.declare(group("builder", 2, "builder"))
	before := tm.settled("crew-builder-0", "crew-builder-1")

	tm.change(func(spec *kslipv1alpha1.AgentSetSpec) { *spec.Claims[0].Replicas = 4 })
	grown := tm.settled("crew-builder-0", "crew-builder-1", "crew-builder-2", "crew-builder-3")
	tm.g.Expect(grown["crew-builder-0"].UID).To(Equal(before["crew-builder-0"].UID), "existing claims are kept")

	tm.change(func(spec *kslipv1alpha1.AgentSetSpec) { *spec.Claims[0].Replicas = 1 })
	shrunk := tm.settled("crew-builder-0")
	tm.g.Expect(shrunk["crew-builder-0"].UID).To(Equal(before["crew-builder-0"].UID), "the lowest indexes survive")
	tm.g.Expect(shrunk["crew-builder-0"].Status.Session.ID).To(Equal(before["crew-builder-0"].Status.Session.ID))

	live := kagentAPI.Live()
	for name, claim := range grown {
		if name != "crew-builder-0" {
			tm.g.Expect(live).NotTo(ContainElement(claim.Status.Session.ID), "the Session of %s is deleted", name)
		}
	}

	tm.change(func(spec *kslipv1alpha1.AgentSetSpec) { *spec.Claims[0].Replicas = 0 })
	tm.settled()
}

func TestSetAddsAndRemovesGroups(t *testing.T) {
	tm := newTeam(t)
	tm.addAgent("planner", "rev-1")
	tm.addAgent("builder", "rev-1")
	tm.declare(group("planner", 1, "planner"))
	tm.settled("crew-planner-0")

	tm.change(func(spec *kslipv1alpha1.AgentSetSpec) {
		spec.Claims = append(spec.Claims, group("builder", 1, "builder"))
	})
	tm.settled("crew-planner-0", "crew-builder-0")

	tm.change(func(spec *kslipv1alpha1.AgentSetSpec) {
		spec.Claims = slices.DeleteFunc(spec.Claims, func(claims kslipv1alpha1.ClaimGroup) bool {
			return claims.Name == "planner"
		})
	})
	tm.settled("crew-builder-0")
	tm.g.Expect(tm.set.Status.Claims).To(Equal([]kslipv1alpha1.ClaimGroupStatus{
		{Name: "builder", Replicas: 1, Bound: 1, Current: 1},
	}))
}

func TestSetAppliesTemplateChangesInPlace(t *testing.T) {
	tm := newTeam(t)
	tm.addAgent("builder", "rev-1")
	claims := group("builder", 1, "builder")
	claims.Template.Metadata.Labels = map[string]string{
		"team": "checkout", "tier": "one",
		// The set's own labels win over the template's.
		kslipv1alpha1.LabelClaimGroup: "other",
	}
	claims.Template.Metadata.Annotations = map[string]string{"note": "first"}
	tm.declare(claims)
	before := tm.settled("crew-builder-0")["crew-builder-0"]
	tm.g.Expect(before.Labels).To(HaveKeyWithValue("team", "checkout"))
	tm.g.Expect(before.Labels).To(HaveKeyWithValue(kslipv1alpha1.LabelClaimGroup, "builder"))
	tm.g.Expect(before.Annotations).To(HaveKeyWithValue("note", "first"))
	tm.g.Expect(before.Spec.RebindPolicy).To(Equal(kslipv1alpha1.RebindAlways))

	tm.change(func(spec *kslipv1alpha1.AgentSetSpec) {
		spec.Claims[0].Template.Metadata.Labels = map[string]string{"team": "payments"}
		spec.Claims[0].Template.Metadata.Annotations = nil
		spec.Claims[0].Template.Spec.RebindPolicy = kslipv1alpha1.RebindOnLoss
	})

	tm.g.Eventually(func(g Gomega) {
		after := tm.claims(g)["crew-builder-0"]
		g.Expect(after.Labels).To(Equal(map[string]string{
			"team":                          "payments",
			kslipv1alpha1.LabelAgentSetName: "crew",
			kslipv1alpha1.LabelClaimGroup:   "builder",
			kslipv1alpha1.LabelClaimIndex:   "0",
		}), "a label the template drops is removed from the claim")
		g.Expect(after.Annotations).NotTo(HaveKey("note"))
		g.Expect(after.Spec.RebindPolicy).To(Equal(kslipv1alpha1.RebindOnLoss))
		g.Expect(after.UID).To(Equal(before.UID), "the claim is changed in place")
		g.Expect(after.Status.Session).NotTo(BeNil())
		g.Expect(after.Status.Session.ID).To(Equal(before.Status.Session.ID), "the seat keeps its Session")
	}).Should(Succeed())
}

func TestSetReplacesClaimsWhenTheirAgentChanges(t *testing.T) {
	tm := newTeam(t)
	tm.addAgent("builder", "rev-1")
	tm.addAgent("senior", "rev-9")
	tm.declare(group("builder", 2, "builder"))
	before := tm.settled("crew-builder-0", "crew-builder-1")

	tm.change(func(spec *kslipv1alpha1.AgentSetSpec) { spec.Claims[0].Template.Spec.AgentRef.Name = "senior" })

	tm.g.Eventually(func(g Gomega) {
		for name, claim := range tm.claims(g) {
			g.Expect(claim.UID).NotTo(Equal(before[name].UID), "%s is replaced", name)
			g.Expect(claim.Spec.AgentRef.Name).To(Equal("senior"))
			g.Expect(claim.Status.Phase).To(Equal(kslipv1alpha1.AgentClaimBound))
			g.Expect(claim.Status.Session.Revision).To(Equal("rev-9"))
		}
	}).Should(Succeed())
	tm.settled("crew-builder-0", "crew-builder-1")

	live := kagentAPI.Live()
	for name, claim := range before {
		tm.g.Expect(live).NotTo(ContainElement(claim.Status.Session.ID), "the Session of the replaced %s is deleted", name)
	}
}

func TestSetCreatesADeletedClaimAgain(t *testing.T) {
	tm := newTeam(t)
	tm.addAgent("builder", "rev-1")
	tm.declare(group("builder", 1, "builder"))
	before := tm.settled("crew-builder-0")["crew-builder-0"]

	tm.g.Expect(kube.Delete(ctx, &before)).To(Succeed())

	tm.g.Eventually(func(g Gomega) {
		after, found := tm.claims(g)["crew-builder-0"]
		g.Expect(found).To(BeTrue())
		g.Expect(after.UID).NotTo(Equal(before.UID))
		g.Expect(after.Status.Phase).To(Equal(kslipv1alpha1.AgentClaimBound))
		g.Expect(after.Status.Session.ID).NotTo(Equal(before.Status.Session.ID), "the seat starts over with another Session")
	}).Should(Succeed())
	tm.g.Expect(kagentAPI.Live()).NotTo(ContainElement(before.Status.Session.ID))
}

func TestSetReportsUnboundClaims(t *testing.T) {
	tm := newTeam(t)
	tm.addAgent("builder", "rev-1")
	tm.declare(group("builder", 1, "builder"), group("reviewer", 2, "reviewer"))

	tm.g.Eventually(func(g Gomega) {
		g.Expect(kube.Get(ctx, client.ObjectKeyFromObject(tm.set), tm.set)).To(Succeed())
		g.Expect(tm.set.Status.Claims).To(Equal([]kslipv1alpha1.ClaimGroupStatus{
			{Name: "builder", Replicas: 1, Bound: 1, Current: 1},
			{Name: "reviewer", Replicas: 2, Bound: 0, Current: 0},
		}))
	}).Should(Succeed())
	ready := tm.ready(metav1.ConditionFalse, kslipv1alpha1.ReasonClaimsPending)
	tm.g.Expect(ready.Message).To(Equal("1 of 3 claims are bound"))

	tm.addAgent("reviewer", "rev-1")
	tm.settled("crew-builder-0", "crew-reviewer-0", "crew-reviewer-1")
}

func TestSetLeavesAClaimItDoesNotOwn(t *testing.T) {
	tm := newTeam(t)
	tm.addAgent("builder", "rev-1")
	foreign := &kslipv1alpha1.AgentClaim{}
	foreign.Namespace, foreign.Name = tm.namespace, "crew-builder-0"
	foreign.Spec.AgentRef.Name = "builder"
	foreign.Spec.RebindPolicy = kslipv1alpha1.RebindOnLoss
	tm.g.Expect(kube.Create(ctx, foreign)).To(Succeed())

	tm.declare(group("builder", 2, "builder"))

	ready := tm.ready(metav1.ConditionFalse, kslipv1alpha1.ReasonClaimNameTaken)
	tm.g.Expect(ready.Message).To(ContainSubstring("crew-builder-0"))
	tm.g.Consistently(func(g Gomega) {
		kept := &kslipv1alpha1.AgentClaim{}
		g.Expect(kube.Get(ctx, types.NamespacedName{Namespace: tm.namespace, Name: "crew-builder-0"}, kept)).To(Succeed())
		g.Expect(kept.UID).To(Equal(foreign.UID))
		g.Expect(kept.OwnerReferences).To(BeEmpty())
		g.Expect(kept.Labels).NotTo(HaveKey(kslipv1alpha1.LabelAgentSetName))
		g.Expect(kept.Spec.RebindPolicy).To(Equal(kslipv1alpha1.RebindOnLoss))
	}).Should(Succeed())
	tm.g.Expect(tm.claims(tm.g)).To(HaveKey("crew-builder-1"), "the set's other claims are created")
}

func TestSetSkipsApplyOnClaimReservationStatusChurn(t *testing.T) {
	tm := newTeam(t)
	tm.addAgent("builder", "rev-1")
	tm.declare(group("builder", 1, "builder"))
	claims := tm.settled("crew-builder-0")
	claim := claims["crew-builder-0"]
	generationBefore := claim.Generation

	claim.Status.ActiveAssignment = &kslipv1alpha1.SeatAssignment{
		Name: "work-1", UID: "work-1-uid", SessionID: claim.Status.Session.ID,
	}
	tm.g.Expect(kube.Status().Update(ctx, &claim)).To(Succeed())
	rvAfterStatus := claim.ResourceVersion

	tm.g.Consistently(func(g Gomega) {
		current := &kslipv1alpha1.AgentClaim{}
		g.Expect(kube.Get(ctx, client.ObjectKeyFromObject(&claim), current)).To(Succeed())
		g.Expect(current.Generation).To(Equal(generationBefore))
		g.Expect(current.ResourceVersion).To(Equal(rvAfterStatus))
	}).Should(Succeed())
}

func TestSetTracksCurrentReplicasAcrossRevisionRollout(t *testing.T) {
	tm := newTeam(t)
	builder := tm.addAgent("builder", "rev-1")
	cg := group("builder", 1, "builder")
	cg.Template.Spec.RebindPolicy = kslipv1alpha1.RebindOnLoss
	tm.declare(cg)
	tm.settled("crew-builder-0")
	tm.g.Expect(tm.set.Status.CurrentReplicas).To(BeEquivalentTo(1))

	tm.reviseAgent(builder, "rev-2")
	tm.g.Eventually(func(g Gomega) {
		g.Expect(kube.Get(ctx, client.ObjectKeyFromObject(tm.set), tm.set)).To(Succeed())
		g.Expect(tm.set.Status.BoundReplicas).To(BeEquivalentTo(1))
		g.Expect(tm.set.Status.CurrentReplicas).To(BeEquivalentTo(0))
		g.Expect(tm.set.Status.Claims).To(Equal([]kslipv1alpha1.ClaimGroupStatus{
			{Name: "builder", Replicas: 1, Bound: 1, Current: 0},
		}))
	}).Should(Succeed())
}

func TestSetValidation(t *testing.T) {
	tm := newTeam(t)
	valid := func() *kslipv1alpha1.AgentSet {
		set := &kslipv1alpha1.AgentSet{}
		set.Namespace, set.Name = tm.namespace, "valid"
		set.Spec.Claims = []kslipv1alpha1.ClaimGroup{group("builder", 1, "builder")}
		return set
	}
	tm.g.Expect(kube.Create(ctx, valid(), client.DryRunAll)).To(Succeed())

	for name, mutate := range map[string]func(*kslipv1alpha1.AgentSet){
		"no groups": func(set *kslipv1alpha1.AgentSet) { set.Spec.Claims = nil },
		"duplicate group names": func(set *kslipv1alpha1.AgentSet) {
			set.Spec.Claims = append(set.Spec.Claims, group("builder", 1, "builder"))
		},
		"group name that is not a DNS label": func(set *kslipv1alpha1.AgentSet) { set.Spec.Claims[0].Name = "Builder_1" },
		"negative replicas":                  func(set *kslipv1alpha1.AgentSet) { *set.Spec.Claims[0].Replicas = -1 },
		"too many replicas":                  func(set *kslipv1alpha1.AgentSet) { *set.Spec.Claims[0].Replicas = 1001 },
		"empty Agent name": func(set *kslipv1alpha1.AgentSet) {
			set.Spec.Claims[0].Template.Spec.AgentRef.Name = ""
		},
		"unknown rebind policy": func(set *kslipv1alpha1.AgentSet) {
			set.Spec.Claims[0].Template.Spec.RebindPolicy = "Never"
		},
		"name longer than a label value": func(set *kslipv1alpha1.AgentSet) { set.Name = strings.Repeat("a", 64) },
	} {
		t.Run(name, func(t *testing.T) {
			g := NewWithT(t)
			set := valid()
			mutate(set)
			err := kube.Create(ctx, set, client.DryRunAll)
			g.Expect(apierrors.IsInvalid(err)).To(BeTrue(), "%v", err)
		})
	}
}

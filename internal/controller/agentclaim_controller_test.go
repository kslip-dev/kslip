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
	"context"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	kagentv1alpha3 "github.com/kagent-dev/kagent/go/api/v1alpha3"
	. "github.com/onsi/gomega"
	"google.golang.org/grpc/codes"
	corev1 "k8s.io/api/core/v1"
	eventsv1 "k8s.io/api/events/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/util/yaml"
	"sigs.k8s.io/controller-runtime/pkg/client"

	kslipv1alpha1 "github.com/kslip-dev/kslip/api/v1alpha1"
	"github.com/kslip-dev/kslip/internal/kagent/fake"
	"github.com/kslip-dev/kslip/internal/testenv"
)

const (
	wait = 15 * time.Second
	poll = 20 * time.Millisecond
	// settle is how long a state is watched to confirm it does not change.
	settle = 500 * time.Millisecond
)

var ctx = context.Background()

// seat is one test's namespace, Agent and claim.
type seat struct {
	t         *testing.T
	g         Gomega
	namespace string
	agent     *kagentv1alpha3.Agent
	claim     *kslipv1alpha1.AgentClaim
}

// newSeat creates a namespace for one test and removes the test's claim when
// the test ends, so its periodic calls to kagent do not reach later tests.
func newSeat(t *testing.T) *seat {
	t.Helper()
	g := NewWithT(t)
	g.SetDefaultEventuallyTimeout(wait)
	g.SetDefaultEventuallyPollingInterval(poll)
	g.SetDefaultConsistentlyDuration(settle)
	g.SetDefaultConsistentlyPollingInterval(poll)

	namespace := &corev1.Namespace{}
	namespace.GenerateName = "seat-"
	g.Expect(kube.Create(ctx, namespace)).To(Succeed())
	s := &seat{t: t, g: g, namespace: namespace.Name}
	t.Cleanup(func() {
		if s.claim == nil {
			return
		}
		err := kube.Delete(ctx, s.claim)
		g.Expect(client.IgnoreNotFound(err)).To(Succeed())
		g.Eventually(func() bool {
			return apierrors.IsNotFound(kube.Get(ctx, client.ObjectKeyFromObject(s.claim), &kslipv1alpha1.AgentClaim{}))
		}).Should(BeTrue(), "claim is removed")
	})
	return s
}

// withAgent creates an Agent named builder. An empty revision leaves it with
// no successful revision.
func (s *seat) withAgent(revision string) *seat {
	s.t.Helper()
	s.agent = s.addAgent("builder", revision)
	return s
}

// addAgent creates an Agent in the test's namespace. An empty revision leaves
// it with no successful revision.
func (s *seat) addAgent(name, revision string) *kagentv1alpha3.Agent {
	s.t.Helper()
	agent := &kagentv1alpha3.Agent{}
	agent.Namespace, agent.Name = s.namespace, name
	agent.Spec.Template.Ref = &corev1.LocalObjectReference{Name: name}
	agent.Spec.HarnessRef = corev1.LocalObjectReference{Name: "default"}
	s.g.Expect(kube.Create(ctx, agent)).To(Succeed())
	s.reviseAgent(agent, revision)
	return agent
}

// setRevision records a successful revision on the Agent named builder.
func (s *seat) setRevision(revision string) {
	s.t.Helper()
	s.reviseAgent(s.agent, revision)
}

// reviseAgent records a successful revision on an Agent, as kagent does once
// it has compiled one.
func (s *seat) reviseAgent(agent *kagentv1alpha3.Agent, revision string) {
	s.t.Helper()
	kagentAPI.SetAgent(client.ObjectKeyFromObject(agent), string(agent.UID), revision)
	if revision == "" {
		return
	}
	s.g.Expect(kube.Get(ctx, client.ObjectKeyFromObject(agent), agent)).To(Succeed())
	agent.Status.LatestSuccessfulRevision = revision
	s.g.Expect(kube.Status().Update(ctx, agent)).To(Succeed())
}

// withClaim creates a claim named seat for the Agent named builder.
func (s *seat) withClaim(policy kslipv1alpha1.RebindPolicy) *seat {
	s.t.Helper()
	claim := &kslipv1alpha1.AgentClaim{}
	claim.Namespace, claim.Name = s.namespace, "seat"
	claim.Spec.AgentRef.Name = "builder"
	claim.Spec.RebindPolicy = policy
	s.g.Expect(kube.Create(ctx, claim)).To(Succeed())
	s.claim = claim
	return s
}

// read returns the claim as stored.
func (s *seat) read(g Gomega) *kslipv1alpha1.AgentClaim {
	claim := &kslipv1alpha1.AgentClaim{}
	g.Expect(kube.Get(ctx, client.ObjectKeyFromObject(s.claim), claim)).To(Succeed())
	return claim
}

// bound waits until the claim is bound and returns its Session ID.
func (s *seat) bound() string {
	s.t.Helper()
	var id string
	s.g.Eventually(func(g Gomega) {
		claim := s.read(g)
		g.Expect(claim.Status.Phase).To(Equal(kslipv1alpha1.AgentClaimBound))
		g.Expect(claim.Status.Session).NotTo(BeNil())
		id = claim.Status.Session.ID
	}).Should(Succeed())
	return id
}

// boundToAnother waits until the claim is bound to a Session other than the
// given one and returns its ID.
func (s *seat) boundToAnother(previous string) string {
	s.t.Helper()
	var id string
	s.g.Eventually(func(g Gomega) {
		claim := s.read(g)
		g.Expect(claim.Status.Phase).To(Equal(kslipv1alpha1.AgentClaimBound))
		g.Expect(claim.Status.Session).NotTo(BeNil())
		g.Expect(claim.Status.Session.ID).NotTo(Equal(previous))
		id = claim.Status.Session.ID
	}).Should(Succeed())
	return id
}

// condition waits until a condition holds the given status and reason.
func (s *seat) condition(conditionType string, status metav1.ConditionStatus, reason string) {
	s.t.Helper()
	s.g.Eventually(func(g Gomega) {
		found := meta.FindStatusCondition(s.read(g).Status.Conditions, conditionType)
		g.Expect(found).NotTo(BeNil())
		g.Expect(found.Status).To(Equal(status), found.Message)
		g.Expect(found.Reason).To(Equal(reason), found.Message)
	}).Should(Succeed())
}

// event waits until an event with the given reason is published for the claim.
func (s *seat) event(reason string) {
	s.t.Helper()
	s.g.Eventually(func(g Gomega) {
		list := &eventsv1.EventList{}
		g.Expect(kube.List(ctx, list, client.InNamespace(s.namespace))).To(Succeed())
		var reasons []string
		for _, published := range list.Items {
			if published.Regarding.Name == s.claim.Name {
				reasons = append(reasons, published.Reason)
			}
		}
		g.Expect(reasons).To(ContainElement(reason))
	}).Should(Succeed())
}

// calls returns the calls the kagent API received for a method and subject.
func calls(method, subject string) []fake.Call {
	var matching []fake.Call
	for _, call := range kagentAPI.Calls() {
		if call.Method == method && call.Subject == subject {
			matching = append(matching, call)
		}
	}
	return matching
}

func TestClaimBindsToASession(t *testing.T) {
	s := newSeat(t).withAgent("rev-1").withClaim("")
	id := s.bound()

	claim := s.read(s.g)
	s.g.Expect(claim.Spec.RebindPolicy).To(Equal(kslipv1alpha1.RebindAlways), "the policy defaults to Always")
	s.g.Expect(claim.Finalizers).To(ContainElement(kslipv1alpha1.AgentClaimFinalizer))
	s.g.Expect(claim.Status.Bindings).To(BeEquivalentTo(1))
	s.g.Expect(claim.Status.ObservedGeneration).To(Equal(claim.Generation))
	s.g.Expect(claim.Status.Session).To(Equal(&kslipv1alpha1.BoundSession{
		ID: id, Revision: "rev-1", AgentUID: string(s.agent.UID),
	}))
	s.condition(kslipv1alpha1.AgentClaimConditionBound, metav1.ConditionTrue, kslipv1alpha1.ReasonSessionReady)
	s.condition(kslipv1alpha1.AgentClaimConditionRevisionCurrent, metav1.ConditionTrue, kslipv1alpha1.ReasonRevisionCurrent)
	s.event("Bound")

	s.g.Expect(kagentAPI.Live()).To(ContainElement(id))
	created := calls("CreateSession", fmt.Sprintf("%s-1", claim.UID))
	s.g.Expect(created).NotTo(BeEmpty())
	s.g.Expect(created[0].Authorization).To(Equal("Bearer "+kagentToken), "the token file is presented as a bearer token")
	s.g.Expect(created[0].UserID).To(Equal(kagentUser))
}

func TestClaimWaitsForItsAgent(t *testing.T) {
	s := newSeat(t).withClaim("")
	s.condition(kslipv1alpha1.AgentClaimConditionBound, metav1.ConditionFalse, kslipv1alpha1.ReasonAgentNotFound)
	s.g.Expect(s.read(s.g).Status.Phase).To(Equal(kslipv1alpha1.AgentClaimPending))
	s.g.Expect(s.read(s.g).Status.Bindings).To(BeZero(), "nothing is requested before the Agent exists")

	s.withAgent("")
	s.condition(kslipv1alpha1.AgentClaimConditionBound, metav1.ConditionFalse, kslipv1alpha1.ReasonAgentNotReady)
	s.g.Expect(s.read(s.g).Status.Bindings).To(BeZero(), "nothing is requested before the Agent has a revision")

	s.setRevision("rev-1")
	s.bound()
}

func TestClaimFollowsAnUnfinishedCreation(t *testing.T) {
	kagentAPI.SetCreateSteps(3)
	t.Cleanup(func() { kagentAPI.SetCreateSteps(0) })
	s := newSeat(t).withAgent("rev-1").withClaim("")

	id := s.bound()
	claim := s.read(s.g)
	s.g.Expect(len(calls("CreateSession", fmt.Sprintf("%s-1", claim.UID)))).To(BeNumerically(">=", 4),
		"the request is repeated until the Session is ready")
	s.g.Expect(kagentAPI.Live()).To(ConsistOf(id), "repeating the request creates no second Session")
	s.g.Expect(claim.Status.Bindings).To(BeEquivalentTo(1))
}

func TestClaimRepeatsARequestWhoseResponseWasLost(t *testing.T) {
	kagentAPI.LoseNextResponses(codes.Unavailable)
	s := newSeat(t).withAgent("rev-1").withClaim("")

	id := s.bound()
	claim := s.read(s.g)
	s.g.Expect(kagentAPI.Live()).To(ConsistOf(id), "the Session created before the response was lost is the one bound")
	s.g.Expect(claim.Status.Bindings).To(BeEquivalentTo(1))
	s.event(kslipv1alpha1.ReasonKagentUnavailable)
}

func TestClaimMovesPastASpentRequest(t *testing.T) {
	s := newSeat(t).withAgent("").withClaim("")
	s.condition(kslipv1alpha1.AgentClaimConditionBound, metav1.ConditionFalse, kslipv1alpha1.ReasonAgentNotReady)

	// The claim's first request number belongs to a Session that is deleted,
	// as it does when the Session was created and deleted without ever being
	// recorded.
	kagentAPI.Reserve(fmt.Sprintf("%s-1", s.claim.UID))
	s.setRevision("rev-1")

	s.bound()
	s.g.Expect(s.read(s.g).Status.Bindings).To(BeEquivalentTo(2))
}

func TestClaimReplacesALostSession(t *testing.T) {
	s := newSeat(t).withAgent("rev-1").withClaim("")
	first := s.bound()

	kagentAPI.Expire(first)
	second := s.boundToAnother(first)

	claim := s.read(s.g)
	s.g.Expect(claim.Status.Bindings).To(BeEquivalentTo(2))
	s.g.Expect(calls("CreateSession", fmt.Sprintf("%s-2", claim.UID))).NotTo(BeEmpty())
	s.g.Expect(kagentAPI.Live()).To(ConsistOf(second))
	s.event("Rebinding")
}

func TestClaimRecoversACrashedSession(t *testing.T) {
	s := newSeat(t).withAgent("rev-1").withClaim("")
	id := s.bound()

	kagentAPI.Crash(id, true)
	s.g.Eventually(func() []fake.Call { return calls("RevertSession", id) }).ShouldNot(BeEmpty())
	s.event("SessionRecovered")

	s.g.Consistently(func(g Gomega) {
		claim := s.read(g)
		g.Expect(claim.Status.Phase).To(Equal(kslipv1alpha1.AgentClaimBound))
		g.Expect(claim.Status.Session.ID).To(Equal(id), "a recovered Session stays bound")
		g.Expect(claim.Status.Bindings).To(BeEquivalentTo(1))
	}).Should(Succeed())
}

func TestClaimReplacesASessionBeyondRecovery(t *testing.T) {
	s := newSeat(t).withAgent("rev-1").withClaim("")
	first := s.bound()

	kagentAPI.Crash(first, false)
	second := s.boundToAnother(first)

	s.g.Expect(kagentAPI.Live()).To(ConsistOf(second), "the unrecoverable Session is deleted")
	deleted := calls("DeleteSession", first)
	s.g.Expect(deleted).NotTo(BeEmpty())
	s.g.Expect(deleted[0].Force).To(BeTrue())
}

func TestClaimReplacesAFailedSession(t *testing.T) {
	s := newSeat(t).withAgent("rev-1").withClaim("")
	first := s.bound()

	kagentAPI.Fail(first)
	second := s.boundToAnother(first)
	s.g.Expect(kagentAPI.Live()).To(ConsistOf(second))
}

func TestClaimFollowsTheAgentToANewRevision(t *testing.T) {
	s := newSeat(t).withAgent("rev-1").withClaim(kslipv1alpha1.RebindAlways)
	first := s.bound()

	s.setRevision("rev-2")
	second := s.boundToAnother(first)

	claim := s.read(s.g)
	s.g.Expect(claim.Status.Session.Revision).To(Equal("rev-2"))
	s.g.Expect(kagentAPI.Live()).To(ConsistOf(second))
	deleted := calls("DeleteSession", first)
	s.g.Expect(deleted).NotTo(BeEmpty())
	s.g.Expect(deleted[0].Force).To(BeFalse(), "a Session replaced for a revision change is not interrupted")
	s.condition(kslipv1alpha1.AgentClaimConditionRevisionCurrent, metav1.ConditionTrue, kslipv1alpha1.ReasonRevisionCurrent)

	s.g.Consistently(func(g Gomega) {
		g.Expect(s.read(g).Status.Bindings).To(BeEquivalentTo(2), "the claim rebinds once per revision")
	}).Should(Succeed())
}

func TestClaimWaitsForAnActiveTurnBeforeChangingRevision(t *testing.T) {
	s := newSeat(t).withAgent("rev-1").withClaim(kslipv1alpha1.RebindAlways)
	first := s.bound()

	kagentAPI.SetBusy(first, true)
	s.setRevision("rev-2")
	s.condition(kslipv1alpha1.AgentClaimConditionRevisionCurrent, metav1.ConditionFalse, kslipv1alpha1.ReasonRebindWaitingForIdle)
	s.g.Consistently(func(g Gomega) {
		claim := s.read(g)
		g.Expect(claim.Status.Phase).To(Equal(kslipv1alpha1.AgentClaimBound), "the claim stays usable while its turn runs")
		g.Expect(claim.Status.Session.ID).To(Equal(first))
	}).Should(Succeed())

	kagentAPI.SetBusy(first, false)
	second := s.boundToAnother(first)
	s.g.Expect(s.read(s.g).Status.Session.Revision).To(Equal("rev-2"))
	s.g.Expect(kagentAPI.Live()).To(ConsistOf(second))
}

func TestClaimStaysOnItsRevisionWhenPolicyIsOnLoss(t *testing.T) {
	s := newSeat(t).withAgent("rev-1").withClaim(kslipv1alpha1.RebindOnLoss)
	first := s.bound()

	s.setRevision("rev-2")
	s.condition(kslipv1alpha1.AgentClaimConditionRevisionCurrent, metav1.ConditionFalse, kslipv1alpha1.ReasonRevisionPinned)
	s.g.Consistently(func(g Gomega) {
		claim := s.read(g)
		g.Expect(claim.Status.Phase).To(Equal(kslipv1alpha1.AgentClaimBound))
		g.Expect(claim.Status.Session.ID).To(Equal(first))
		g.Expect(claim.Status.Session.Revision).To(Equal("rev-1"))
	}).Should(Succeed())
	s.g.Expect(calls("DeleteSession", first)).To(BeEmpty())

	kagentAPI.Expire(first)
	second := s.boundToAnother(first)
	s.g.Expect(s.read(s.g).Status.Session.Revision).To(Equal("rev-2"), "a lost Session is replaced at the latest revision")
	s.g.Expect(kagentAPI.Live()).To(ConsistOf(second))
}

func TestClaimReplacesTheSessionOfARecreatedAgent(t *testing.T) {
	s := newSeat(t).withAgent("rev-1").withClaim("")
	first := s.bound()

	s.g.Expect(kube.Delete(ctx, s.agent)).To(Succeed())
	s.condition(kslipv1alpha1.AgentClaimConditionBound, metav1.ConditionFalse, kslipv1alpha1.ReasonAgentNotFound)
	s.g.Expect(s.read(s.g).Status.Phase).To(Equal(kslipv1alpha1.AgentClaimPending))

	s.withAgent("rev-1")
	second := s.boundToAnother(first)
	s.g.Expect(s.read(s.g).Status.Session.AgentUID).To(Equal(string(s.agent.UID)))
	s.g.Expect(kagentAPI.Live()).To(ConsistOf(second))
}

func TestClaimReportsDeniedAccess(t *testing.T) {
	kagentAPI.FailNext(codes.PermissionDenied)
	s := newSeat(t).withAgent("rev-1").withClaim("")

	s.event(kslipv1alpha1.ReasonKagentAccessDenied)
	s.bound()
}

func TestDeletingAClaimDeletesItsSession(t *testing.T) {
	s := newSeat(t).withAgent("rev-1").withClaim("")
	id := s.bound()
	kagentAPI.SetBusy(id, true)

	s.g.Expect(kube.Delete(ctx, s.claim)).To(Succeed())
	s.g.Eventually(func() bool {
		return apierrors.IsNotFound(kube.Get(ctx, client.ObjectKeyFromObject(s.claim), &kslipv1alpha1.AgentClaim{}))
	}).Should(BeTrue())

	s.g.Expect(kagentAPI.Live()).To(BeEmpty())
	deleted := calls("DeleteSession", id)
	s.g.Expect(deleted).NotTo(BeEmpty())
	s.g.Expect(deleted[0].Force).To(BeTrue(), "deleting a claim ends its Session's active turn")
}

func TestDeletingAClaimWaitsForKagent(t *testing.T) {
	s := newSeat(t).withAgent("rev-1").withClaim("")
	id := s.bound()

	kagentAPI.FailNext(codes.Unavailable)
	s.g.Expect(kube.Delete(ctx, s.claim)).To(Succeed())
	s.g.Eventually(func() bool {
		return apierrors.IsNotFound(kube.Get(ctx, client.ObjectKeyFromObject(s.claim), &kslipv1alpha1.AgentClaim{}))
	}).Should(BeTrue())
	s.g.Expect(kagentAPI.Live()).NotTo(ContainElement(id), "the claim is held until its Session is deleted")
}

func TestDeletingAnUnboundClaimNeedsNoSession(t *testing.T) {
	s := newSeat(t).withClaim("")
	s.condition(kslipv1alpha1.AgentClaimConditionBound, metav1.ConditionFalse, kslipv1alpha1.ReasonAgentNotFound)

	s.g.Expect(kube.Delete(ctx, s.claim)).To(Succeed())
	s.g.Eventually(func() bool {
		return apierrors.IsNotFound(kube.Get(ctx, client.ObjectKeyFromObject(s.claim), &kslipv1alpha1.AgentClaim{}))
	}).Should(BeTrue())
}

func TestAgentRefIsImmutable(t *testing.T) {
	s := newSeat(t).withAgent("rev-1").withClaim("")
	s.bound()

	claim := s.read(s.g)
	claim.Spec.AgentRef.Name = "another"
	err := kube.Update(ctx, claim)
	s.g.Expect(apierrors.IsInvalid(err)).To(BeTrue(), "%v", err)
	s.g.Expect(err.Error()).To(ContainSubstring("agentRef is immutable"))
}

func TestResetSessionIDReplacesSession(t *testing.T) {
	s := newSeat(t).withAgent("rev-1").withClaim("")
	first := s.bound()

	claim := s.read(s.g)
	claim.Spec.ResetPolicy = kslipv1alpha1.ResetOnFailure
	s.g.Expect(kube.Update(ctx, claim)).To(Succeed())

	s.g.Eventually(func() error {
		current := s.read(s.g)
		current.Status.ResetSessionID = first
		return kube.Status().Update(ctx, current)
	}).Should(Succeed())

	second := s.boundToAnother(first)
	s.g.Expect(second).NotTo(Equal(first))
	current := s.read(s.g)
	s.g.Expect(current.Status.ResetSessionID).To(BeEmpty())
	s.g.Expect(current.Status.Bindings).To(Equal(int64(2)))
	s.g.Expect(calls("DeleteSession", first)).NotTo(BeEmpty())
}

func TestClaimValidation(t *testing.T) {
	s := newSeat(t)
	for name, mutate := range map[string]func(*kslipv1alpha1.AgentClaim){
		"empty Agent name":      func(claim *kslipv1alpha1.AgentClaim) { claim.Spec.AgentRef.Name = "" },
		"unknown rebind policy": func(claim *kslipv1alpha1.AgentClaim) { claim.Spec.RebindPolicy = "Never" },
		"unknown reset policy":  func(claim *kslipv1alpha1.AgentClaim) { claim.Spec.ResetPolicy = "Always" },
	} {
		t.Run(name, func(t *testing.T) {
			g := NewWithT(t)
			claim := &kslipv1alpha1.AgentClaim{}
			claim.Namespace, claim.GenerateName = s.namespace, "invalid-"
			claim.Spec.AgentRef.Name = "builder"
			mutate(claim)
			err := kube.Create(ctx, claim, client.DryRunAll)
			g.Expect(apierrors.IsInvalid(err)).To(BeTrue(), "%v", err)
		})
	}
}

func TestSamplesAreAccepted(t *testing.T) {
	s := newSeat(t)
	samples, err := filepath.Glob(filepath.Join(testenv.Root(), "config", "samples", "*.yaml"))
	s.g.Expect(err).NotTo(HaveOccurred())
	s.g.Expect(samples).NotTo(BeEmpty())
	for _, path := range samples {
		t.Run(filepath.Base(path), func(t *testing.T) {
			g := NewWithT(t)
			file, err := os.Open(path)
			g.Expect(err).NotTo(HaveOccurred())
			defer func() { g.Expect(file.Close()).To(Succeed()) }()

			decoder := yaml.NewYAMLOrJSONDecoder(file, 4096)
			count := 0
			for {
				object := &unstructured.Unstructured{}
				if err := decoder.Decode(object); err != nil {
					break
				}
				if len(object.Object) == 0 {
					continue
				}
				count++
				gvk := object.GroupVersionKind()
				mapping, mapErr := kube.RESTMapper().RESTMapping(gvk.GroupKind(), gvk.Version)
				if mapErr == nil && mapping.Scope.Name() == meta.RESTScopeNameNamespace {
					object.SetNamespace(s.namespace)
				}
				g.Expect(kube.Create(ctx, object, client.DryRunAll)).To(Succeed(), "%s %s", object.GetKind(), object.GetName())
			}
			g.Expect(count).To(BeNumerically(">", 0))
		})
	}
}

func TestAgentClaimReplacesCreatingSessionWhenAgentIsRecreated(t *testing.T) {
	s := newSeat(t).withAgent("rev-1")
	kagentAPI.SetCreateSteps(2)
	t.Cleanup(func() { kagentAPI.SetCreateSteps(1) })

	s.withClaim(kslipv1alpha1.RebindAlways)
	var firstSessionID string
	s.g.Eventually(func(g Gomega) {
		g.Expect(kube.Get(ctx, client.ObjectKeyFromObject(s.claim), s.claim)).To(Succeed())
		g.Expect(s.claim.Status.Session).NotTo(BeNil())
		g.Expect(s.claim.Status.Phase).To(Equal(kslipv1alpha1.AgentClaimPending))
		firstSessionID = s.claim.Status.Session.ID
	}).Should(Succeed())

	// Delete and recreate the Agent while its Session is still Creating.
	s.g.Expect(kube.Delete(ctx, s.agent)).To(Succeed())
	s.g.Eventually(func(g Gomega) {
		g.Expect(apierrors.IsNotFound(kube.Get(ctx, client.ObjectKeyFromObject(s.agent), &kagentv1alpha3.Agent{}))).To(BeTrue())
	}).Should(Succeed())

	kagentAPI.SetCreateSteps(1)
	recreated := s.addAgent("builder", "rev-1")

	s.g.Eventually(func(g Gomega) {
		g.Expect(kube.Get(ctx, client.ObjectKeyFromObject(s.claim), s.claim)).To(Succeed())
		g.Expect(s.claim.Status.Phase).To(Equal(kslipv1alpha1.AgentClaimBound))
		g.Expect(s.claim.Status.Session).NotTo(BeNil())
		g.Expect(s.claim.Status.Session.AgentUID).To(Equal(string(recreated.UID)))
		g.Expect(s.claim.Status.Session.ID).NotTo(Equal(firstSessionID))
	}).Should(Succeed())
}

//go:build e2e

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

package e2e

import (
	"context"
	"testing"
	"time"

	"github.com/a2aproject/a2a-go/v2/a2a"
	. "github.com/onsi/gomega"
	"sigs.k8s.io/controller-runtime/pkg/client"

	slipwayv1alpha1 "github.com/tflynn3/slipway/api/v1alpha1"
)

const (
	firstDispatchQuestion  = "What is 4+4?"
	secondDispatchQuestion = "What is 5+5?"
)

func TestDispatch(t *testing.T) {
	g := newGomega(t)
	agent, revision := newAgent(t, g)
	revision("")
	claim := newClaim(t, g, agent)
	g.Eventually(func(g Gomega) {
		g.Expect(kube.Get(ctx, client.ObjectKeyFromObject(claim), claim)).To(Succeed())
		g.Expect(claim.Status.Phase).To(Equal(slipwayv1alpha1.AgentClaimBound), "conditions: %+v", claim.Status.Conditions)
		g.Expect(claim.Status.Session).NotTo(BeNil())
	}).Should(Succeed())
	sessionID := claim.Status.Session.ID
	assign := func(question string) *slipwayv1alpha1.Assignment {
		assignment := &slipwayv1alpha1.Assignment{
			Namespace: claim.Namespace, GenerateName: "slipway-e2e-assignment-",
			Spec: slipwayv1alpha1.AssignmentSpec{ClaimName: claim.Name, Text: question},
		}
		createChangeObject(t, g, assignment)
		return assignment
	}
	listTasks := func() []*a2a.Task {
		request, cancel := context.WithTimeout(ctx, 10*time.Second)
		defer cancel()
		session, err := gateway.A2A.ForSession(request, sessionID)
		g.Expect(err).NotTo(HaveOccurred())
		tasks, err := session.ListTasks(request, &a2a.ListTasksRequest{ContextID: sessionID})
		g.Expect(err).NotTo(HaveOccurred())
		return tasks.Tasks
	}
	result := func(assignment *slipwayv1alpha1.Assignment, answer string) slipwayv1alpha1.AssignmentStatus {
		key := client.ObjectKeyFromObject(assignment)
		g.Eventually(func(g Gomega) {
			g.Expect(kube.Get(ctx, key, assignment)).To(Succeed())
			g.Expect(assignment.Status.Phase).To(Equal(slipwayv1alpha1.AssignmentSucceeded), "%+v, model: %s", assignment.Status, served.log())
		}).WithTimeout(3 * time.Minute).Should(Succeed())
		g.Expect(assignment.Status.SessionID).To(Equal(sessionID))
		g.Expect(assignment.Status.Text).To(ContainSubstring(answer))
		return assignment.Status
	}

	t.Log("The second assignment reaches the seat while the first task is running.")
	arrived, release := served.pauseAnswer(firstDispatchQuestion)
	t.Cleanup(release)
	first := assign(firstDispatchQuestion)
	g.Eventually(arrived).WithTimeout(5 * time.Minute).Should(BeClosed())
	second := assign(secondDispatchQuestion)
	g.Eventually(func(g Gomega) {
		g.Expect(kube.Get(ctx, client.ObjectKeyFromObject(second), second)).To(Succeed())
		g.Expect(second.Status.Phase).To(Equal(slipwayv1alpha1.AssignmentPending))
	}).WithTimeout(20 * time.Second).Should(Succeed())

	running := listTasks()
	g.Expect(running).To(HaveLen(1), "the second assignment waits in the seat's inbox")
	g.Expect(running[0].Status.State).To(BeElementOf(a2a.TaskStateSubmitted, a2a.TaskStateWorking))
	firstTaskID := string(running[0].ID)

	t.Log("A canceled queued assignment never reaches kagent.")
	canceled := assign("What is 6+6?")
	g.Eventually(func(g Gomega) {
		g.Expect(kube.Get(ctx, client.ObjectKeyFromObject(canceled), canceled)).To(Succeed())
		canceled.Spec.Cancel = true
		g.Expect(kube.Update(ctx, canceled)).To(Succeed())
	}).Should(Succeed())
	g.Eventually(func(g Gomega) {
		g.Expect(kube.Get(ctx, client.ObjectKeyFromObject(canceled), canceled)).To(Succeed())
		g.Expect(canceled.Status.Phase).To(Equal(slipwayv1alpha1.AssignmentCanceled))
		g.Expect(canceled.Status.TaskID).To(BeEmpty())
	}).Should(Succeed())

	t.Log("Both assignments return their own results, in the same Session.")
	release()
	firstResult := result(first, "The answer is 8.")
	secondResult := result(second, "The answer is 10.")
	g.Expect(firstResult.TaskID).To(Equal(firstTaskID))
	g.Expect(secondResult.TaskID).NotTo(Equal(firstTaskID))
	g.Expect(listTasks()).To(ConsistOf(
		HaveField("ID", a2a.TaskID(firstResult.TaskID)),
		HaveField("ID", a2a.TaskID(secondResult.TaskID)),
	))
}

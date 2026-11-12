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
	enumspb "go.temporal.io/api/enums/v1"
	historypb "go.temporal.io/api/history/v1"
	temporalclient "go.temporal.io/sdk/client"
	"sigs.k8s.io/controller-runtime/pkg/client"

	slipwayv1alpha1 "github.com/tflynn3/slipway/api/v1alpha1"
	"github.com/tflynn3/slipway/internal/kagent"
	"github.com/tflynn3/slipway/internal/seat"
)

const (
	firstDispatchQuestion  = "What is 4+4?"
	secondDispatchQuestion = "What is 5+5?"
)

func TestDispatch(t *testing.T) {
	g := newGomega(t)
	address, stopForward, err := forwardPort(slipwayNamespace, "service/temporal", 7233)
	g.Expect(err).NotTo(HaveOccurred())
	t.Cleanup(stopForward)
	temporal, err := temporalclient.Dial(temporalclient.Options{HostPort: address, Namespace: "default"})
	g.Expect(err).NotTo(HaveOccurred())
	t.Cleanup(temporal.Close)

	agent, revision := newAgent(t, g)
	revision("")
	claim := newClaim(t, g, agent)
	g.Eventually(func(g Gomega) {
		g.Expect(kube.Get(ctx, client.ObjectKeyFromObject(claim), claim)).To(Succeed())
		g.Expect(claim.Status.Phase).To(Equal(slipwayv1alpha1.AgentClaimBound), "conditions: %+v", claim.Status.Conditions)
		g.Expect(claim.Status.Session).NotTo(BeNil())
	}).Should(Succeed())
	sessionID := claim.Status.Session.ID
	target := seat.Seat{Namespace: claim.Namespace, Claim: claim.Name}

	assign := func(question string) temporalclient.WorkflowRun {
		request, cancel := call()
		defer cancel()
		run, err := temporal.ExecuteWorkflow(request, temporalclient.StartWorkflowOptions{
			TaskQueue: seat.TaskQueue, WorkflowExecutionTimeout: 10 * time.Minute,
		}, seat.AssignWorkflowName, seat.AssignInput{Seat: target, Text: question})
		g.Expect(err).NotTo(HaveOccurred())
		return run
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
	result := func(run temporalclient.WorkflowRun, answer string) seat.Outcome {
		request, cancel := context.WithTimeout(ctx, 3*time.Minute)
		defer cancel()
		var outcome seat.Outcome
		g.Expect(run.Get(request, &outcome)).To(Succeed(), "workflow %s: %s", run.GetID(), served.log())
		g.Expect(outcome.Failure).To(BeEmpty())
		g.Expect(outcome.SessionID).To(Equal(sessionID))
		g.Expect(outcome.State).To(Equal(kagent.TaskCompleted))
		g.Expect(outcome.Text).To(ContainSubstring(answer))
		return outcome
	}

	t.Log("The second assignment reaches the seat while the first task is running.")
	arrived, release := served.pauseAnswer(firstDispatchQuestion)
	t.Cleanup(release)
	first := assign(firstDispatchQuestion)
	g.Eventually(arrived).WithTimeout(5 * time.Minute).Should(BeClosed())
	second := assign(secondDispatchQuestion)
	g.Eventually(func() (bool, error) {
		request, cancel := context.WithTimeout(ctx, 5*time.Second)
		defer cancel()
		// The assignment's delivery activity completes after it signals the
		// seat's inbox.
		return historyContains(request, temporal, second.GetID(), second.GetRunID(), func(event *historypb.HistoryEvent) bool {
			return event.GetEventType() == enumspb.EVENT_TYPE_ACTIVITY_TASK_COMPLETED
		})
	}).WithTimeout(20 * time.Second).WithPolling(200 * time.Millisecond).Should(BeTrue())

	running := listTasks()
	g.Expect(running).To(HaveLen(1), "the second assignment waits in the seat's inbox")
	g.Expect(running[0].Status.State).To(BeElementOf(a2a.TaskStateSubmitted, a2a.TaskStateWorking))
	firstTaskID := string(running[0].ID)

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

	t.Log("A notice from kagent reaches the worker through its callback Service.")
	g.Eventually(func() (bool, error) {
		request, cancel := context.WithTimeout(ctx, 5*time.Second)
		defer cancel()
		return historyContains(request, temporal, target.WorkflowID(), "", func(event *historypb.HistoryEvent) bool {
			return event.GetWorkflowExecutionSignaledEventAttributes().GetSignalName() == "task-updated"
		})
	}).WithTimeout(30 * time.Second).Should(BeTrue())
}

func historyContains(ctx context.Context, temporal temporalclient.Client, workflowID, runID string,
	matches func(*historypb.HistoryEvent) bool,
) (bool, error) {
	history := temporal.GetWorkflowHistory(ctx, workflowID, runID, false, enumspb.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
	for history.HasNext() {
		event, err := history.Next()
		if err != nil {
			return false, err
		}
		if matches(event) {
			return true, nil
		}
	}
	return false, nil
}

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
	"errors"
	"testing"
	"time"

	. "github.com/onsi/gomega"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"

	"github.com/tflynn3/slipway/internal/kagent"
)

// planner is a second seat the tests send work to.
var planner = Seat{Namespace: "team-a", Claim: "checkout-planner-0"}

// requester returns a Temporal test environment for a workflow that sends
// work to seats, and the inboxes its assignments are delivered to.
func requester() (*testsuite.TestWorkflowEnvironment, *inboxes) {
	suite := &testsuite.WorkflowTestSuite{}
	env := suite.NewTestWorkflowEnvironment()
	env.SetStartWorkflowOptions(client.StartWorkflowOptions{ID: "requester"})
	seats := &inboxes{}
	Register(env, &Activities{Workflows: seats})
	return env, seats
}

func TestAssignWorkflowSendsWorkToASeatAndReturnsItsOutcome(t *testing.T) {
	g := NewWithT(t)
	env, seats := requester()
	done := Outcome{SessionID: "session-1", TaskID: "task-1", State: kagent.TaskCompleted, Text: "The cart shows a total."}

	// The seat's inbox reports the outcome when the seat is done.
	env.RegisterDelayedCallback(func() {
		delivered := seats.deliveries()
		g.Expect(delivered).To(HaveLen(1))
		env.SignalWorkflow(outcomeSignal, Outcome{AssignmentID: "another-assignment", State: kagent.TaskFailed})
		done.AssignmentID = delivered[0].assignment.ID
		env.SignalWorkflow(outcomeSignal, done)
	}, time.Hour)
	env.ExecuteWorkflow(AssignWorkflow, AssignInput{Seat: builder, Text: "Add a total to the cart."})

	g.Expect(env.IsWorkflowCompleted()).To(BeTrue())
	g.Expect(env.GetWorkflowError()).NotTo(HaveOccurred())
	var outcome Outcome
	g.Expect(env.GetWorkflowResult(&outcome)).To(Succeed())
	g.Expect(outcome).To(Equal(done))

	delivered := seats.deliveries()[0]
	g.Expect(delivered.workflowID).To(Equal("seat/team-a/checkout-builder-0"))
	g.Expect(delivered.assignment.ID).NotTo(BeEmpty())
	g.Expect(delivered.assignment).To(Equal(Assignment{
		ID:      delivered.assignment.ID,
		Seat:    builder,
		Text:    "Add a total to the cart.",
		ReplyTo: "requester",
	}))
}

func TestAssignWorkflowAnswersATaskThatWaits(t *testing.T) {
	g := NewWithT(t)
	env, seats := requester()

	env.RegisterDelayedCallback(func() {
		env.SignalWorkflow(outcomeSignal, Outcome{AssignmentID: seats.deliveries()[0].assignment.ID, State: kagent.TaskCompleted})
	}, time.Minute)
	env.ExecuteWorkflow(AssignWorkflow, AssignInput{Seat: builder, Text: "To cart.", TaskID: "task-1"})

	g.Expect(env.GetWorkflowError()).NotTo(HaveOccurred())
	g.Expect(seats.deliveries()).To(HaveLen(1))
	g.Expect(seats.deliveries()[0].assignment.TaskID).To(Equal("task-1"))
}

func TestAssignWorkflowFailsWhenTheWorkCannotBeDelivered(t *testing.T) {
	g := NewWithT(t)
	env, seats := requester()
	seats.err = errors.New("temporal is unreachable")

	env.ExecuteWorkflow(AssignWorkflow, AssignInput{Seat: builder, Text: "Do the work."})

	g.Expect(env.IsWorkflowCompleted()).To(BeTrue())
	g.Expect(env.GetWorkflowError()).To(MatchError(ContainSubstring("temporal is unreachable")))
	g.Expect(seats.failed).To(BeNumerically(">", 1), "the delivery is tried again before the work fails")
}

func TestAssignWorkflowThatIsCanceledGivesUpTheWait(t *testing.T) {
	g := NewWithT(t)
	env, seats := requester()

	env.RegisterDelayedCallback(env.CancelWorkflow, time.Hour)
	env.ExecuteWorkflow(AssignWorkflow, AssignInput{Seat: builder, Text: "Do the work."})

	g.Expect(env.IsWorkflowCompleted()).To(BeTrue())
	g.Expect(temporal.IsCanceledError(env.GetWorkflowError())).To(BeTrue())
	g.Expect(seats.deliveries()).To(HaveLen(1), "the seat keeps the work")
}

func TestOwnedAssignmentWaitsForCancellationConfirmation(t *testing.T) {
	g := NewWithT(t)
	env, seats := requester()
	var stopped bool
	owned := func(ctx workflow.Context) (Outcome, error) {
		return NewClient(ctx).AssignOwned(ctx, builder, "Do the work.")
	}
	env.RegisterWorkflow(owned)
	env.RegisterDelayedCallback(env.CancelWorkflow, time.Minute)
	env.RegisterDelayedCallback(func() {
		deliveries := seats.deliveries()
		g.Expect(deliveries).To(HaveLen(2))
		g.Expect(deliveries[0].signal).To(Equal(assignSignal))
		g.Expect(deliveries[1].signal).To(Equal(cancelSignal))
		g.Expect(deliveries[1].assignment).To(Equal(deliveries[0].assignment))
		g.Expect(deliveries[1].assignment.CancelOnWait).To(BeTrue())
		stopped = true
		env.SignalWorkflow(canceledSignal, Outcome{AssignmentID: deliveries[1].assignment.ID})
	}, 2*time.Minute)
	env.ExecuteWorkflow(owned)

	g.Expect(stopped).To(BeTrue())
	g.Expect(temporal.IsCanceledError(env.GetWorkflowError())).To(BeTrue())
}

func TestOwnedAssignmentKeepsAStopFailureReportedDuringCancellation(t *testing.T) {
	g := NewWithT(t)
	env, seats := requester()
	owned := func(ctx workflow.Context) (Outcome, error) {
		_, err := NewClient(ctx).AssignOwned(ctx, builder, "Do the work.")
		if stopErr := StopFailure(err); stopErr != nil {
			return Outcome{}, errors.New(stopErr.Error())
		}
		return Outcome{}, err
	}
	env.RegisterWorkflow(owned)
	env.RegisterDelayedCallback(env.CancelWorkflow, time.Minute)
	env.RegisterDelayedCallback(func() {
		assignment := seats.deliveries()[0].assignment
		env.SignalWorkflow(outcomeSignal, Outcome{
			AssignmentID: assignment.ID, Failure: stopped, StopFailure: "kagent could not stop the task",
		})
	}, 2*time.Minute)
	env.RegisterDelayedCallback(func() {
		assignment := seats.deliveries()[1].assignment
		env.SignalWorkflow(canceledSignal, Outcome{AssignmentID: assignment.ID})
	}, 3*time.Minute)
	env.ExecuteWorkflow(owned)

	g.Expect(env.GetWorkflowError()).To(MatchError(ContainSubstring("kagent could not stop the task")))
}

// conversation is a workflow that puts a question to two seats at once and
// answers the builder when it asks for more.
func conversation(ctx workflow.Context) ([]Outcome, error) {
	seats := NewClient(ctx)
	asked := []Seat{planner, builder}
	outcomes := make([]Outcome, len(asked))
	failures := make([]error, len(asked))
	waiting := workflow.NewWaitGroup(ctx)
	for position, seat := range asked {
		waiting.Add(1)
		workflow.Go(ctx, func(ctx workflow.Context) {
			defer waiting.Done()
			outcomes[position], failures[position] = seats.Assign(ctx, seat, "Estimate the change.")
		})
	}
	waiting.Wait(ctx)
	if err := errors.Join(failures...); err != nil {
		return nil, err
	}

	if outcomes[1].State == kagent.TaskInputRequired {
		answer, err := seats.Reply(ctx, builder, outcomes[1].TaskID, "The change to the cart.")
		if err != nil {
			return nil, err
		}
		outcomes = append(outcomes, answer)
	}
	return outcomes, nil
}

func TestClientKeepsTheOutcomesOfItsAssignmentsApart(t *testing.T) {
	g := NewWithT(t)
	env, seats := requester()
	env.RegisterWorkflow(conversation)

	// to returns the assignment that was delivered to a seat's inbox.
	to := func(seat Seat, position int) Assignment {
		var found []Assignment
		for _, delivered := range seats.deliveries() {
			if delivered.workflowID == seat.WorkflowID() {
				found = append(found, delivered.assignment)
			}
		}
		g.Expect(len(found)).To(BeNumerically(">", position))
		return found[position]
	}
	// The builder is done before the planner, and asks for more.
	env.RegisterDelayedCallback(func() {
		env.SignalWorkflow(outcomeSignal, Outcome{
			AssignmentID: to(builder, 0).ID, TaskID: "builder-task", State: kagent.TaskInputRequired, Text: "Which change?",
		})
	}, time.Minute)
	env.RegisterDelayedCallback(func() {
		env.SignalWorkflow(outcomeSignal, Outcome{
			AssignmentID: to(planner, 0).ID, TaskID: "planner-task", State: kagent.TaskCompleted, Text: "Two days.",
		})
	}, 2*time.Minute)
	env.RegisterDelayedCallback(func() {
		answer := to(builder, 1)
		g.Expect(answer.TaskID).To(Equal("builder-task"), "a reply answers the task that asked")
		g.Expect(answer.Text).To(Equal("The change to the cart."))
		env.SignalWorkflow(outcomeSignal, Outcome{
			AssignmentID: answer.ID, TaskID: "builder-task", State: kagent.TaskCompleted, Text: "One day.",
		})
	}, 3*time.Minute)
	env.ExecuteWorkflow(conversation)

	g.Expect(env.GetWorkflowError()).NotTo(HaveOccurred())
	var outcomes []Outcome
	g.Expect(env.GetWorkflowResult(&outcomes)).To(Succeed())
	g.Expect(outcomes).To(HaveLen(3))
	g.Expect(outcomes[0].Text).To(Equal("Two days."))
	g.Expect(outcomes[1].Text).To(Equal("Which change?"))
	g.Expect(outcomes[2].Text).To(Equal("One day."))
	g.Expect(to(planner, 0).ID).NotTo(Equal(to(builder, 0).ID), "each assignment has an ID of its own")
}

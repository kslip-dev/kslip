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

package change

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	. "github.com/onsi/gomega"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"

	"github.com/tflynn3/slipway/internal/kagent"
	"github.com/tflynn3/slipway/internal/seat"
)

var testChange = Input{
	Namespace: "team-a", AgentSet: "checkout", PlannerGroup: "planner", BuilderGroup: "builder",
	Repository: "https://git.example.com/team/checkout.git", BaseBranch: "main", Request: "Improve checkout.",
}

var testSeats = Seats{
	Planner: seat.Seat{Namespace: "team-a", Claim: "checkout-planner-0"},
	Builders: []seat.Seat{
		{Namespace: "team-a", Claim: "checkout-builder-0"},
		{Namespace: "team-a", Claim: "checkout-builder-1"},
	},
}

const (
	oneTask  = `{"tasks":[{"instructions":"Update cart.","writes":["checkout/**"]}]}`
	twoTasks = `{"tasks":[{"instructions":"Update cart.","writes":["checkout/**"]},` +
		`{"instructions":"Update totals.","writes":["checkout/**"],"reads":["prices/**"]}]}`
)

type dispatchFunc func(seat.Assignment) error

func (dispatch dispatchFunc) SignalWithStartWorkflow(
	_ context.Context, _, _ string, signal any, _ client.StartWorkflowOptions, _ any, _ ...any,
) (client.WorkflowRun, error) {
	assignment, ok := signal.(seat.Assignment)
	if !ok {
		return nil, errors.New("signal is not a seat assignment")
	}
	return nil, dispatch(assignment)
}

type workflowBench struct {
	env *testsuite.TestWorkflowEnvironment
	mu  sync.Mutex

	assigned []seat.Assignment
	acquired []LeaseRequest
	released []LeaseKey
}

func newWorkflowBench(plan string, answer func(seat.Assignment) *seat.Outcome) *workflowBench {
	suite := &testsuite.WorkflowTestSuite{}
	bench := &workflowBench{env: suite.NewTestWorkflowEnvironment()}
	bench.env.RegisterActivityWithOptions(func(context.Context, Input) (Seats, error) {
		return testSeats, nil
	}, activity.RegisterOptions{Name: ResolveSeatsActivity})
	bench.env.RegisterActivityWithOptions(func(_ context.Context, lease LeaseRequest) error {
		bench.mu.Lock()
		defer bench.mu.Unlock()
		bench.acquired = append(bench.acquired, lease)
		return nil
	}, activity.RegisterOptions{Name: AcquireLeaseActivity})
	bench.env.RegisterActivityWithOptions(func(_ context.Context, key LeaseKey) error {
		bench.mu.Lock()
		defer bench.mu.Unlock()
		bench.released = append(bench.released, key)
		return nil
	}, activity.RegisterOptions{Name: ReleaseLeaseActivity})

	seat.Register(bench.env, &seat.Activities{Workflows: dispatchFunc(func(assignment seat.Assignment) error {
		bench.mu.Lock()
		bench.assigned = append(bench.assigned, assignment)
		bench.mu.Unlock()
		var outcome *seat.Outcome
		if assignment.Seat == testSeats.Planner {
			outcome = &seat.Outcome{State: kagent.TaskCompleted, Data: json.RawMessage(plan)}
		} else {
			outcome = answer(assignment)
		}
		if outcome != nil {
			outcome.AssignmentID = assignment.ID
			bench.env.SignalWorkflow("seat-outcome", *outcome)
		}
		return nil
	})})
	return bench
}

func TestChangeRebasesTheLaterTaskOnTheSameBuilder(t *testing.T) {
	g := NewWithT(t)
	secondStarted := make(chan struct{})
	bench := newWorkflowBench(twoTasks, func(assignment seat.Assignment) *seat.Outcome {
		if assignment.Seat == testSeats.Builders[1] && strings.HasPrefix(assignment.Text, "Build this task") {
			close(secondStarted)
		}
		return &seat.Outcome{State: kagent.TaskCompleted}
	})
	bench.env.RegisterActivityWithOptions(func(_ context.Context, key LeaseKey) (LeaseStatus, error) {
		bench.mu.Lock()
		defer bench.mu.Unlock()
		return LeaseStatus{Held: true, MergeReady: strings.HasSuffix(key.Name, "-01") || len(bench.released) > 0}, nil
	}, activity.RegisterOptions{Name: RenewLeaseActivity})
	var merges []MergeInput
	bench.env.RegisterActivityWithOptions(func(ctx context.Context, input MergeInput) (MergeResult, error) {
		// The first task can merge only after the second builder receives its
		// work, proving that both leases can be held at once.
		select {
		case <-secondStarted:
		case <-ctx.Done():
			return MergeResult{}, ctx.Err()
		}
		bench.mu.Lock()
		defer bench.mu.Unlock()
		merges = append(merges, input)
		switch len(merges) {
		case 1:
			return MergeResult{Commit: "cart-commit"}, nil
		case 2:
			return MergeResult{Moved: true, BaseCommit: "cart-commit"}, nil
		default:
			return MergeResult{Commit: "totals-commit"}, nil
		}
	}, activity.RegisterOptions{Name: MergeActivity})

	bench.env.ExecuteWorkflow(Workflow, testChange)

	g.Expect(bench.env.GetWorkflowError()).NotTo(HaveOccurred())
	var result Result
	g.Expect(bench.env.GetWorkflowResult(&result)).To(Succeed())
	g.Expect(bench.acquired).To(HaveLen(2))
	first, second := bench.acquired[0], bench.acquired[1]
	g.Expect(first.Repository).To(Equal("git.example.com/team/checkout"))
	g.Expect(first.Key.Name).To(HaveSuffix("-01"))
	g.Expect(second.Key.Name).To(HaveSuffix("-02"))
	g.Expect(bench.released).To(Equal([]LeaseKey{first.Key, second.Key}))
	g.Expect(merges).To(HaveLen(3))
	g.Expect(merges[0].Lease).To(Equal(first.Key))
	g.Expect(merges[1].Lease).To(Equal(second.Key))
	g.Expect(merges[2]).To(Equal(merges[1]))
	g.Expect(result.Tasks).To(Equal([]TaskResult{
		{Branch: merges[0].TaskBranch, Commit: "cart-commit"},
		{Branch: merges[1].TaskBranch, Commit: "totals-commit"},
	}))
	g.Expect(bench.assigned).To(HaveLen(4))
	rebase := bench.assigned[3]
	g.Expect(rebase.Seat).To(Equal(testSeats.Builders[1]))
	g.Expect(rebase.Text).To(HavePrefix("Rebase this task"))
	g.Expect(rebase.Text).To(ContainSubstring("Base commit: cart-commit"))
	g.Expect(rebase.Text).To(ContainSubstring("Task branch: " + merges[1].TaskBranch))
}

func TestChangeRenewsAndReleasesTheLeaseWhenCanceled(t *testing.T) {
	g := NewWithT(t)
	bench := newWorkflowBench(oneTask, func(seat.Assignment) *seat.Outcome { return nil })
	renewals := 0
	bench.env.RegisterActivityWithOptions(func(context.Context, LeaseKey) (LeaseStatus, error) {
		renewals++
		return LeaseStatus{Held: true, MergeReady: true}, nil
	}, activity.RegisterOptions{Name: RenewLeaseActivity})
	bench.env.RegisterDelayedCallback(bench.env.CancelWorkflow, 3*renewInterval+time.Second)

	bench.env.ExecuteWorkflow(Workflow, testChange)

	g.Expect(temporal.IsCanceledError(bench.env.GetWorkflowError())).To(BeTrue())
	g.Expect(bench.assigned).To(HaveLen(2), "the builder has work in flight")
	g.Expect(renewals).To(BeNumerically(">=", 4), "the lease is renewed while the builder works")
	g.Expect(bench.acquired).To(HaveLen(1))
	g.Expect(bench.released).To(Equal([]LeaseKey{bench.acquired[0].Key}))
}

func TestChangeReleasesTheLeaseWhenRenewalFails(t *testing.T) {
	g := NewWithT(t)
	bench := newWorkflowBench(oneTask, func(seat.Assignment) *seat.Outcome { return nil })
	renewals := 0
	bench.env.RegisterActivityWithOptions(func(context.Context, LeaseKey) (LeaseStatus, error) {
		renewals++
		if renewals > 1 {
			return LeaseStatus{}, temporal.NewNonRetryableApplicationError("the lease expired", "ExpiredLease", nil)
		}
		return LeaseStatus{Held: true, MergeReady: true}, nil
	}, activity.RegisterOptions{Name: RenewLeaseActivity})

	bench.env.ExecuteWorkflow(Workflow, testChange)

	g.Expect(bench.env.GetWorkflowError()).To(MatchError(ContainSubstring("the lease expired")))
	g.Expect(bench.assigned).To(HaveLen(2), "the builder has work in flight")
	g.Expect(bench.acquired).To(HaveLen(1))
	g.Expect(bench.released).To(Equal([]LeaseKey{bench.acquired[0].Key}))
}

func TestChangeRejectsAPlanWithInvalidPaths(t *testing.T) {
	g := NewWithT(t)
	bench := newWorkflowBench(`{"tasks":[{"instructions":"Update cart.","writes":["/checkout"]}]}`,
		func(seat.Assignment) *seat.Outcome { return nil })

	bench.env.ExecuteWorkflow(Workflow, testChange)

	g.Expect(bench.env.GetWorkflowError()).To(MatchError(ContainSubstring("invalid plan task 1")))
	g.Expect(bench.acquired).To(BeEmpty())
}

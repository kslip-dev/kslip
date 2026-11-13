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
	"fmt"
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

type dispatchFunc func(string, seat.Assignment) error

func (dispatch dispatchFunc) SignalWithStartWorkflow(
	_ context.Context, _, name string, signal any, _ client.StartWorkflowOptions, _ any, _ ...any,
) (client.WorkflowRun, error) {
	assignment, ok := signal.(seat.Assignment)
	if !ok {
		return nil, errors.New("signal is not a seat assignment")
	}
	return nil, dispatch(name, assignment)
}

type workflowBench struct {
	env *testsuite.TestWorkflowEnvironment
	mu  sync.Mutex

	assigned []seat.Assignment
	canceled []seat.Assignment
	acquired []LeaseRequest
	released []LeaseKey
	stop     func(seat.Assignment) bool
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

	seat.Register(bench.env, &seat.Activities{Workflows: dispatchFunc(func(name string, assignment seat.Assignment) error {
		if name == "cancel-assignment" {
			bench.mu.Lock()
			bench.canceled = append(bench.canceled, assignment)
			bench.mu.Unlock()
			if bench.stop == nil || bench.stop(assignment) {
				bench.env.SignalWorkflow("seat-canceled", seat.Outcome{AssignmentID: assignment.ID})
			}
			return nil
		}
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
	g.Expect(bench.canceled).To(Equal(bench.assigned[1:]))
	g.Expect(renewals).To(Equal(4), "the lease is checked on start and once per minute while the builder works")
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
	g.Expect(bench.canceled).To(Equal(bench.assigned[1:]))
	g.Expect(bench.acquired).To(HaveLen(1))
	g.Expect(bench.released).To(Equal([]LeaseKey{bench.acquired[0].Key}))
}

func TestChangeReportsSeatStopFailureAfterAnotherTaskFails(t *testing.T) {
	g := NewWithT(t)
	bench := newWorkflowBench(twoTasks, func(seat.Assignment) *seat.Outcome { return nil })
	bench.stop = func(seat.Assignment) bool { return false }
	secondRenewals := 0
	bench.env.RegisterActivityWithOptions(func(_ context.Context, key LeaseKey) (LeaseStatus, error) {
		if strings.HasSuffix(key.Name, "-02") {
			secondRenewals++
			if secondRenewals > 1 {
				return LeaseStatus{}, temporal.NewNonRetryableApplicationError("the lease expired", "ExpiredLease", nil)
			}
		}
		return LeaseStatus{Held: true}, nil
	}, activity.RegisterOptions{Name: RenewLeaseActivity})
	bench.env.RegisterDelayedCallback(func() {
		bench.mu.Lock()
		defer bench.mu.Unlock()
		for _, assignment := range bench.assigned {
			if assignment.Seat == testSeats.Builders[0] {
				bench.env.SignalWorkflow("seat-outcome", seat.Outcome{
					AssignmentID: assignment.ID, State: kagent.TaskFailed,
				})
			}
		}
	}, renewInterval+time.Second)
	bench.env.RegisterDelayedCallback(func() {
		bench.mu.Lock()
		defer bench.mu.Unlock()
		for _, assignment := range bench.canceled {
			bench.env.SignalWorkflow("seat-canceled", seat.Outcome{
				AssignmentID: assignment.ID, Failure: "kagent did not stop the task",
			})
		}
	}, renewInterval+2*time.Second)

	bench.env.ExecuteWorkflow(Workflow, testChange)

	g.Expect(bench.canceled).To(HaveLen(1))
	g.Expect(bench.canceled[0].Seat).To(Equal(testSeats.Builders[1]))
	err := bench.env.GetWorkflowError()
	g.Expect(err).To(MatchError(ContainSubstring("task 1: build:")))
	g.Expect(err).To(MatchError(ContainSubstring("stop the seat for task 2: kagent did not stop the task")))
}

func TestChangeReportsCommitsWhenALaterTaskFails(t *testing.T) {
	g := NewWithT(t)
	bench := newWorkflowBench(twoTasks, func(assignment seat.Assignment) *seat.Outcome {
		if strings.Contains(assignment.Text, "Update totals.") {
			return &seat.Outcome{State: kagent.TaskFailed}
		}
		return &seat.Outcome{State: kagent.TaskCompleted}
	})
	bench.env.RegisterActivityWithOptions(func(context.Context, Input) (Seats, error) {
		return Seats{Planner: testSeats.Planner, Builders: testSeats.Builders[:1]}, nil
	}, activity.RegisterOptions{Name: ResolveSeatsActivity, DisableAlreadyRegisteredCheck: true})
	bench.env.RegisterActivityWithOptions(func(context.Context, LeaseKey) (LeaseStatus, error) {
		return LeaseStatus{Held: true, MergeReady: true}, nil
	}, activity.RegisterOptions{Name: RenewLeaseActivity})
	var landed TaskResult
	bench.env.RegisterActivityWithOptions(func(_ context.Context, merge MergeInput) (MergeResult, error) {
		landed = TaskResult{Branch: merge.TaskBranch, Commit: "cart-commit"}
		return MergeResult{Commit: landed.Commit}, nil
	}, activity.RegisterOptions{Name: MergeActivity})

	bench.env.ExecuteWorkflow(Workflow, testChange)

	err := bench.env.GetWorkflowError()
	g.Expect(err).To(MatchError(ContainSubstring("task 2: build:")))
	var failure *temporal.ApplicationError
	g.Expect(errors.As(err, &failure)).To(BeTrue())
	g.Expect(failure.Type()).To(Equal("ChangeFailed"))
	var partial Result
	g.Expect(failure.Details(&partial)).To(Succeed())
	g.Expect(partial.Tasks).To(Equal([]TaskResult{landed}))
}

func TestChangeDeadlineCanLeaveSeatWorkRunning(t *testing.T) {
	g := NewWithT(t)
	bench := newWorkflowBench(oneTask, func(seat.Assignment) *seat.Outcome { return nil })
	bench.env.RegisterActivityWithOptions(func(context.Context, LeaseKey) (LeaseStatus, error) {
		return LeaseStatus{Held: true, MergeReady: true}, nil
	}, activity.RegisterOptions{Name: RenewLeaseActivity})
	input := testChange
	input.Timeout = "1m30s"
	input.KeepSeatWork = true

	start := bench.env.Now()
	bench.env.ExecuteWorkflow(Workflow, input)

	err := bench.env.GetWorkflowError()
	g.Expect(err).To(MatchError(ContainSubstring("exceeded its 1m30s time limit")))
	g.Expect(temporal.IsCanceledError(err)).To(BeFalse())
	g.Expect(bench.env.Now().Sub(start)).To(BeNumerically(">=", 90*time.Second))
	g.Expect(bench.assigned).To(HaveLen(2))
	g.Expect(bench.canceled).To(BeEmpty())
	g.Expect(bench.released).To(Equal([]LeaseKey{bench.acquired[0].Key}))
}

func TestChangeRejectsTimeoutsOverTwoHours(t *testing.T) {
	g := NewWithT(t)
	bench := newWorkflowBench(oneTask, func(seat.Assignment) *seat.Outcome { return nil })
	input := testChange
	input.Timeout = "2h1ns"

	bench.env.ExecuteWorkflow(Workflow, input)

	g.Expect(bench.env.GetWorkflowError()).To(MatchError(ContainSubstring("timeout must be")))
	g.Expect(bench.assigned).To(BeEmpty())
}

func TestChangeStopsBeforeTheHistoryLimitAndReportsLandedCommits(t *testing.T) {
	for _, limit := range []string{"events", "bytes"} {
		t.Run(limit, func(t *testing.T) { testChangeHistoryLimit(t, limit) })
	}
}

func testChangeHistoryLimit(t *testing.T, limit string) {
	g := NewWithT(t)
	bench := newWorkflowBench(twoTasks, func(assignment seat.Assignment) *seat.Outcome {
		if strings.Contains(assignment.Text, "Update totals.") {
			return nil
		}
		return &seat.Outcome{State: kagent.TaskCompleted}
	})
	bench.env.RegisterActivityWithOptions(func(context.Context, Input) (Seats, error) {
		return Seats{Planner: testSeats.Planner, Builders: testSeats.Builders[:1]}, nil
	}, activity.RegisterOptions{Name: ResolveSeatsActivity, DisableAlreadyRegisteredCheck: true})
	bench.env.RegisterActivityWithOptions(func(context.Context, LeaseKey) (LeaseStatus, error) {
		return LeaseStatus{Held: true, MergeReady: true}, nil
	}, activity.RegisterOptions{Name: RenewLeaseActivity})
	var landed TaskResult
	bench.env.RegisterActivityWithOptions(func(_ context.Context, merge MergeInput) (MergeResult, error) {
		landed = TaskResult{Branch: merge.TaskBranch, Commit: "cart-commit"}
		return MergeResult{Commit: landed.Commit}, nil
	}, activity.RegisterOptions{Name: MergeActivity})
	bench.env.RegisterDelayedCallback(func() {
		bench.env.SetContinueAsNewSuggested(true)
		bench.env.SetCurrentHistoryLength(4096)
	}, 2*renewInterval)
	historyLimitReached := 5 * renewInterval
	bench.env.RegisterDelayedCallback(func() {
		if limit == "events" {
			bench.env.SetCurrentHistoryLength(40_000)
		} else {
			bench.env.SetCurrentHistorySize(40 << 20)
		}
	}, historyLimitReached)
	input := testChange
	input.Timeout = "2h"
	start := bench.env.Now()

	bench.env.ExecuteWorkflow(Workflow, input)

	err := bench.env.GetWorkflowError()
	var failure *temporal.ApplicationError
	g.Expect(errors.As(err, &failure)).To(BeTrue(), "workflow error: %v", err)
	g.Expect(failure.Type()).To(Equal("ChangeHistoryLimit"))
	g.Expect(temporal.IsCanceledError(err)).To(BeFalse())
	var partial Result
	g.Expect(failure.Details(&partial)).To(Succeed())
	g.Expect(partial.Tasks).To(Equal([]TaskResult{landed}))
	g.Expect(bench.env.Now().Sub(start)).To(BeNumerically(">=", historyLimitReached))
	g.Expect(bench.env.Now().Sub(start)).To(BeNumerically("<", defaultTimeout))
	g.Expect(bench.canceled).To(Equal(bench.assigned[2:]))
	g.Expect(bench.released).To(Equal([]LeaseKey{bench.acquired[0].Key, bench.acquired[1].Key}))
}

func TestChangeRenewsAfterAnAPIServerOutage(t *testing.T) {
	g := NewWithT(t)
	bench := newWorkflowBench(oneTask, func(seat.Assignment) *seat.Outcome {
		return &seat.Outcome{State: kagent.TaskCompleted}
	})
	// Retried activities can observe their scheduled time advancing while the
	// Temporal test clock advances without a real outage.
	bench.env.RegisterActivityWithOptions(func(ctx context.Context, _ LeaseKey) (LeaseStatus, error) {
		if activity.GetInfo(ctx).Attempt < 9 {
			return LeaseStatus{}, errors.New("API server unavailable")
		}
		return LeaseStatus{Held: true, MergeReady: true}, nil
	}, activity.RegisterOptions{Name: RenewLeaseActivity})
	bench.env.RegisterActivityWithOptions(func(context.Context, MergeInput) (MergeResult, error) {
		return MergeResult{Commit: "cart-commit"}, nil
	}, activity.RegisterOptions{Name: MergeActivity})

	start := bench.env.Now()
	bench.env.ExecuteWorkflow(Workflow, testChange)

	g.Expect(bench.env.GetWorkflowError()).NotTo(HaveOccurred())
	g.Expect(bench.env.Now().Sub(start)).To(BeNumerically(">", 30*time.Second))
}

func TestChangeRejectsAPlanWithInvalidPaths(t *testing.T) {
	g := NewWithT(t)
	bench := newWorkflowBench(`{"tasks":[{"instructions":"Update cart.","writes":["/checkout"]}]}`,
		func(seat.Assignment) *seat.Outcome { return nil })

	bench.env.ExecuteWorkflow(Workflow, testChange)

	g.Expect(bench.env.GetWorkflowError()).To(MatchError(ContainSubstring("invalid plan task 1")))
	g.Expect(bench.acquired).To(BeEmpty())
}

// TestChangeMergesFiveDisjointTasks runs one task per builder with disjoint
// writes. Builder turns take equal time: each merge attempt waits for
// every unmerged task to reach the merge, and one fast-forward wins each round.
func TestChangeMergesFiveDisjointTasks(t *testing.T) {
	t.Run("only builders", func(t *testing.T) { testMergeRace(t, false) })
	t.Run("outside writer", func(t *testing.T) { testMergeRace(t, true) })
}

func testMergeRace(t *testing.T, outsideWriter bool) {
	const builders = 5
	g := NewWithT(t)
	tasks := make([]string, 0, builders)
	seats := Seats{Planner: testSeats.Planner, Builders: make([]seat.Seat, 0, builders)}
	for i := range builders {
		tasks = append(tasks, fmt.Sprintf(`{"instructions":"Task %d.","writes":["dir%d/**"]}`, i, i))
		seats.Builders = append(seats.Builders, seat.Seat{Namespace: "team-a", Claim: fmt.Sprintf("checkout-builder-%d", i)})
	}
	plan := `{"tasks":[` + strings.Join(tasks, ",") + `]}`

	bench := newWorkflowBench(plan, func(seat.Assignment) *seat.Outcome {
		return &seat.Outcome{State: kagent.TaskCompleted}
	})
	bench.env.RegisterActivityWithOptions(func(context.Context, Input) (Seats, error) {
		return seats, nil
	}, activity.RegisterOptions{Name: ResolveSeatsActivity, DisableAlreadyRegisteredCheck: true})
	bench.env.RegisterActivityWithOptions(func(context.Context, LeaseKey) (LeaseStatus, error) {
		return LeaseStatus{Held: true, MergeReady: true}, nil
	}, activity.RegisterOptions{Name: RenewLeaseActivity})

	var (
		mu       sync.Mutex
		unmerged = builders
		arrived  = 0
		release  = make(chan struct{})
		base     = 0
		landed   = 0
	)
	bench.env.RegisterActivityWithOptions(func(ctx context.Context, in MergeInput) (MergeResult, error) {
		mu.Lock()
		arrived++
		if arrived == unmerged {
			close(release)
			release = make(chan struct{})
			arrived = 0
			base++
			if outsideWriter && base == 1 {
				mu.Unlock()
				return MergeResult{Moved: true, BaseCommit: "outside-commit"}, nil
			}
			unmerged--
			landed++
			mu.Unlock()
			return MergeResult{Commit: fmt.Sprintf("commit-%d", base)}, nil
		}
		wait := release
		mu.Unlock()
		select {
		case <-wait:
		case <-ctx.Done():
			return MergeResult{}, ctx.Err()
		}
		mu.Lock()
		defer mu.Unlock()
		return MergeResult{Moved: true, BaseCommit: fmt.Sprintf("commit-%d", base)}, nil
	}, activity.RegisterOptions{Name: MergeActivity})

	bench.env.ExecuteWorkflow(Workflow, testChange)
	g.Expect(landed).To(Equal(builders))
	g.Expect(bench.env.GetWorkflowError()).NotTo(HaveOccurred())
	var result Result
	g.Expect(bench.env.GetWorkflowResult(&result)).To(Succeed())
	g.Expect(result.Tasks).To(HaveLen(builders))
}

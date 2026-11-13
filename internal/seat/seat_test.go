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
	"context"
	"errors"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/a2aproject/a2a-go/v2/a2a"
	. "github.com/onsi/gomega"
	"github.com/stretchr/testify/mock"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
	"google.golang.org/grpc/codes"

	"github.com/tflynn3/slipway/internal/kagent"
)

// run is the inbox of the bench's seat, running in a Temporal test
// environment. The environment's clock moves on whenever the inbox waits, so
// a test states when things happen as time since the inbox opened.
type run struct {
	*bench
	env    *testsuite.TestWorkflowEnvironment
	opened time.Time

	mu      sync.Mutex
	replies []reply
}

// reply is an outcome the inbox reported.
type reply struct {
	// to is the workflow the outcome was sent to.
	to string
	// after is how long the inbox had been open.
	after   time.Duration
	outcome Outcome
}

// newRun returns an inbox that is ready to open.
func newRun(b *bench) *run {
	suite := &testsuite.WorkflowTestSuite{}
	r := &run{bench: b, env: suite.NewTestWorkflowEnvironment(), opened: time.Unix(1_700_000_000, 0)}
	r.env.SetStartTime(r.opened)
	// An inbox that never closes would keep the environment's clock running.
	r.env.RegisterDelayedCallback(func() {
		b.t.Errorf("the inbox was still open after a day")
		r.env.CancelWorkflow()
	}, 24*time.Hour)
	Register(r.env, b.activities)
	r.env.OnSignalExternalWorkflow(mock.Anything, mock.Anything, mock.Anything, outcomeSignal, mock.Anything).Return(
		func(_, workflowID, _, _ string, arg any) error {
			if workflowID == "gone" {
				return errors.New("the workflow has ended")
			}
			r.mu.Lock()
			defer r.mu.Unlock()
			r.replies = append(r.replies, reply{to: workflowID, after: r.env.Now().Sub(r.opened), outcome: arg.(Outcome)})
			return nil
		})
	return r
}

// signaler passes the signals of a notice receiver to the inbox.
type signaler struct {
	run *run
}

func (s signaler) SignalWorkflow(_ context.Context, workflowID, _, signalName string, arg any) error {
	if workflowID != builder.WorkflowID() {
		return errors.New("the notice is for another seat's inbox")
	}
	s.run.env.SignalWorkflow(signalName, arg)
	return nil
}

// notices makes kagent tell the inbox when a task settles, through the
// worker's receiver.
func (r *run) notices() {
	receiver := httptest.NewServer(&Receiver{Workflows: signaler{run: r}})
	r.t.Cleanup(receiver.Close)
	r.activities.CallbackBaseURL = receiver.URL
}

// at makes something happen once the inbox has been open for a while.
func (r *run) at(after time.Duration, happen func()) {
	r.env.RegisterDelayedCallback(happen, after)
}

// assign delivers an assignment once the inbox has been open for a while.
func (r *run) assign(after time.Duration, assignment Assignment) {
	r.at(after, func() { r.env.SignalWorkflow(assignSignal, assignment) })
}

// settleAt ends the seat's latest task once the inbox has been open for a
// while.
func (r *run) settleAt(after time.Duration, state a2a.TaskState, said string) {
	r.at(after, func() { r.settle(state, said) })
}

// open runs the inbox until it closes, and returns the error it closed with.
func (r *run) open(input SeatInput) error {
	r.t.Helper()
	r.env.ExecuteWorkflow(SeatWorkflow, input)
	if !r.env.IsWorkflowCompleted() {
		r.t.Fatalf("the inbox did not close")
	}
	return r.env.GetWorkflowError()
}

// replied returns the outcomes the inbox reported, in order.
func (r *run) replied() []reply {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]reply(nil), r.replies...)
}

// lasted is how long the inbox was open.
func (r *run) lasted() time.Duration {
	return r.env.Now().Sub(r.opened)
}

// taskID returns the ID of the seat's task with the given position.
func (r *run) taskID(position int) string {
	r.t.Helper()
	tasks := r.tasks()
	if position >= len(tasks) {
		r.t.Fatalf("the seat has %d tasks, not %d", len(tasks), position+1)
	}
	return string(tasks[position].ID)
}

func TestInboxReplaysHistoryFromAnOlderWorker(t *testing.T) {
	// An older worker ignores the owned assignment flag and cancellation
	// signal. It polls the task and holds the seat when it asks for input.
	replayer := worker.NewWorkflowReplayer()
	replayer.RegisterWorkflowWithOptions(SeatWorkflow, workflow.RegisterOptions{Name: SeatWorkflowName})
	NewWithT(t).Expect(replayer.ReplayWorkflowHistoryFromJSONFile(nil,
		"testdata/inbox-before-owned-dispatch.json")).To(Succeed())
}

func TestInboxWorksThroughAssignmentsInOrder(t *testing.T) {
	g := NewWithT(t)
	r := newRun(newBench(t))
	r.notices()

	r.assign(0, work("assignment-1", "Add a total to the cart."))
	r.assign(0, work("assignment-2", "Show the total at checkout."))
	r.at(10*time.Second, func() {
		g.Expect(r.tasks()).To(HaveLen(1), "the seat takes one assignment at a time")
		r.settle(a2a.TaskStateCompleted, "The cart shows a total.")
	})
	r.at(20*time.Second, func() {
		g.Expect(r.tasks()).To(HaveLen(2))
		r.settle(a2a.TaskStateCompleted, "Checkout shows the total.")
	})
	g.Expect(r.open(SeatInput{Seat: builder})).To(Succeed())

	g.Expect(r.replied()).To(Equal([]reply{
		{to: "requester", after: 10 * time.Second, outcome: Outcome{
			AssignmentID: "assignment-1", SessionID: r.session, TaskID: r.taskID(0),
			State: kagent.TaskCompleted, Text: "The cart shows a total.",
		}},
		{to: "requester", after: 20 * time.Second, outcome: Outcome{
			AssignmentID: "assignment-2", SessionID: r.session, TaskID: r.taskID(1),
			State: kagent.TaskCompleted, Text: "Checkout shows the total.",
		}},
	}))
	g.Expect(r.tasks()[0].History[0].Parts[0].Text()).To(Equal("Add a total to the cart."))
	g.Expect(r.tasks()[1].History[0].Parts[0].Text()).To(Equal("Show the total at checkout."))
	g.Expect(r.reads()).To(Equal(2), "each notice is answered with one read")
	g.Expect(r.lasted()).To(Equal(20*time.Second+idleTimeout), "the inbox closes once it has been idle")
}

func TestInboxReadsATaskAgainWhenNoNoticeArrives(t *testing.T) {
	g := NewWithT(t)
	r := newRun(newBench(t))

	r.assign(0, work("assignment-1", "Do the work."))
	r.settleAt(90*time.Second, a2a.TaskStateCompleted, "Done.")
	g.Expect(r.open(SeatInput{Seat: builder})).To(Succeed())

	g.Expect(r.replied()).To(HaveLen(1))
	g.Expect(r.replied()[0].after).To(Equal(2 * pollInterval))
	g.Expect(r.replied()[0].outcome.State).To(Equal(kagent.TaskCompleted))
	g.Expect(r.reads()).To(Equal(2))
}

func TestInboxWaitsForASeatThatCannotTakeWork(t *testing.T) {
	cases := map[string]struct {
		hinder, release func(b *bench)
	}{
		"an unbound claim": {
			hinder:  func(b *bench) { b.unbind() },
			release: func(b *bench) { b.bind() },
		},
		"a Session that runs another task": {
			hinder:  func(b *bench) { b.kagent.SetBusy(b.session, true) },
			release: func(b *bench) { b.kagent.SetBusy(b.session, false) },
		},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			g := NewWithT(t)
			b := newBench(t)
			tc.hinder(b)
			r := newRun(b)

			r.assign(0, work("assignment-1", "Do the work."))
			r.at(20*time.Second, func() {
				g.Expect(r.tasks()).To(BeEmpty())
				tc.release(b)
			})
			r.settleAt(time.Minute, a2a.TaskStateCompleted, "Done.")
			g.Expect(r.open(SeatInput{Seat: builder})).To(Succeed())

			g.Expect(r.replied()).To(HaveLen(1))
			g.Expect(r.replied()[0].outcome.State).To(Equal(kagent.TaskCompleted))
			g.Expect(r.tasks()).To(HaveLen(1))
		})
	}
}

func TestInboxGivesUpOnASeatThatDoesNotTakeTheWork(t *testing.T) {
	t.Run("an unbound claim", func(t *testing.T) {
		g := NewWithT(t)
		b := newBench(t)
		b.unbind()
		r := newRun(b)

		r.assign(0, work("assignment-1", "Do the work."))
		g.Expect(r.open(SeatInput{Seat: builder})).To(Succeed())

		// The test environment stops trying after ten attempts, where a
		// Temporal server goes on until seatTimeout has passed.
		g.Expect(r.replied()).To(HaveLen(1))
		g.Expect(r.replied()[0].outcome).To(Equal(Outcome{
			AssignmentID: "assignment-1",
			Failure:      "the work did not reach the seat: AgentClaim team-a/checkout-builder-0 is not bound",
		}))
		g.Expect(r.replied()[0].after).To(BeNumerically("<=", seatTimeout))
		g.Expect(r.tasks()).To(BeEmpty())
	})

	t.Run("no claim", func(t *testing.T) {
		g := NewWithT(t)
		b := newBench(t)
		b.remove()
		r := newRun(b)

		r.assign(0, work("assignment-1", "Do the work."))
		g.Expect(r.open(SeatInput{Seat: builder})).To(Succeed())

		g.Expect(r.replied()).To(Equal([]reply{{to: "requester", outcome: Outcome{
			AssignmentID: "assignment-1",
			Failure:      "the work did not reach the seat: AgentClaim team-a/checkout-builder-0 does not exist",
		}}}), "a seat that does not exist is not tried again")
	})
}

func TestInboxSendsWorkOnceWhenAResponseIsLost(t *testing.T) {
	g := NewWithT(t)
	b := newBench(t)
	r := newRun(b)

	// The message reaches kagent and its response is lost on the way back.
	b.kagent.LoseNextResponses(codes.Unavailable)
	r.assign(0, work("assignment-1", "Do the work."))
	r.settleAt(30*time.Second, a2a.TaskStateCompleted, "Done.")
	g.Expect(r.open(SeatInput{Seat: builder})).To(Succeed())

	g.Expect(r.tasks()).To(HaveLen(1), "the seat is not given the work twice")
	g.Expect(r.replied()).To(HaveLen(1))
	g.Expect(r.replied()[0].outcome.TaskID).To(Equal(r.taskID(0)))
	g.Expect(r.replied()[0].outcome.State).To(Equal(kagent.TaskCompleted))
}

func TestInboxReportsATaskThatWasLost(t *testing.T) {
	g := NewWithT(t)
	b := newBench(t)
	r := newRun(b)

	r.assign(0, work("assignment-1", "Do the work."))
	var task string
	r.at(10*time.Second, func() {
		task = r.taskID(0)
		// The claim replaces its Session while the task runs.
		b.kagent.Expire(b.session)
	})
	g.Expect(r.open(SeatInput{Seat: builder})).To(Succeed())

	g.Expect(r.replied()).To(Equal([]reply{{to: "requester", after: pollInterval, outcome: Outcome{
		AssignmentID: "assignment-1", SessionID: b.session, TaskID: task,
		Failure: "the task was lost: the seat's Session was replaced while it ran",
	}}}))
}

func TestInboxReturnsATaskThatWaitsForInput(t *testing.T) {
	g := NewWithT(t)
	r := newRun(newBench(t))
	r.notices()

	r.assign(0, work("assignment-1", "Rename the package."))
	r.settleAt(10*time.Second, a2a.TaskStateInputRequired, "Rename it to what?")
	r.at(20*time.Second, func() {
		answer := work("assignment-2", "To cart.")
		answer.TaskID = r.taskID(0)
		r.env.SignalWorkflow(assignSignal, answer)
	})
	r.settleAt(30*time.Second, a2a.TaskStateCompleted, "The package is named cart.")
	g.Expect(r.open(SeatInput{Seat: builder})).To(Succeed())

	g.Expect(r.tasks()).To(HaveLen(1), "the answer continues the task")
	g.Expect(r.tasks()[0].History).To(HaveLen(2))
	g.Expect(r.replied()).To(Equal([]reply{
		{to: "requester", after: 10 * time.Second, outcome: Outcome{
			AssignmentID: "assignment-1", SessionID: r.session, TaskID: r.taskID(0),
			State: kagent.TaskInputRequired, Text: "Rename it to what?",
		}},
		{to: "requester", after: 30 * time.Second, outcome: Outcome{
			AssignmentID: "assignment-2", SessionID: r.session, TaskID: r.taskID(0),
			State: kagent.TaskCompleted, Text: "The package is named cart.",
		}},
	}))
}

func TestInboxKeepsTheSeatForAnAnswer(t *testing.T) {
	g := NewWithT(t)
	r := newRun(newBench(t))
	r.notices()

	r.assign(0, work("assignment-1", "Rename the package."))
	r.assign(0, work("assignment-2", "Add a total to the cart."))
	r.settleAt(10*time.Second, a2a.TaskStateInputRequired, "Rename it to what?")
	r.at(20*time.Second, func() {
		g.Expect(r.tasks()).To(HaveLen(1), "the seat takes no other work while its task waits for an answer")
		answer := work("assignment-3", "To cart.")
		answer.TaskID = r.taskID(0)
		r.env.SignalWorkflow(assignSignal, answer)
	})
	r.at(30*time.Second, func() {
		g.Expect(r.tasks()).To(HaveLen(1), "the answer goes ahead of the work that waits")
		r.settle(a2a.TaskStateCompleted, "The package is named cart.")
	})
	r.settleAt(40*time.Second, a2a.TaskStateCompleted, "The cart shows a total.")
	g.Expect(r.open(SeatInput{Seat: builder})).To(Succeed())

	g.Expect(r.tasks()).To(HaveLen(2))
	g.Expect(r.replied()).To(Equal([]reply{
		{to: "requester", after: 10 * time.Second, outcome: Outcome{
			AssignmentID: "assignment-1", SessionID: r.session, TaskID: r.taskID(0),
			State: kagent.TaskInputRequired, Text: "Rename it to what?",
		}},
		{to: "requester", after: 30 * time.Second, outcome: Outcome{
			AssignmentID: "assignment-3", SessionID: r.session, TaskID: r.taskID(0),
			State: kagent.TaskCompleted, Text: "The package is named cart.",
		}},
		{to: "requester", after: 40 * time.Second, outcome: Outcome{
			AssignmentID: "assignment-2", SessionID: r.session, TaskID: r.taskID(1),
			State: kagent.TaskCompleted, Text: "The cart shows a total.",
		}},
	}))
}

func TestInboxReleasesASeatWhenItsOwnerCannotAnswer(t *testing.T) {
	g := NewWithT(t)
	r := newRun(newBench(t))
	r.notices()

	owned := work("owned", "Rename the package.")
	owned.CancelOnWait = true
	r.assign(0, owned)
	r.assign(0, work("other", "Add a total to the cart."))
	r.settleAt(10*time.Second, a2a.TaskStateInputRequired, "Rename it to what?")
	r.at(20*time.Second, func() {
		g.Expect(r.tasks()).To(HaveLen(2), "the next assignment takes the seat promptly")
		g.Expect(r.tasks()[0].Status.State).To(Equal(a2a.TaskStateCanceled))
		r.settle(a2a.TaskStateCompleted, "The cart shows a total.")
	})
	g.Expect(r.open(SeatInput{Seat: builder})).To(Succeed())

	g.Expect(r.replied()).To(HaveLen(2))
	g.Expect(r.replied()[0].outcome.State).To(Equal(kagent.TaskInputRequired))
	g.Expect(r.replied()[1].outcome.State).To(Equal(kagent.TaskCompleted))
}

func TestInboxCancelsOnlyTheAssignmentsItsOwnersStop(t *testing.T) {
	g := NewWithT(t)
	r := newRun(newBench(t))
	r.notices()

	active := work("active", "Do the work.")
	active.CancelOnWait = true
	queued := work("queued", "Do more work.")
	queued.CancelOnWait = true
	early := work("early", "Start this work.")
	early.CancelOnWait = true
	var canceled []string
	r.env.OnSignalExternalWorkflow(mock.Anything, "requester", "", "seat-canceled", mock.Anything).Return(
		func(_, _, _, _ string, arg any) error {
			outcome := arg.(Outcome)
			g.Expect(outcome.Failure).To(BeEmpty())
			canceled = append(canceled, outcome.AssignmentID)
			return nil
		})

	r.assign(0, active)
	r.assign(time.Second, queued)
	r.assign(2*time.Second, work("other", "Add a total to the cart."))
	r.at(3*time.Second, func() { r.env.SignalWorkflow("cancel-assignment", early) })
	r.assign(4*time.Second, early)
	r.at(5*time.Second, func() { r.env.SignalWorkflow("cancel-assignment", queued) })
	r.assign(6*time.Second, queued)
	r.at(7*time.Second, func() { r.env.SignalWorkflow("cancel-assignment", active) })
	r.at(10*time.Second, func() {
		g.Expect(r.tasks()).To(HaveLen(2))
		g.Expect(r.tasks()[0].Status.State).To(Equal(a2a.TaskStateCanceled))
		g.Expect(r.tasks()[1].History[0].ID).To(Equal("other"))
		r.settle(a2a.TaskStateCompleted, "Done.")
	})
	g.Expect(r.open(SeatInput{Seat: builder})).To(Succeed())

	g.Expect(canceled).To(Equal([]string{"early", "queued", "active"}))
	g.Expect(r.replied()).To(HaveLen(1))
	g.Expect(r.replied()[0].outcome.AssignmentID).To(Equal("other"))
}

func TestInboxCancelsAnAcceptedSendWhoseResponseWasLost(t *testing.T) {
	g := NewWithT(t)
	r := newRun(newBench(t))
	r.notices()
	owned := work("owned", "Do the work.")
	owned.CancelOnWait = true
	r.kagent.LoseNextResponses(codes.Unavailable)
	var acknowledged bool
	r.env.OnSignalExternalWorkflow(mock.Anything, "requester", "", canceledSignal, mock.Anything).Return(
		func(_, _, _, _ string, arg any) error {
			g.Expect(arg).To(Equal(Outcome{AssignmentID: owned.ID}))
			acknowledged = true
			return nil
		})
	r.assign(0, owned)
	r.at(time.Second, func() {
		g.Expect(r.tasks()).To(HaveLen(1), "kagent accepted the work before the reply was lost")
		r.env.SignalWorkflow(cancelSignal, owned)
	})
	r.at(3*time.Second, func() {
		g.Expect(acknowledged).To(BeTrue())
		g.Expect(r.tasks()).To(HaveLen(1))
		g.Expect(r.tasks()[0].Status.State).To(Equal(a2a.TaskStateCanceled))
	})
	g.Expect(r.open(SeatInput{Seat: builder})).To(Succeed())
}

func TestInboxGivesUpASeatWhoseTaskGetsNoAnswer(t *testing.T) {
	g := NewWithT(t)
	r := newRun(newBench(t))
	r.notices()

	r.assign(0, work("assignment-1", "Rename the package."))
	r.assign(0, work("assignment-2", "Add a total to the cart."))
	r.settleAt(10*time.Second, a2a.TaskStateInputRequired, "Rename it to what?")
	r.at(answerTimeout, func() {
		g.Expect(r.tasks()).To(HaveLen(1), "the seat is kept for the answer")
	})
	r.at(answerTimeout+20*time.Second, func() {
		g.Expect(r.tasks()).To(HaveLen(2), "the work that waited takes the seat")
		g.Expect(r.tasks()[0].Status.State).To(Equal(a2a.TaskStateCanceled), "which ends the task nobody answered")
		r.settle(a2a.TaskStateCompleted, "The cart shows a total.")
	})
	g.Expect(r.open(SeatInput{Seat: builder})).To(Succeed())

	g.Expect(r.replied()).To(HaveLen(2))
	g.Expect(r.replied()[0].outcome.State).To(Equal(kagent.TaskInputRequired))
	g.Expect(r.replied()[1]).To(Equal(reply{to: "requester", after: answerTimeout + 20*time.Second, outcome: Outcome{
		AssignmentID: "assignment-2", SessionID: r.session, TaskID: r.taskID(1),
		State: kagent.TaskCompleted, Text: "The cart shows a total.",
	}}))
}

func TestInboxTakesALateAnswer(t *testing.T) {
	g := NewWithT(t)
	b := newBench(t)

	earlier := newRun(b)
	earlier.assign(0, work("assignment-1", "Rename the package."))
	earlier.settleAt(10*time.Second, a2a.TaskStateInputRequired, "Rename it to what?")
	g.Expect(earlier.open(SeatInput{Seat: builder})).To(Succeed())
	g.Expect(earlier.replied()).To(HaveLen(1))
	g.Expect(earlier.lasted()).To(Equal(pollInterval+answerTimeout+idleTimeout),
		"the inbox stays open while it keeps the seat")
	g.Expect(b.tasks()[0].Status.State).To(Equal(a2a.TaskStateInputRequired), "the task waits as long as the seat has no other work")

	later := newRun(b)
	answer := work("assignment-2", "To cart.")
	answer.TaskID = later.taskID(0)
	later.assign(0, answer)
	later.settleAt(10*time.Second, a2a.TaskStateCompleted, "The package is named cart.")
	g.Expect(later.open(SeatInput{Seat: builder})).To(Succeed())

	g.Expect(later.tasks()).To(HaveLen(1))
	g.Expect(later.replied()).To(HaveLen(1))
	g.Expect(later.replied()[0].outcome).To(Equal(Outcome{
		AssignmentID: "assignment-2", SessionID: b.session, TaskID: later.taskID(0),
		State: kagent.TaskCompleted, Text: "The package is named cart.",
	}))
}

func TestInboxReportsAnAnswerThatHasNowhereToGo(t *testing.T) {
	g := NewWithT(t)
	r := newRun(newBench(t))
	r.notices()

	r.assign(0, work("assignment-1", "Do the work."))
	r.settleAt(10*time.Second, a2a.TaskStateCompleted, "Done.")
	r.at(20*time.Second, func() {
		answer := work("assignment-2", "An answer nobody asked for.")
		answer.TaskID = r.taskID(0)
		r.env.SignalWorkflow(assignSignal, answer)
	})
	g.Expect(r.open(SeatInput{Seat: builder})).To(Succeed())

	g.Expect(r.replied()).To(HaveLen(2))
	late := r.replied()[1]
	g.Expect(late.after).To(Equal(20*time.Second), "an answer kagent can never take is not tried again")
	g.Expect(late.outcome.AssignmentID).To(Equal("assignment-2"))
	g.Expect(late.outcome.TaskID).To(Equal(r.taskID(0)))
	g.Expect(late.outcome.Failure).To(HavePrefix("the work did not reach the seat: kagent rejected the work"))
	g.Expect(r.tasks()[0].History).To(HaveLen(1))
}

func TestInboxTakesARepeatedDeliveryOnce(t *testing.T) {
	g := NewWithT(t)
	r := newRun(newBench(t))
	r.notices()

	assignment := work("assignment-1", "Do the work.")
	r.assign(0, assignment)
	r.assign(0, assignment)             // while it waits for the seat
	r.assign(5*time.Second, assignment) // while the seat works on it
	r.settleAt(10*time.Second, a2a.TaskStateCompleted, "Done.")
	r.assign(2*time.Minute, assignment) // after it ended
	g.Expect(r.open(SeatInput{Seat: builder})).To(Succeed())

	g.Expect(r.tasks()).To(HaveLen(1))
	g.Expect(r.replied()).To(HaveLen(1))
	g.Expect(r.lasted()).To(Equal(2*time.Minute + idleTimeout))
}

func TestInboxIgnoresWhatIsNotAnAssignment(t *testing.T) {
	g := NewWithT(t)
	r := newRun(newBench(t))

	r.at(0, func() { r.env.SignalWorkflow(assignSignal, "not an assignment") })
	r.at(0, func() { r.env.SignalWorkflow(assignSignal, Assignment{Seat: builder, Text: "No ID."}) })
	r.at(0, func() { r.env.SignalWorkflow(taskUpdatedSignal, "a-task-that-was-read-already") })
	r.assign(time.Minute, work("assignment-1", "Do the work."))
	r.settleAt(90*time.Second, a2a.TaskStateCompleted, "Done.")
	g.Expect(r.open(SeatInput{Seat: builder})).To(Succeed())

	g.Expect(r.tasks()).To(HaveLen(1))
	g.Expect(r.replied()).To(HaveLen(1))
	g.Expect(r.replied()[0].outcome.AssignmentID).To(Equal("assignment-1"))
	g.Expect(r.replied()[0].after).To(Equal(time.Minute+pollInterval), "old word of a task does not hurry a read")
}

func TestInboxGoesOnWhenAnOutcomeHasNoReader(t *testing.T) {
	g := NewWithT(t)
	r := newRun(newBench(t))
	r.notices()

	orphan := work("assignment-1", "Do the work.")
	orphan.ReplyTo = "gone"
	r.assign(0, orphan)
	r.assign(0, work("assignment-2", "Do more work."))
	r.settleAt(10*time.Second, a2a.TaskStateCompleted, "Done.")
	r.settleAt(20*time.Second, a2a.TaskStateCompleted, "Done as well.")
	g.Expect(r.open(SeatInput{Seat: builder})).To(Succeed())

	g.Expect(r.tasks()).To(HaveLen(2))
	g.Expect(r.replied()).To(HaveLen(1))
	g.Expect(r.replied()[0].outcome.AssignmentID).To(Equal("assignment-2"))
}

func TestInboxHandsOverWhenItsHistoryHasGrownLong(t *testing.T) {
	g := NewWithT(t)
	b := newBench(t)
	first, second := work("assignment-1", "Add a total to the cart."), work("assignment-2", "Show the total at checkout.")

	earlier := newRun(b)
	earlier.assign(0, first)
	earlier.assign(0, second)
	earlier.at(10*time.Second, func() { earlier.env.SetContinueAsNewSuggested(true) })
	var handOver *workflow.ContinueAsNewError
	g.Expect(errors.As(earlier.open(SeatInput{Seat: builder}), &handOver)).To(BeTrue(), "the inbox goes on as a new run")
	g.Expect(handOver.WorkflowType.Name).To(Equal(SeatWorkflowName))
	var state SeatInput
	g.Expect(converter.GetDefaultDataConverter().FromPayloads(handOver.Input, &state)).To(Succeed())
	g.Expect(state).To(Equal(SeatInput{
		Seat:     builder,
		Pending:  []Assignment{second},
		InFlight: &InFlight{Assignment: first, SessionID: b.session, TaskID: earlier.taskID(0)},
	}), "the new run takes over the task in flight and the assignments that wait")
	g.Expect(earlier.replied()).To(BeEmpty())

	// The task settles while no run waits for it.
	b.settle(a2a.TaskStateCompleted, "The cart shows a total.")

	later := newRun(b)
	later.settleAt(10*time.Second, a2a.TaskStateCompleted, "Checkout shows the total.")
	later.assign(20*time.Second, first) // a repeated delivery of work the earlier run took
	g.Expect(later.open(state)).To(Succeed())

	g.Expect(later.tasks()).To(HaveLen(2))
	g.Expect(later.replied()).To(Equal([]reply{
		{to: "requester", outcome: Outcome{
			AssignmentID: "assignment-1", SessionID: b.session, TaskID: later.taskID(0),
			State: kagent.TaskCompleted, Text: "The cart shows a total.",
		}},
		{to: "requester", after: pollInterval, outcome: Outcome{
			AssignmentID: "assignment-2", SessionID: b.session, TaskID: later.taskID(1),
			State: kagent.TaskCompleted, Text: "Checkout shows the total.",
		}},
	}), "a task that was handed over is read at once")
}

func TestInboxCarriesWhatItFinishedIntoTheNextRun(t *testing.T) {
	g := NewWithT(t)
	b := newBench(t)
	first, second := work("assignment-1", "Do the work."), work("assignment-2", "Do more work.")

	earlier := newRun(b)
	earlier.notices()
	earlier.assign(0, first)
	earlier.settleAt(10*time.Second, a2a.TaskStateCompleted, "Done.")
	earlier.at(20*time.Second, func() { earlier.env.SetContinueAsNewSuggested(true) })
	earlier.assign(30*time.Second, second)
	var handOver *workflow.ContinueAsNewError
	g.Expect(errors.As(earlier.open(SeatInput{Seat: builder}), &handOver)).To(BeTrue())
	var state SeatInput
	g.Expect(converter.GetDefaultDataConverter().FromPayloads(handOver.Input, &state)).To(Succeed())
	g.Expect(state.Pending).To(Equal([]Assignment{second}))
	g.Expect(state.InFlight).To(BeNil())
	g.Expect(state.Finished).To(HaveLen(1))
	g.Expect(state.Finished[0].ID).To(Equal("assignment-1"))
	g.Expect(state.Finished[0].At.Sub(earlier.opened)).To(Equal(10 * time.Second))

	g.Expect(recent(state.Finished, earlier.opened.Add(10*time.Second+idleTimeout))).To(BeEmpty(),
		"an inbox forgets what it finished once a repeated delivery cannot arrive any more")
}

func TestInboxCarriesTheSeatItKeepsIntoTheNextRun(t *testing.T) {
	g := NewWithT(t)
	b := newBench(t)
	second := work("assignment-2", "Add a total to the cart.")

	earlier := newRun(b)
	earlier.notices()
	earlier.assign(0, work("assignment-1", "Rename the package."))
	earlier.assign(0, second)
	earlier.at(5*time.Second, func() { earlier.env.SetContinueAsNewSuggested(true) })
	earlier.settleAt(10*time.Second, a2a.TaskStateInputRequired, "Rename it to what?")
	var handOver *workflow.ContinueAsNewError
	g.Expect(errors.As(earlier.open(SeatInput{Seat: builder}), &handOver)).To(BeTrue())
	var state SeatInput
	g.Expect(converter.GetDefaultDataConverter().FromPayloads(handOver.Input, &state)).To(Succeed())
	g.Expect(state.Pending).To(Equal([]Assignment{second}))
	g.Expect(state.Waiting).To(Equal(&Waiting{
		SessionID: b.session, TaskID: earlier.taskID(0), Since: earlier.opened.Add(10 * time.Second).UTC(),
	}))

	later := newRun(b)
	later.at(time.Minute, func() {
		g.Expect(later.tasks()).To(HaveLen(1), "the new run keeps the seat for the answer")
		answer := work("assignment-3", "To cart.")
		answer.TaskID = later.taskID(0)
		later.env.SignalWorkflow(assignSignal, answer)
	})
	later.settleAt(2*time.Minute, a2a.TaskStateCompleted, "The package is named cart.")
	later.settleAt(4*time.Minute, a2a.TaskStateCompleted, "The cart shows a total.")
	g.Expect(later.open(state)).To(Succeed())

	g.Expect(later.tasks()).To(HaveLen(2))
	g.Expect(later.replied()).To(HaveLen(2))
	g.Expect(later.replied()[0].outcome.AssignmentID).To(Equal("assignment-3"))
	g.Expect(later.replied()[1].outcome.AssignmentID).To(Equal("assignment-2"))
}

func TestInboxThatIsStopped(t *testing.T) {
	g := NewWithT(t)
	r := newRun(newBench(t))

	r.assign(0, work("assignment-1", "Do the work."))
	r.assign(0, work("assignment-2", "Do more work."))
	var task string
	r.at(10*time.Second, func() {
		task = r.taskID(0)
		r.env.CancelWorkflow()
	})
	err := r.open(SeatInput{Seat: builder})
	g.Expect(temporal.IsCanceledError(err)).To(BeTrue(), "the inbox ends as canceled, not %v", err)

	g.Expect(r.replied()).To(Equal([]reply{
		{to: "requester", after: 10 * time.Second, outcome: Outcome{
			AssignmentID: "assignment-1", SessionID: r.session, TaskID: task, Failure: stopped,
		}},
		{to: "requester", after: 10 * time.Second, outcome: Outcome{AssignmentID: "assignment-2", Failure: stopped}},
	}), "the workflows that wait for the seat are told")
	g.Expect(r.tasks()).To(HaveLen(1))
}

func TestStoppedInboxDrainsAnAcceptedOwnedSendAndAcknowledgesItsOwner(t *testing.T) {
	g := NewWithT(t)
	r := newRun(newBench(t))
	owned := work("owned", "Do the work.")
	owned.CancelOnWait = true
	r.kagent.LoseNextResponses(codes.Unavailable)

	r.env.OnSignalExternalWorkflow(mock.Anything, "requester", "", canceledSignal,
		Outcome{AssignmentID: owned.ID}).Return(nil).Once()
	r.assign(0, owned)
	r.at(time.Second, func() {
		g.Expect(r.tasks()).To(HaveLen(1), "kagent accepted the send before losing its response")
		r.env.CancelWorkflow()
		r.env.SignalWorkflow(cancelSignal, owned)
	})

	g.Expect(temporal.IsCanceledError(r.open(SeatInput{Seat: builder}))).To(BeTrue())
	g.Expect(r.tasks()).To(HaveLen(1))
	g.Expect(r.tasks()[0].Status.State).To(Equal(a2a.TaskStateCanceled))
	g.Expect(r.replied()).To(HaveLen(1))
	g.Expect(r.replied()[0].outcome).To(Equal(Outcome{AssignmentID: owned.ID, Failure: stopped}))
	r.env.AssertExpectations(t)
}

func TestInboxClosesAfterBeingIdle(t *testing.T) {
	g := NewWithT(t)
	r := newRun(newBench(t))

	g.Expect(r.open(SeatInput{Seat: builder})).To(Succeed())
	g.Expect(r.lasted()).To(Equal(idleTimeout))
	g.Expect(r.replied()).To(BeEmpty())
}

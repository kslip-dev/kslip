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
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"

	"github.com/a2aproject/a2a-go/v2/a2a"
	. "github.com/onsi/gomega"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/temporal"
	"google.golang.org/grpc/codes"

	"github.com/tflynn3/slipway/internal/kagent"
)

// work is an assignment for the bench's seat.
func work(id, text string) Assignment {
	return Assignment{ID: id, Seat: builder, Text: text, ReplyTo: "requester"}
}

func TestSendStartsATaskInTheSeatsSession(t *testing.T) {
	g := NewWithT(t)
	b := newBench(t)

	sent, err := b.activities.Send(context.Background(), work("assignment-1", "Add a total to the cart."))
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(sent.SessionID).To(Equal(b.session))
	g.Expect(sent.State).To(Equal(kagent.TaskWorking), "a send does not wait for the agent")

	tasks := b.tasks()
	g.Expect(tasks).To(HaveLen(1))
	g.Expect(string(tasks[0].ID)).To(Equal(sent.TaskID))
	g.Expect(tasks[0].History).To(HaveLen(1))
	g.Expect(tasks[0].History[0].ID).To(Equal("assignment-1"), "the assignment's ID is the message's ID")
	g.Expect(tasks[0].History[0].Parts[0].Text()).To(Equal("Add a total to the cart."))
}

func TestSendAsksForANoticeAtTheSeatsCallbackURL(t *testing.T) {
	g := NewWithT(t)
	b := newBench(t)
	notified := make(chan string, 1)
	worker := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, request *http.Request) {
		notified <- request.URL.Path
	}))
	defer worker.Close()

	b.activities.CallbackBaseURL = worker.URL + "/"
	_, err := b.activities.Send(context.Background(), work("assignment-1", "Do the work."))
	g.Expect(err).NotTo(HaveOccurred())
	b.settle(a2a.TaskStateCompleted, "Done.")
	g.Eventually(notified).Should(Receive(Equal("/a2a/callbacks/team-a/checkout-builder-0")))
}

func TestSendContinuesATaskThatWaitsForInput(t *testing.T) {
	g := NewWithT(t)
	b := newBench(t)
	ctx := context.Background()

	asked, err := b.activities.Send(ctx, work("assignment-1", "Rename the package."))
	g.Expect(err).NotTo(HaveOccurred())
	b.settle(a2a.TaskStateInputRequired, "Rename it to what?")

	reply := work("assignment-2", "To cart.")
	reply.TaskID = asked.TaskID
	answered, err := b.activities.Send(ctx, reply)
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(answered.TaskID).To(Equal(asked.TaskID))
	g.Expect(b.tasks()).To(HaveLen(1))
	g.Expect(b.tasks()[0].History).To(HaveLen(2))
}

// failure returns the application error an activity failed with.
func failure(g Gomega, err error) *temporal.ApplicationError {
	var application *temporal.ApplicationError
	g.Expect(errors.As(err, &application)).To(BeTrue(), "the activity fails with an application error, not %v", err)
	return application
}

func TestSendToASeatThatCannotTakeTheWork(t *testing.T) {
	ctx := context.Background()

	t.Run("no claim", func(t *testing.T) {
		g := NewWithT(t)
		b := newBench(t)
		b.remove()
		_, err := b.activities.Send(ctx, work("assignment-1", "Do the work."))
		failed := failure(g, err)
		g.Expect(failed.Type()).To(Equal(seatNotFound))
		g.Expect(failed.NonRetryable()).To(BeTrue(), "trying again does not help")
		g.Expect(failed.Message()).To(Equal("AgentClaim team-a/checkout-builder-0 does not exist"))
	})

	t.Run("an unbound claim", func(t *testing.T) {
		g := NewWithT(t)
		b := newBench(t)
		b.unbind()
		_, err := b.activities.Send(ctx, work("assignment-1", "Do the work."))
		failed := failure(g, err)
		g.Expect(failed.Type()).To(Equal(seatNotReady))
		g.Expect(failed.NonRetryable()).To(BeFalse(), "the claim binds again")
		g.Expect(failed.Message()).To(Equal("AgentClaim team-a/checkout-builder-0 is not bound"))
		g.Expect(b.tasks()).To(BeEmpty())
	})

	t.Run("a Session that runs another task", func(t *testing.T) {
		g := NewWithT(t)
		b := newBench(t)
		b.kagent.SetBusy(b.session, true)
		_, err := b.activities.Send(ctx, work("assignment-1", "Do the work."))
		failed := failure(g, err)
		g.Expect(failed.Type()).To(Equal(seatNotReady))
		g.Expect(failed.NonRetryable()).To(BeFalse())
		g.Expect(failed.Message()).To(ContainSubstring("cannot take a message while another task is unfinished"))
	})

	t.Run("a Session that is gone", func(t *testing.T) {
		g := NewWithT(t)
		b := newBench(t)
		b.kagent.Expire(b.session)
		_, err := b.activities.Send(ctx, work("assignment-1", "Do the work."))
		failed := failure(g, err)
		g.Expect(failed.Type()).To(Equal(seatNotReady))
		g.Expect(failed.NonRetryable()).To(BeFalse(), "the claim binds to another Session")
		g.Expect(failed.Message()).To(ContainSubstring("does not exist"))
	})

	t.Run("kagent out of reach", func(t *testing.T) {
		g := NewWithT(t)
		b := newBench(t)
		b.kagent.FailNext(codes.Unavailable)
		_, err := b.activities.Send(ctx, work("assignment-1", "Do the work."))
		g.Expect(err).To(HaveOccurred())
		var application *temporal.ApplicationError
		g.Expect(errors.As(err, &application)).To(BeFalse(), "an unclassified failure is tried again as it is")
	})
}

func TestSendAgainAfterALostResponse(t *testing.T) {
	g := NewWithT(t)
	b := newBench(t)
	ctx := context.Background()

	// The message reaches kagent and its response is lost on the way back.
	b.kagent.LoseNextResponses(codes.Unavailable)
	_, err := b.activities.Send(ctx, work("assignment-1", "Rename the package."))
	g.Expect(err).To(HaveOccurred())
	g.Expect(b.tasks()).To(HaveLen(1))

	// The agent has asked its question by the time the work is sent again.
	b.settle(a2a.TaskStateInputRequired, "Rename it to what?")
	asked, err := b.activities.Send(ctx, work("assignment-1", "Rename the package."))
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(b.tasks()).To(HaveLen(1), "the work is not sent a second time")
	g.Expect(asked.TaskID).To(Equal(string(b.tasks()[0].ID)))
	g.Expect(asked.State).To(Equal(kagent.TaskInputRequired), "the task the work started is left as it is")

	// The same happens to the answer.
	answer := work("assignment-2", "To cart.")
	answer.TaskID = asked.TaskID
	b.kagent.LoseNextResponses(codes.Unavailable)
	_, err = b.activities.Send(ctx, answer)
	g.Expect(err).To(HaveOccurred())
	g.Expect(b.tasks()[0].History).To(HaveLen(2))

	answered, err := b.activities.Send(ctx, answer)
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(answered.TaskID).To(Equal(asked.TaskID))
	g.Expect(answered.State).To(Equal(kagent.TaskWorking))
	g.Expect(b.tasks()[0].History).To(HaveLen(2), "the seat is not given the answer twice")
}

func TestSendEndsATaskThatWaitsForAnAnswerNobodyGives(t *testing.T) {
	g := NewWithT(t)
	b := newBench(t)
	ctx := context.Background()

	asked, err := b.activities.Send(ctx, work("assignment-1", "Rename the package."))
	g.Expect(err).NotTo(HaveOccurred())
	b.settle(a2a.TaskStateInputRequired, "Rename it to what?")

	sent, err := b.activities.Send(ctx, work("assignment-2", "Add a total to the cart."))
	g.Expect(err).NotTo(HaveOccurred(), "the seat is free for the work")
	g.Expect(sent.TaskID).NotTo(Equal(asked.TaskID))
	g.Expect(b.tasks()).To(HaveLen(2))
	g.Expect(b.tasks()[0].Status.State).To(Equal(a2a.TaskStateCanceled))
	g.Expect(b.tasks()[1].Status.State).To(Equal(a2a.TaskStateWorking))
}

func TestSendOfAnAnswerThatHasNowhereToGo(t *testing.T) {
	ctx := context.Background()

	t.Run("a task that has ended", func(t *testing.T) {
		g := NewWithT(t)
		b := newBench(t)
		done, err := b.activities.Send(ctx, work("assignment-1", "Do the work."))
		g.Expect(err).NotTo(HaveOccurred())
		b.settle(a2a.TaskStateCompleted, "Done.")

		answer := work("assignment-2", "An answer.")
		answer.TaskID = done.TaskID
		_, err = b.activities.Send(ctx, answer)
		failed := failure(g, err)
		g.Expect(failed.Type()).To(Equal(workRejected))
		g.Expect(failed.NonRetryable()).To(BeTrue())
		g.Expect(failed.Message()).To(ContainSubstring("kagent rejected the work"))
	})

	t.Run("a task of a Session that was replaced", func(t *testing.T) {
		g := NewWithT(t)
		b := newBench(t)
		asked, err := b.activities.Send(ctx, work("assignment-1", "Rename the package."))
		g.Expect(err).NotTo(HaveOccurred())
		b.settle(a2a.TaskStateInputRequired, "Rename it to what?")
		b.kagent.Expire(b.session)

		answer := work("assignment-2", "To cart.")
		answer.TaskID = asked.TaskID
		_, err = b.activities.Send(ctx, answer)
		failed := failure(g, err)
		g.Expect(failed.Type()).To(Equal(taskLost))
		g.Expect(failed.NonRetryable()).To(BeTrue())
		g.Expect(failed.Message()).To(Equal("task " + asked.TaskID + " was lost: it does not exist any more"))
	})
}

func TestCheck(t *testing.T) {
	g := NewWithT(t)
	b := newBench(t)
	ctx := context.Background()
	sent, err := b.activities.Send(ctx, work("assignment-1", "Do the work."))
	g.Expect(err).NotTo(HaveOccurred())

	checked, err := b.activities.Check(ctx, sent.SessionID, sent.TaskID)
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(checked).To(Equal(Checked{State: kagent.TaskWorking}))

	b.settle(a2a.TaskStateCompleted, "The cart shows a total.")
	checked, err = b.activities.Check(ctx, sent.SessionID, sent.TaskID)
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(checked).To(Equal(Checked{State: kagent.TaskCompleted, Text: "The cart shows a total."}))

	b.kagent.FailNext(codes.Unavailable)
	_, err = b.activities.Check(ctx, sent.SessionID, sent.TaskID)
	g.Expect(err).To(HaveOccurred(), "a failed read is tried again")

	b.kagent.Expire(b.session)
	checked, err = b.activities.Check(ctx, sent.SessionID, sent.TaskID)
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(checked).To(Equal(Checked{Lost: true}), "the task went with its Session")
}

// inboxes records the inboxes that assignments are delivered to.
type inboxes struct {
	mu        sync.Mutex
	delivered []delivery
	// err makes every delivery fail.
	err error
	// failed counts the deliveries that failed.
	failed int
}

// delivery is one call that signals an inbox, starting it when it is closed.
type delivery struct {
	workflowID string
	signal     string
	assignment Assignment
	options    client.StartWorkflowOptions
	workflow   any
	input      []any
}

func (i *inboxes) SignalWithStartWorkflow(_ context.Context, workflowID, signalName string, signalArg any,
	options client.StartWorkflowOptions, workflow any, workflowArgs ...any) (client.WorkflowRun, error) {
	i.mu.Lock()
	defer i.mu.Unlock()
	if i.err != nil {
		i.failed++
		return nil, i.err
	}
	i.delivered = append(i.delivered, delivery{
		workflowID: workflowID,
		signal:     signalName,
		assignment: signalArg.(Assignment),
		options:    options,
		workflow:   workflow,
		input:      workflowArgs,
	})
	return nil, nil
}

// deliveries returns the deliveries made so far.
func (i *inboxes) deliveries() []delivery {
	i.mu.Lock()
	defer i.mu.Unlock()
	return append([]delivery(nil), i.delivered...)
}

func TestDeliverPutsAnAssignmentIntoItsSeatsInbox(t *testing.T) {
	g := NewWithT(t)
	started := &inboxes{}
	activities := &Activities{Workflows: started}
	assignment := work("assignment-1", "Do the work.")

	g.Expect(activities.Deliver(context.Background(), assignment)).To(Succeed())
	g.Expect(started.deliveries()).To(ConsistOf(delivery{
		workflowID: "seat/team-a/checkout-builder-0",
		signal:     "assign",
		assignment: assignment,
		options:    client.StartWorkflowOptions{TaskQueue: "slipway"},
		workflow:   "Seat",
		input:      []any{SeatInput{Seat: builder}},
	}), "the inbox is opened when it is closed")

	started.err = errors.New("temporal is unreachable")
	g.Expect(activities.Deliver(context.Background(), assignment)).To(MatchError("temporal is unreachable"))
}

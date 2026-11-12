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

// Package seat sends work to seats and brings back its results.
//
// A seat is an AgentClaim. Its Session holds one unfinished task at a time,
// so each seat has an inbox: a Temporal workflow that takes assignments in
// the order they arrive, sends one to the seat's Session, waits until its
// task settles, and reports the outcome to whoever made the assignment. A
// task that settles waiting for an answer keeps the seat until the answer
// arrives.
package seat

import (
	"encoding/json"
	"errors"
	"time"

	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"

	"github.com/tflynn3/slipway/internal/kagent"
)

const (
	// TaskQueue is the Temporal task queue the Slipway worker serves.
	TaskQueue = "slipway"

	// SeatWorkflowName and AssignWorkflowName are the Temporal workflow types
	// of a seat's inbox and of a single assignment.
	SeatWorkflowName   = "Seat"
	AssignWorkflowName = "Assign"

	// activityPrefix starts the Temporal activity type of each of the
	// Activities.
	activityPrefix  = "Seat"
	deliverActivity = activityPrefix + "Deliver"
	sendActivity    = activityPrefix + "Send"
	checkActivity   = activityPrefix + "Check"

	// assignSignal carries an Assignment into a seat's inbox.
	assignSignal = "assign"
	// taskUpdatedSignal tells a seat's inbox that a task may have settled. It
	// carries the task's ID.
	taskUpdatedSignal = "task-updated"
	// outcomeSignal carries an Outcome back to the workflow that made the
	// assignment.
	outcomeSignal = "seat-outcome"

	// pollInterval is how long an inbox waits for word of a task before it
	// reads the task again.
	pollInterval = time.Minute
	// idleTimeout is how long an inbox stays open with nothing to do. The
	// next assignment opens it again.
	idleTimeout = 5 * time.Minute
	// deliverTimeout is how long putting an assignment into an inbox is
	// tried. It is shorter than idleTimeout, so a delivery that is repeated
	// reaches the inbox that took the first one.
	deliverTimeout = 2 * time.Minute
	// seatTimeout is how long an inbox waits for a seat that cannot take
	// work: one that is unbound, or busy with a task sent by someone else.
	seatTimeout = 30 * time.Minute
	// readTimeout is how long an inbox tries to read a task that kagent does
	// not return.
	readTimeout = 30 * time.Minute
	// answerTimeout is how long a task that waits for an answer keeps its
	// seat. After that the seat takes its next assignment, which ends the
	// task.
	answerTimeout = 30 * time.Minute

	// stopped is why an assignment failed when its inbox was canceled.
	stopped = "the seat's inbox was stopped before the work was done"
)

// Seat names an AgentClaim.
type Seat struct {
	Namespace string `json:"namespace"`
	Claim     string `json:"claim"`
}

// WorkflowID is the ID of the seat's inbox workflow.
func (s Seat) WorkflowID() string {
	return "seat/" + s.Namespace + "/" + s.Claim
}

// Assignment is one piece of work for a seat.
type Assignment struct {
	// ID identifies the assignment. It is also the ID of the message sent to
	// the seat, which is how a send whose response was lost is recognized.
	ID string `json:"id"`
	// Seat is the seat the work is for.
	Seat Seat `json:"seat"`
	// Text is what the seat is asked.
	Text string `json:"text"`
	// TaskID makes the assignment the answer to a task of the seat that waits
	// for one. Empty starts a task.
	TaskID string `json:"taskID,omitempty"`
	// ReplyTo is the ID of the workflow that receives the Outcome.
	ReplyTo string `json:"replyTo"`
}

// Outcome is how an assignment ended.
type Outcome struct {
	// AssignmentID is the ID of the assignment.
	AssignmentID string `json:"assignmentID"`
	// SessionID and TaskID identify the task that held the work.
	SessionID string `json:"sessionID,omitempty"`
	TaskID    string `json:"taskID,omitempty"`
	// State is the state the task settled in. It is empty when Failure is
	// set. A task that settled waiting for an answer keeps the seat for a
	// while: the seat takes answers, and no other work.
	State kagent.TaskState `json:"state,omitempty"`
	// Text is what the seat said.
	Text string `json:"text,omitempty"`
	// Data holds the seat's structured result.
	Data json.RawMessage `json:"data,omitempty"`
	// Failure says why the work did not reach the seat, or why its task was
	// lost. The work may have been done in part.
	Failure string `json:"failure,omitempty"`
}

// SeatInput starts a seat's inbox.
type SeatInput struct {
	Seat Seat `json:"seat"`
	// Pending, InFlight, Waiting and Finished are the state of an earlier run
	// of the inbox. A run whose history has grown long hands over to a new
	// one.
	Pending  []Assignment `json:"pending,omitempty"`
	InFlight *InFlight    `json:"inFlight,omitempty"`
	Waiting  *Waiting     `json:"waiting,omitempty"`
	Finished []Finished   `json:"finished,omitempty"`
}

// InFlight is an assignment the seat is working on, and the task that holds
// it.
type InFlight struct {
	Assignment Assignment `json:"assignment"`
	SessionID  string     `json:"sessionID"`
	TaskID     string     `json:"taskID"`
}

// Waiting is a task of the seat that waits for an answer, and keeps the
// seat for it.
type Waiting struct {
	SessionID string `json:"sessionID"`
	TaskID    string `json:"taskID"`
	// Since is when the task began to wait.
	Since time.Time `json:"since"`
}

// Finished records that an assignment ended.
type Finished struct {
	ID string    `json:"id"`
	At time.Time `json:"at"`
}

// Registry is the part of a Temporal worker that workflows and activities are
// registered with.
type Registry interface {
	RegisterWorkflowWithOptions(w any, options workflow.RegisterOptions)
	RegisterActivityWithOptions(a any, options activity.RegisterOptions)
}

// Register adds the workflows and activities of seat dispatch to a worker.
func Register(registry Registry, activities *Activities) {
	registry.RegisterWorkflowWithOptions(SeatWorkflow, workflow.RegisterOptions{Name: SeatWorkflowName})
	registry.RegisterWorkflowWithOptions(AssignWorkflow, workflow.RegisterOptions{Name: AssignWorkflowName})
	registry.RegisterActivityWithOptions(activities, activity.RegisterOptions{Name: activityPrefix})
}

// SeatWorkflow is the inbox of one seat. It works through assignments in the
// order they arrive, one at a time, and closes after it has been idle for a
// while. An assignment sent to a closed inbox opens it again.
func SeatWorkflow(ctx workflow.Context, input SeatInput) error {
	box := &inbox{
		seat:     input.Seat,
		pending:  input.Pending,
		inFlight: input.InFlight,
		waiting:  input.Waiting,
		finished: input.Finished,
		// The run that handed a task over may have missed word of it.
		unread:      input.InFlight != nil,
		assignments: workflow.GetSignalChannel(ctx, assignSignal),
		updates:     workflow.GetSignalChannel(ctx, taskUpdatedSignal),
	}
	return box.run(ctx)
}

// inbox is the state of a seat's inbox.
type inbox struct {
	seat Seat
	// pending holds the assignments that wait for the seat, oldest first.
	pending []Assignment
	// inFlight is the assignment the seat is working on.
	inFlight *InFlight
	// waiting is the task of the seat that waits for an answer. The seat
	// takes no other work while it does.
	waiting *Waiting
	// finished records the assignments that ended a short while ago.
	finished []Finished
	// unread means the task in flight is read without waiting for word of it.
	unread bool

	assignments workflow.ReceiveChannel
	updates     workflow.ReceiveChannel
}

func (b *inbox) run(ctx workflow.Context) error {
	for {
		b.collect(ctx)
		if ctx.Err() != nil {
			b.stop(ctx)
			return ctx.Err()
		}
		next := b.next()
		switch {
		case b.inFlight == nil && b.waiting == nil && next < 0:
			if arrives(ctx, b.assignments, idleTimeout) || ctx.Err() != nil {
				continue
			}
			b.discardNotices()
			return nil
		case workflow.GetInfo(ctx).GetContinueAsNewSuggested():
			return workflow.NewContinueAsNewError(ctx, SeatWorkflowName, SeatInput{
				Seat:     b.seat,
				Pending:  b.pending,
				InFlight: b.inFlight,
				Waiting:  b.waiting,
				Finished: recent(b.finished, workflow.Now(ctx)),
			})
		case b.inFlight != nil:
			b.await(ctx)
		case next >= 0:
			b.send(ctx, next)
		default:
			b.hold(ctx)
		}
	}
}

// arrives blocks until the channel holds a value, the time allowed runs out,
// or the workflow is canceled. It reports whether the channel holds a value.
func arrives(ctx workflow.Context, channel workflow.ReceiveChannel, within time.Duration) bool {
	timerCtx, stopTimer := workflow.WithCancel(ctx)
	defer stopTimer()
	timer := workflow.NewTimer(timerCtx, within)
	_ = workflow.Await(ctx, func() bool { return channel.Len() > 0 || timer.IsReady() })
	return channel.Len() > 0
}

// collect takes in what has arrived.
func (b *inbox) collect(ctx workflow.Context) {
	for {
		var assignment Assignment
		if !b.assignments.ReceiveAsync(&assignment) {
			break
		}
		b.accept(ctx, assignment)
	}
	if b.inFlight == nil {
		// Word that arrives with no task in flight is about a task that was
		// read already.
		b.discardNotices()
	}
}

func (b *inbox) discardNotices() {
	for b.updates.ReceiveAsync(nil) {
	}
}

// accept queues an assignment. A delivery whose answer was lost is made
// again, so an assignment the inbox holds, or finished a short while ago, is
// not queued a second time.
func (b *inbox) accept(ctx workflow.Context, assignment Assignment) {
	if assignment.ID == "" || assignment.ReplyTo == "" {
		workflow.GetLogger(ctx).Warn("Ignoring an assignment that names no ID or no workflow to reply to")
		return
	}
	if b.inFlight != nil && b.inFlight.Assignment.ID == assignment.ID {
		return
	}
	for _, queued := range b.pending {
		if queued.ID == assignment.ID {
			return
		}
	}
	for _, done := range b.finished {
		if done.ID == assignment.ID {
			return
		}
	}
	b.pending = append(b.pending, assignment)
}

// next returns the position of the pending assignment the seat takes next,
// or -1 when it takes none. A seat kept for an answer takes answers only.
func (b *inbox) next() int {
	for position, assignment := range b.pending {
		if b.waiting == nil || assignment.TaskID != "" {
			return position
		}
	}
	return -1
}

// send gives a pending assignment to the seat.
func (b *inbox) send(ctx workflow.Context, position int) {
	next := b.pending[position]
	answers := b.waiting != nil && b.waiting.TaskID == next.TaskID
	// A seat that cannot take the work is tried again until it does, or the
	// time allowed runs out.
	options := workflow.ActivityOptions{
		StartToCloseTimeout:    time.Minute,
		ScheduleToCloseTimeout: seatTimeout,
		RetryPolicy: &temporal.RetryPolicy{
			InitialInterval:    2 * time.Second,
			BackoffCoefficient: 2,
			MaximumInterval:    30 * time.Second,
		},
	}
	var sent Sent
	err := workflow.ExecuteActivity(workflow.WithActivityOptions(ctx, options), sendActivity, next).Get(ctx, &sent)
	if ctx.Err() != nil {
		// The inbox was stopped, and the assignment ends with the others.
		return
	}
	b.pending = append(b.pending[:position:position], b.pending[position+1:]...)

	held := InFlight{Assignment: next, SessionID: sent.SessionID, TaskID: sent.TaskID}
	switch {
	case err != nil:
		var failed *temporal.ApplicationError
		if answers && errors.As(err, &failed) && failed.NonRetryable() {
			// The task cannot be answered any more.
			b.waiting = nil
		}
		b.finish(ctx, next, Outcome{
			AssignmentID: next.ID,
			TaskID:       next.TaskID,
			Failure:      "the work did not reach the seat: " + cause(err),
		})
	default:
		if answers {
			// The task took its answer and waits no more.
			b.waiting = nil
		}
		if sent.State.Settled() {
			b.settle(ctx, held, sent.State, sent.Text, sent.Data)
			return
		}
		b.inFlight = &held
	}
}

// await waits for word of the task in flight, reads the task, and finishes
// its assignment once the task has settled.
func (b *inbox) await(ctx workflow.Context) {
	if !b.unread {
		// kagent says when the task settles. The timer covers a notice that
		// never arrives.
		arrives(ctx, b.updates, pollInterval)
	}
	b.unread = false
	// One read answers every notice that has arrived.
	b.discardNotices()
	if ctx.Err() != nil {
		return
	}

	options := workflow.ActivityOptions{
		StartToCloseTimeout:    time.Minute,
		ScheduleToCloseTimeout: readTimeout,
		RetryPolicy: &temporal.RetryPolicy{
			InitialInterval:    2 * time.Second,
			BackoffCoefficient: 2,
			MaximumInterval:    30 * time.Second,
		},
	}
	current := *b.inFlight
	var checked Checked
	err := workflow.ExecuteActivity(workflow.WithActivityOptions(ctx, options), checkActivity,
		current.SessionID, current.TaskID).Get(ctx, &checked)
	if ctx.Err() != nil {
		return
	}

	outcome := Outcome{AssignmentID: current.Assignment.ID, SessionID: current.SessionID, TaskID: current.TaskID}
	switch {
	case err != nil:
		outcome.Failure = "the task could not be read: " + cause(err)
	case checked.Lost:
		outcome.Failure = "the task was lost: the seat's Session was replaced while it ran"
	case !checked.State.Settled():
		return
	default:
		b.inFlight = nil
		b.settle(ctx, current, checked.State, checked.Text, checked.Data)
		return
	}
	b.inFlight = nil
	b.finish(ctx, current.Assignment, outcome)
}

// settle finishes an assignment whose task has settled. A task that settled
// waiting for an answer keeps the seat.
func (b *inbox) settle(ctx workflow.Context, settled InFlight, state kagent.TaskState, text string, data json.RawMessage) {
	if state.Waiting() {
		b.waiting = &Waiting{SessionID: settled.SessionID, TaskID: settled.TaskID, Since: workflow.Now(ctx)}
	}
	b.finish(ctx, settled.Assignment, Outcome{
		AssignmentID: settled.Assignment.ID,
		SessionID:    settled.SessionID,
		TaskID:       settled.TaskID,
		State:        state,
		Text:         text,
		Data:         data,
	})
}

// hold keeps the seat for the answer its task waits for, until an assignment
// arrives or the task has kept the seat long enough. The seat then takes its
// next assignment, and sending that ends the task.
func (b *inbox) hold(ctx workflow.Context) {
	left := answerTimeout - workflow.Now(ctx).Sub(b.waiting.Since)
	if left > 0 && (arrives(ctx, b.assignments, left) || ctx.Err() != nil) {
		return
	}
	b.waiting = nil
}

// finish reports how an assignment ended to the workflow that made it.
func (b *inbox) finish(ctx workflow.Context, assignment Assignment, outcome Outcome) {
	now := workflow.Now(ctx)
	b.finished = append(recent(b.finished, now), Finished{ID: assignment.ID, At: now})

	// An inbox that was stopped still says how its assignments ended.
	reply, _ := workflow.NewDisconnectedContext(ctx)
	err := workflow.SignalExternalWorkflow(reply, assignment.ReplyTo, "", outcomeSignal, outcome).Get(reply, nil)
	if err != nil {
		// The workflow that made the assignment may be gone; its outcome then
		// has no reader.
		workflow.GetLogger(ctx).Info("Assignment outcome has no reader",
			"assignment", assignment.ID, "replyTo", assignment.ReplyTo, "error", err)
	}
}

// stop ends every assignment of an inbox that was canceled.
func (b *inbox) stop(ctx workflow.Context) {
	if current := b.inFlight; current != nil {
		b.inFlight = nil
		b.finish(ctx, current.Assignment, Outcome{
			AssignmentID: current.Assignment.ID,
			SessionID:    current.SessionID,
			TaskID:       current.TaskID,
			Failure:      stopped,
		})
	}
	pending := b.pending
	b.pending = nil
	for _, assignment := range pending {
		b.finish(ctx, assignment, Outcome{AssignmentID: assignment.ID, TaskID: assignment.TaskID, Failure: stopped})
	}
}

// recent returns the records of the assignments that ended within idleTimeout
// of now. A repeated delivery arrives sooner than that after the first, and
// an inbox with nothing else to do stays open that long, so a repeated
// delivery always finds the record of the first.
func recent(finished []Finished, now time.Time) []Finished {
	var kept []Finished
	for _, done := range finished {
		if now.Sub(done.At) < idleTimeout {
			kept = append(kept, done)
		}
	}
	return kept
}

// cause returns the message of the error an activity failed with.
func cause(err error) string {
	if application, ok := errors.AsType[*temporal.ApplicationError](err); ok {
		return application.Message()
	}
	return err.Error()
}

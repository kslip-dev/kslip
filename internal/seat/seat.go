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
	"slices"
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
	activityPrefix              = "Seat"
	deliverActivity             = activityPrefix + "Deliver"
	deliverCancellationActivity = activityPrefix + "DeliverCancellation"
	sendActivity                = activityPrefix + "Send"
	checkActivity               = activityPrefix + "Check"
	stopTaskActivity            = activityPrefix + "StopTask"

	// assignSignal carries an Assignment into a seat's inbox.
	assignSignal = "assign"
	// cancelSignal carries the Assignment the caller is stopping.
	cancelSignal = "cancel-assignment"
	// taskUpdatedSignal tells a seat's inbox that a task may have settled. It
	// carries the task's ID.
	taskUpdatedSignal = "task-updated"
	// outcomeSignal carries an Outcome back to the workflow that made the
	// assignment.
	outcomeSignal = "seat-outcome"
	// canceledSignal carries the inbox's acknowledgment to the caller.
	canceledSignal = "seat-canceled"
	// ownedDispatchChange versions the first use of the owned seat protocol.
	ownedDispatchChange = "seat-owned-dispatch"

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
	// stopTaskTimeout bounds retries when kagent does not confirm cancellation.
	stopTaskTimeout = 2 * time.Minute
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
	// CancelOnWait ends a task that waits for input before reporting its
	// outcome to a caller that cannot answer.
	CancelOnWait bool `json:"cancelOnWait,omitempty"`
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
	// StopFailure says why an owned task could not be stopped.
	StopFailure string `json:"stopFailure,omitempty"`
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
	// StopFailure is repeated if the caller also requests cancellation.
	StopFailure string `json:"stopFailure,omitempty"`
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
		unread:        input.InFlight != nil,
		assignments:   workflow.GetSignalChannel(ctx, assignSignal),
		updates:       workflow.GetSignalChannel(ctx, taskUpdatedSignal),
		cancellations: workflow.GetSignalChannel(ctx, cancelSignal),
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

	assignments   workflow.ReceiveChannel
	updates       workflow.ReceiveChannel
	cancellations workflow.ReceiveChannel
}

func (b *inbox) run(ctx workflow.Context) error {
	for {
		b.collect(ctx)
		if ctx.Err() != nil {
			b.stop(ctx)
			return ctx.Err()
		}
		b.collectCancellations(ctx, nil)
		next := b.next()
		switch {
		case b.inFlight == nil && b.waiting == nil && next < 0:
			if b.arrives(ctx, b.assignments, idleTimeout) || ctx.Err() != nil {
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

// arrives waits for a notice or owned cancellation until the timer expires.
func (b *inbox) arrives(ctx workflow.Context, channel workflow.ReceiveChannel, within time.Duration) bool {
	timerCtx, stopTimer := workflow.WithCancel(ctx)
	defer stopTimer()
	timer := workflow.NewTimer(timerCtx, within)
	for {
		if err := workflow.Await(ctx, func() bool {
			return channel.Len() > 0 || b.cancellations.Len() > 0 || timer.IsReady()
		}); err != nil {
			return false
		}
		if b.cancellationArrived(ctx) || channel.Len() > 0 {
			return true
		}
		if timer.IsReady() {
			return false
		}
	}
}

func ownedDispatch(ctx workflow.Context) bool {
	// Mark the protocol on first use so an inbox opened by an older worker
	// can adopt it without closing or discarding its queued work.
	return workflow.GetVersion(ctx, ownedDispatchChange, workflow.DefaultVersion, 1) == 1
}

func (b *inbox) cancellationArrived(ctx workflow.Context) bool {
	if b.cancellations.Len() == 0 {
		return false
	}
	if ownedDispatch(ctx) {
		return true
	}
	// An older worker ignored these signals. Replaying that behavior leaves
	// the existing timer and pending activities in place.
	for b.cancellations.ReceiveAsync(nil) {
	}
	return false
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

// collectCancellations stops queued and running assignments. A request for an
// assignment whose activity is in progress is passed to the caller so it can
// finish or interrupt that activity first.
func (b *inbox) collectCancellations(ctx workflow.Context, busy *Assignment) bool {
	for ctx.Err() == nil && b.cancellationArrived(ctx) {
		var request Assignment
		if !b.cancellations.ReceiveAsync(&request) {
			break
		}
		if request.ID == "" || request.ReplyTo == "" || !request.CancelOnWait {
			continue
		}
		if busy != nil && sameAssignment(*busy, request) {
			return true
		}
		b.cancelAssignment(ctx, request)
	}
	return false
}

func sameAssignment(owned, request Assignment) bool {
	return owned.CancelOnWait && owned.ID == request.ID && owned.ReplyTo == request.ReplyTo
}

func (b *inbox) cancelAssignment(ctx workflow.Context, request Assignment) {
	if current := b.inFlight; current != nil && sameAssignment(current.Assignment, request) {
		b.inFlight = nil
		b.acknowledgeCancellation(ctx, request, stopTask(ctx, *current))
		return
	}
	for _, finished := range b.finished {
		if finished.ID == request.ID {
			b.signal(ctx, request, canceledSignal, Outcome{AssignmentID: request.ID, Failure: finished.StopFailure})
			return
		}
	}
	if index := slices.IndexFunc(b.pending, func(queued Assignment) bool { return sameAssignment(queued, request) }); index >= 0 {
		b.pending = slices.Delete(b.pending, index, index+1)
	}
	// Remember the cancellation even if the original delivery is still on
	// its way. Any retry of that delivery reaches this inbox before it closes.
	b.acknowledgeCancellation(ctx, request, "")
}

func (b *inbox) acknowledgeCancellation(ctx workflow.Context, assignment Assignment, failure string) {
	b.record(ctx, assignment.ID, failure)
	b.signal(ctx, assignment, canceledSignal, Outcome{AssignmentID: assignment.ID, Failure: failure})
}

// interrupted waits for an activity while letting the inbox process other
// cancellation requests. It leaves cancellation of the active assignment to
// the caller, which knows whether the activity might have sent work to kagent.
func (b *inbox) interrupted(ctx workflow.Context, future workflow.Future, assignment Assignment) bool {
	for {
		if b.collectCancellations(ctx, &assignment) {
			return true
		}
		if future.IsReady() || workflow.Await(ctx, func() bool {
			return future.IsReady() || b.cancellations.Len() > 0
		}) != nil {
			return false
		}
	}
}

func stopTask(ctx workflow.Context, task InFlight) string {
	cleanup, done := workflow.NewDisconnectedContext(ctx)
	defer done()
	cleanup = workflow.WithActivityOptions(cleanup, workflow.ActivityOptions{
		StartToCloseTimeout:    time.Minute,
		ScheduleToCloseTimeout: stopTaskTimeout,
		RetryPolicy: &temporal.RetryPolicy{
			InitialInterval: 2 * time.Second,
			MaximumInterval: 10 * time.Second,
		},
	})
	if err := workflow.ExecuteActivity(cleanup, stopTaskActivity, task.Assignment, task.SessionID, task.TaskID).Get(cleanup, nil); err != nil {
		return "the task could not be canceled: " + cause(err)
	}
	return ""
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
	next.CancelOnWait = next.CancelOnWait && ownedDispatch(ctx)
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
	activityCtx, cancel := workflow.WithCancel(ctx)
	defer cancel()
	options.WaitForCancellation = next.CancelOnWait
	future := workflow.ExecuteActivity(workflow.WithActivityOptions(activityCtx, options), sendActivity, next)
	var sent Sent
	if b.interrupted(ctx, future, next) {
		cancel()
		// The send may have succeeded, including when its response was lost.
		// Wait for it before looking for the task by assignment ID.
		cleanup, done := workflow.NewDisconnectedContext(ctx)
		_ = future.Get(cleanup, &sent)
		done()
		b.removePending(next)
		b.acknowledgeCancellation(ctx, next, stopTask(ctx, InFlight{Assignment: next, SessionID: sent.SessionID, TaskID: sent.TaskID}))
		return
	}
	err := future.Get(ctx, &sent)
	if ctx.Err() != nil {
		if next.CancelOnWait && workflow.GetVersion(ctx, "seat-drain-owned-send", workflow.DefaultVersion, 1) == 1 {
			// The send may have reached kagent even when the activity failed.
			// Let shutdown stop it by task or assignment ID before replying.
			b.removePending(next)
			b.inFlight = &InFlight{Assignment: next, SessionID: sent.SessionID, TaskID: sent.TaskID}
		}
		return
	}
	b.removePending(next)

	held := InFlight{Assignment: next, SessionID: sent.SessionID, TaskID: sent.TaskID}
	switch {
	case err != nil:
		var failed *temporal.ApplicationError
		if answers && errors.As(err, &failed) && failed.NonRetryable() {
			// The task cannot be answered any more.
			b.waiting = nil
		}
		outcome := Outcome{
			AssignmentID: next.ID,
			TaskID:       next.TaskID,
			Failure:      "the work did not reach the seat: " + cause(err),
		}
		b.finishWithStop(ctx, held, outcome)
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

func (b *inbox) removePending(assignment Assignment) {
	index := slices.IndexFunc(b.pending, func(queued Assignment) bool { return queued.ID == assignment.ID })
	b.pending = slices.Delete(b.pending, index, index+1)
}

// await waits for word of the task in flight, reads the task, and finishes
// its assignment once the task has settled.
func (b *inbox) await(ctx workflow.Context) {
	if !b.unread {
		// kagent says when the task settles. The timer covers a notice that
		// never arrives.
		b.arrives(ctx, b.updates, pollInterval)
	}
	b.unread = false
	if b.cancellationArrived(ctx) {
		b.unread = true
		return
	}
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
	activityCtx, cancel := workflow.WithCancel(ctx)
	defer cancel()
	future := workflow.ExecuteActivity(workflow.WithActivityOptions(activityCtx, options), checkActivity, current.SessionID, current.TaskID)
	if b.interrupted(ctx, future, current.Assignment) {
		cancel()
		b.inFlight = nil
		b.acknowledgeCancellation(ctx, current.Assignment, stopTask(ctx, current))
		return
	}
	var checked Checked
	err := future.Get(ctx, &checked)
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
	if checked.Lost {
		b.finish(ctx, current.Assignment, outcome)
		return
	}
	b.finishWithStop(ctx, current, outcome)
}

// settle finishes an assignment whose task has settled. A task that waits
// keeps the seat when the caller can answer it.
func (b *inbox) settle(ctx workflow.Context, settled InFlight, state kagent.TaskState, text string, data json.RawMessage) {
	outcome := Outcome{
		AssignmentID: settled.Assignment.ID,
		SessionID:    settled.SessionID,
		TaskID:       settled.TaskID,
		State:        state,
		Text:         text,
		Data:         data,
	}
	if state.Waiting() && settled.Assignment.CancelOnWait && ownedDispatch(ctx) {
		b.finishWithStop(ctx, settled, outcome)
		return
	}
	if state.Waiting() {
		b.waiting = &Waiting{SessionID: settled.SessionID, TaskID: settled.TaskID, Since: workflow.Now(ctx)}
	}
	b.finish(ctx, settled.Assignment, outcome)
}

// hold keeps the seat for the answer its task waits for, until an assignment
// arrives or the task has kept the seat long enough. The seat then takes its
// next assignment, and sending that ends the task.
func (b *inbox) hold(ctx workflow.Context) {
	left := answerTimeout - workflow.Now(ctx).Sub(b.waiting.Since)
	if left > 0 && (b.arrives(ctx, b.assignments, left) || ctx.Err() != nil) {
		return
	}
	b.waiting = nil
}

// finish reports how an assignment ended to the workflow that made it.
func (b *inbox) finish(ctx workflow.Context, assignment Assignment, outcome Outcome) {
	b.record(ctx, assignment.ID, "")
	b.signal(ctx, assignment, outcomeSignal, outcome)
}

func (b *inbox) finishWithStop(ctx workflow.Context, task InFlight, outcome Outcome) {
	if task.Assignment.CancelOnWait && ownedDispatch(ctx) {
		outcome.StopFailure = stopTask(ctx, task)
	}
	b.record(ctx, task.Assignment.ID, outcome.StopFailure)
	b.signal(ctx, task.Assignment, outcomeSignal, outcome)
}

func (b *inbox) record(ctx workflow.Context, assignmentID, stopFailure string) {
	now := workflow.Now(ctx)
	b.finished = append(recent(b.finished, now), Finished{ID: assignmentID, At: now, StopFailure: stopFailure})
}

func (b *inbox) signal(ctx workflow.Context, assignment Assignment, signalName string, outcome Outcome) {
	// An inbox that was stopped still says how its assignments ended.
	reply, _ := workflow.NewDisconnectedContext(ctx)
	err := workflow.SignalExternalWorkflow(reply, assignment.ReplyTo, "", signalName, outcome).Get(reply, nil)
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
		b.finishWithStop(ctx, *current, Outcome{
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
	if b.cancellationArrived(ctx) && workflow.GetVersion(ctx, "seat-acknowledge-on-shutdown", workflow.DefaultVersion, 1) == 1 {
		// Owner cancellations can arrive while the inbox is shutting down.
		// The completed assignments now carry the result of stopping them.
		cleanup, done := workflow.NewDisconnectedContext(ctx)
		defer done()
		b.collectCancellations(cleanup, nil)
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

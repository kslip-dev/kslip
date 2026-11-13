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
	"fmt"
	"time"

	"github.com/google/uuid"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"
)

// Client sends work to seats from inside a workflow. A workflow makes one
// Client and uses it for every assignment.
type Client struct {
	// arrived holds the outcome of each assignment that is waited for, nil
	// until it arrives.
	arrived map[string]*Outcome
	// canceled holds acknowledgments from an inbox that stopped an assignment.
	canceled map[string]*Outcome
}

type stopError struct {
	cause error
}

func (e *stopError) Error() string { return e.cause.Error() }

func (e *stopError) Unwrap() error { return e.cause }

// StopFailure returns the error from a failed attempt to stop an assignment.
func StopFailure(err error) error {
	if failure, ok := errors.AsType[*stopError](err); ok {
		return failure
	}
	return nil
}

// NewClient returns a Client for the workflow of ctx. It starts reading the
// outcomes addressed to that workflow.
func NewClient(ctx workflow.Context) *Client {
	client := &Client{arrived: map[string]*Outcome{}, canceled: map[string]*Outcome{}}
	listen(ctx, outcomeSignal, client.arrived)
	listen(ctx, canceledSignal, client.canceled)
	return client
}

func listen(ctx workflow.Context, signal string, replies map[string]*Outcome) {
	channel := workflow.GetSignalChannel(ctx, signal)
	workflow.Go(ctx, func(ctx workflow.Context) {
		for {
			var outcome Outcome
			if !channel.Receive(ctx, &outcome) {
				return
			}
			if _, waitedFor := replies[outcome.AssignmentID]; waitedFor {
				replies[outcome.AssignmentID] = &outcome
			}
		}
	})
}

// Assign sends work to a seat and waits for its outcome. The seat takes the
// work after the assignments made before it. Canceling ctx gives up the wait;
// the seat keeps the work.
func (c *Client) Assign(ctx workflow.Context, seat Seat, text string) (Outcome, error) {
	return c.assign(ctx, Assignment{Seat: seat, Text: text})
}

// AssignOwned sends work for a caller that cannot answer questions. The
// inbox stops the task when it asks for an answer. Canceling ctx stops the
// assignment and waits for the inbox to confirm that it stopped.
func (c *Client) AssignOwned(ctx workflow.Context, seat Seat, text string) (Outcome, error) {
	outcome, err := c.assign(ctx, Assignment{Seat: seat, Text: text, CancelOnWait: true})
	if outcome.StopFailure != "" {
		return outcome, &stopError{cause: errors.New(outcome.StopFailure)}
	}
	return outcome, err
}

// Reply sends an answer to a task of a seat that waits for input, and waits
// for the outcome of the task going on.
func (c *Client) Reply(ctx workflow.Context, seat Seat, taskID, text string) (Outcome, error) {
	return c.assign(ctx, Assignment{Seat: seat, Text: text, TaskID: taskID})
}

func (c *Client) assign(ctx workflow.Context, assignment Assignment) (outcome Outcome, err error) {
	if assignment.CancelOnWait && ctx.Err() != nil {
		return Outcome{}, ctx.Err()
	}
	if err := workflow.SideEffect(ctx, func(workflow.Context) any { return uuid.NewString() }).Get(&assignment.ID); err != nil {
		return Outcome{}, err
	}
	assignment.ReplyTo = workflow.GetInfo(ctx).WorkflowExecution.ID
	c.arrived[assignment.ID] = nil
	defer delete(c.arrived, assignment.ID)
	if assignment.CancelOnWait {
		defer func() {
			if err == nil {
				return
			}
			// A delivery error can hide a successful signal to the seat.
			var stopErr error
			if c.arrived[assignment.ID] == nil {
				stopErr = c.stop(ctx, assignment)
			}
			// A new inbox can acknowledge the request after the old inbox
			// closes. Prefer a stop failure reported by the old inbox.
			if final := c.arrived[assignment.ID]; final != nil && final.StopFailure != "" {
				stopErr = errors.New(final.StopFailure)
			}
			if stopErr != nil {
				err = errors.Join(err, &stopError{cause: stopErr})
			}
		}()
	}

	deliver := deliveryActivities(ctx)
	if err := workflow.ExecuteActivity(deliver, deliverActivity, assignment).Get(ctx, nil); err != nil {
		return Outcome{}, err
	}

	if err := workflow.Await(ctx, func() bool { return c.arrived[assignment.ID] != nil }); err != nil {
		return Outcome{}, err
	}
	return *c.arrived[assignment.ID], nil
}

func (c *Client) stop(ctx workflow.Context, assignment Assignment) error {
	cleanup, done := workflow.NewDisconnectedContext(ctx)
	defer done()
	c.canceled[assignment.ID] = nil
	defer delete(c.canceled, assignment.ID)
	if err := workflow.ExecuteActivity(deliveryActivities(cleanup), deliverCancellationActivity, assignment).Get(cleanup, nil); err != nil {
		return fmt.Errorf("deliver seat cancellation: %w", err)
	}
	if c.canceled[assignment.ID] == nil {
		ok, err := workflow.AwaitWithTimeout(cleanup, stopTaskTimeout+2*time.Minute,
			func() bool { return c.canceled[assignment.ID] != nil })
		if err != nil {
			return err
		}
		if !ok {
			return errors.New("the seat did not confirm cancellation")
		}
	}
	if failure := c.canceled[assignment.ID].Failure; failure != "" {
		return errors.New(failure)
	}
	return nil
}

func deliveryActivities(ctx workflow.Context) workflow.Context {
	return workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
		StartToCloseTimeout:    30 * time.Second,
		ScheduleToCloseTimeout: deliverTimeout,
		RetryPolicy: &temporal.RetryPolicy{
			InitialInterval:    time.Second,
			BackoffCoefficient: 2,
			MaximumInterval:    10 * time.Second,
		},
	})
}

// AssignInput is one piece of work for a seat.
type AssignInput struct {
	// Seat is the seat the work is for.
	Seat Seat `json:"seat"`
	// Text is what the seat is asked.
	Text string `json:"text"`
	// TaskID continues a task of the seat that waits for input. Empty starts
	// a task.
	TaskID string `json:"taskID,omitempty"`
}

// AssignWorkflow sends one piece of work to a seat and returns its outcome.
// It is the way to reach a seat from outside a workflow.
func AssignWorkflow(ctx workflow.Context, input AssignInput) (Outcome, error) {
	return NewClient(ctx).assign(ctx, Assignment{Seat: input.Seat, Text: input.Text, TaskID: input.TaskID})
}

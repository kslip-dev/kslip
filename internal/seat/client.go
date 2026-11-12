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
}

// NewClient returns a Client for the workflow of ctx. It starts reading the
// outcomes addressed to that workflow.
func NewClient(ctx workflow.Context) *Client {
	client := &Client{arrived: map[string]*Outcome{}}
	channel := workflow.GetSignalChannel(ctx, outcomeSignal)
	workflow.Go(ctx, func(ctx workflow.Context) {
		for {
			var outcome Outcome
			if !channel.Receive(ctx, &outcome) {
				return
			}
			if _, waitedFor := client.arrived[outcome.AssignmentID]; waitedFor {
				client.arrived[outcome.AssignmentID] = &outcome
			}
		}
	})
	return client
}

// Assign sends work to a seat and waits for its outcome. The seat takes the
// work after the assignments made before it. Canceling ctx gives up the wait;
// the seat keeps the work.
func (c *Client) Assign(ctx workflow.Context, seat Seat, text string) (Outcome, error) {
	return c.assign(ctx, Assignment{Seat: seat, Text: text})
}

// Reply sends an answer to a task of a seat that waits for input, and waits
// for the outcome of the task going on.
func (c *Client) Reply(ctx workflow.Context, seat Seat, taskID, text string) (Outcome, error) {
	return c.assign(ctx, Assignment{Seat: seat, Text: text, TaskID: taskID})
}

func (c *Client) assign(ctx workflow.Context, assignment Assignment) (Outcome, error) {
	if err := workflow.SideEffect(ctx, func(workflow.Context) any { return uuid.NewString() }).Get(&assignment.ID); err != nil {
		return Outcome{}, err
	}
	assignment.ReplyTo = workflow.GetInfo(ctx).WorkflowExecution.ID
	c.arrived[assignment.ID] = nil
	defer delete(c.arrived, assignment.ID)

	deliver := workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
		StartToCloseTimeout:    30 * time.Second,
		ScheduleToCloseTimeout: deliverTimeout,
		RetryPolicy: &temporal.RetryPolicy{
			InitialInterval:    time.Second,
			BackoffCoefficient: 2,
			MaximumInterval:    10 * time.Second,
		},
	})
	if err := workflow.ExecuteActivity(deliver, deliverActivity, assignment).Get(ctx, nil); err != nil {
		return Outcome{}, err
	}

	if err := workflow.Await(ctx, func() bool { return c.arrived[assignment.ID] != nil }); err != nil {
		return Outcome{}, err
	}
	return *c.arrived[assignment.ID], nil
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

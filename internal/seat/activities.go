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
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"slices"
	"strings"

	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/temporal"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/types"
	kube "sigs.k8s.io/controller-runtime/pkg/client"

	slipwayv1alpha1 "github.com/tflynn3/slipway/api/v1alpha1"
	"github.com/tflynn3/slipway/internal/kagent"
)

// The types of the errors an activity fails with. The first two are tried
// again; the others are final.
const (
	// seatNotReady means the seat cannot take work at the moment: it is
	// unbound, or its Session cannot take a message while another task is
	// unfinished.
	seatNotReady = "SeatNotReady"
	// seatNotFound means the seat's AgentClaim does not exist.
	seatNotFound = "SeatNotFound"
	// taskLost means the task an assignment continues is gone, as when the
	// seat's Session was replaced.
	taskLost = "TaskLost"
	// workRejected means kagent can never accept the message.
	workRejected = "WorkRejected"
)

// callbackPath is where the worker receives kagent's notices that a task
// settled, followed by the seat's namespace and claim.
const callbackPath = "/a2a/callbacks/"

// Starter starts workflows and signals them. A Temporal client is one.
type Starter interface {
	SignalWithStartWorkflow(ctx context.Context, workflowID, signalName string, signalArg any,
		options client.StartWorkflowOptions, workflow any, workflowArgs ...any) (client.WorkflowRun, error)
}

// Activities are the steps of dispatch that reach outside a workflow.
type Activities struct {
	// Claims reads AgentClaims.
	Claims kube.Reader
	// Tasks sends work to Sessions, as the identity that owns them.
	Tasks kagent.Tasks
	// Workflows starts and signals seat inboxes.
	Workflows Starter
	// CallbackBaseURL is the URL at which kagent reaches the worker, as a
	// scheme and authority. Empty asks kagent for no notices, and inboxes
	// then learn of a settled task by reading it on a timer.
	CallbackBaseURL string
}

// Sent is the task an assignment started or continued.
type Sent struct {
	SessionID string           `json:"sessionID"`
	TaskID    string           `json:"taskID"`
	State     kagent.TaskState `json:"state"`
	Text      string           `json:"text,omitempty"`
	Data      json.RawMessage  `json:"data,omitempty"`
}

// Checked is the state of a task when it was read.
type Checked struct {
	State kagent.TaskState `json:"state,omitempty"`
	Text  string           `json:"text,omitempty"`
	Data  json.RawMessage  `json:"data,omitempty"`
	// Lost is set when the task does not exist any more, which is what
	// replacing a seat's Session does to the tasks in it.
	Lost bool `json:"lost,omitempty"`
}

// Deliver puts an assignment into its seat's inbox, opening the inbox when it
// is closed.
func (a *Activities) Deliver(ctx context.Context, assignment Assignment) error {
	_, err := a.Workflows.SignalWithStartWorkflow(ctx, assignment.Seat.WorkflowID(), assignSignal, assignment,
		client.StartWorkflowOptions{TaskQueue: TaskQueue}, SeatWorkflowName, SeatInput{Seat: assignment.Seat})
	return err
}

// DeliverCancellation asks an inbox to stop an assignment. A cancellation
// that precedes the assignment also prevents a repeated delivery from starting it.
func (a *Activities) DeliverCancellation(ctx context.Context, assignment Assignment) error {
	_, err := a.Workflows.SignalWithStartWorkflow(ctx, assignment.Seat.WorkflowID(), cancelSignal, assignment,
		client.StartWorkflowOptions{TaskQueue: TaskQueue}, SeatWorkflowName, SeatInput{Seat: assignment.Seat})
	return err
}

// Send delivers an assignment to the Session bound to its seat and returns
// the task that holds it, without waiting for the agent. An assignment is
// delivered once, however often it is sent.
func (a *Activities) Send(ctx context.Context, assignment Assignment) (Sent, error) {
	claim := &slipwayv1alpha1.AgentClaim{}
	key := types.NamespacedName{Namespace: assignment.Seat.Namespace, Name: assignment.Seat.Claim}
	err := a.Claims.Get(ctx, key, claim)
	switch {
	case apierrors.IsNotFound(err):
		return Sent{}, temporal.NewNonRetryableApplicationError(
			fmt.Sprintf("AgentClaim %s does not exist", key), seatNotFound, nil)
	case err != nil:
		return Sent{}, err
	}
	if claim.Status.Phase != slipwayv1alpha1.AgentClaimBound || claim.Status.Session == nil {
		return Sent{}, temporal.NewApplicationError(
			fmt.Sprintf("AgentClaim %s is not bound", key), seatNotReady)
	}
	session := claim.Status.Session.ID

	message := kagent.Message{
		ID:          assignment.ID,
		Text:        assignment.Text,
		TaskID:      assignment.TaskID,
		CallbackURL: a.callbackURL(assignment.Seat),
	}
	if assignment.TaskID == "" {
		if err := a.makeRoom(ctx, session, message); err != nil {
			return Sent{}, refused(key, assignment, err)
		}
	}
	task, err := a.Tasks.Send(ctx, session, message)
	if err != nil {
		return Sent{}, refused(key, assignment, err)
	}
	return sentFrom(task), nil
}

// makeRoom frees a Session for a message that starts a task. A Session
// takes no such message while one of its tasks waits for an answer. The
// seat's inbox sends one only when it keeps the seat for no answer, so a
// task that still waits is one nobody answers, and is canceled.
func (a *Activities) makeRoom(ctx context.Context, session string, message kagent.Message) error {
	waiting, err := a.Tasks.Waiting(ctx, session)
	if err != nil || waiting == nil {
		return err
	}
	if slices.Contains(waiting.Messages, message.ID) {
		// The task that waits is the one this message started when it was
		// sent before.
		return nil
	}
	_, err = a.Tasks.Cancel(ctx, session, waiting.ID)
	if errors.Is(err, kagent.ErrNotFound) {
		return nil
	}
	return err
}

// Check reads a task.
func (a *Activities) Check(ctx context.Context, sessionID, taskID string) (Checked, error) {
	task, err := a.Tasks.Get(ctx, sessionID, taskID)
	switch {
	case errors.Is(err, kagent.ErrNotFound):
		return Checked{Lost: true}, nil
	case err != nil:
		return Checked{}, err
	}
	return Checked{State: task.State, Text: task.Text, Data: task.Data}, nil
}

// StopTask ends an assignment's task if it still holds the Session. When a
// send lost its response, only a task that took the assignment's message may
// be canceled.
func (a *Activities) StopTask(ctx context.Context, assignment Assignment, sessionID, taskID string) error {
	if taskID == "" {
		session, task, err := a.accepted(ctx, assignment)
		if err != nil || task == "" {
			return err
		}
		sessionID, taskID = session, task
	}
	stopped, err := a.Tasks.Cancel(ctx, sessionID, taskID)
	switch {
	case errors.Is(err, kagent.ErrNotFound):
		return nil
	case err != nil:
		return err
	case !stopped.State.Settled() || stopped.State.Waiting():
		return fmt.Errorf("task %s is still in state %q after cancellation", taskID, stopped.State)
	default:
		return nil
	}
}

func (a *Activities) accepted(ctx context.Context, assignment Assignment) (sessionID, taskID string, err error) {
	claim := &slipwayv1alpha1.AgentClaim{}
	key := types.NamespacedName{Namespace: assignment.Seat.Namespace, Name: assignment.Seat.Claim}
	err = a.Claims.Get(ctx, key, claim)
	switch {
	case apierrors.IsNotFound(err):
		return "", "", nil
	case err != nil:
		return "", "", err
	case claim.Status.Session == nil:
		return "", "", nil
	}
	sessionID = claim.Status.Session.ID
	task, err := a.Tasks.Active(ctx, sessionID)
	switch {
	case errors.Is(err, kagent.ErrNotFound):
		return "", "", nil
	case err != nil:
		return "", "", err
	case task == nil || !slices.Contains(task.Messages, assignment.ID):
		return "", "", nil
	default:
		return sessionID, task.ID, nil
	}
}

// callbackURL is where kagent reports that a task of the seat settled.
func (a *Activities) callbackURL(seat Seat) string {
	if a.CallbackBaseURL == "" {
		return ""
	}
	return strings.TrimSuffix(a.CallbackBaseURL, "/") + callbackPath +
		url.PathEscape(seat.Namespace) + "/" + url.PathEscape(seat.Claim)
}

func sentFrom(task *kagent.Task) Sent {
	return Sent{SessionID: task.SessionID, TaskID: task.ID, State: task.State, Text: task.Text, Data: task.Data}
}

// refused turns a failed call into the error the activity fails with.
func refused(seat types.NamespacedName, assignment Assignment, err error) error {
	switch {
	case errors.Is(err, kagent.ErrBusy):
		// The next attempt finds the Session free.
		return temporal.NewApplicationErrorWithCause(
			fmt.Sprintf("the Session of AgentClaim %s cannot take a message while another task is unfinished", seat),
			seatNotReady, err)
	case errors.Is(err, kagent.ErrNotFound) && assignment.TaskID != "":
		return temporal.NewNonRetryableApplicationError(
			fmt.Sprintf("task %s was lost: it does not exist any more", assignment.TaskID), taskLost, err)
	case errors.Is(err, kagent.ErrNotFound):
		// The next attempt reads the claim again and finds it bound to
		// another Session.
		return temporal.NewApplicationErrorWithCause(
			fmt.Sprintf("the Session of AgentClaim %s does not exist", seat), seatNotReady, err)
	case errors.Is(err, kagent.ErrInvalid):
		return temporal.NewNonRetryableApplicationError(
			fmt.Sprintf("kagent rejected the work: %v", err), workRejected, err)
	default:
		return err
	}
}

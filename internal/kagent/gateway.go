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

package kagent

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/a2aproject/a2a-go/v2/a2a"
	"github.com/a2aproject/a2a-go/v2/a2aclient"
	kagenta2a "github.com/kagent-dev/kagent/go/api/a2a"
	kagentclient "github.com/kagent-dev/kagent/go/api/client"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// Gateway sends work to Sessions through kagent's A2A gateway.
type Gateway struct {
	gateway *kagentclient.GatewayClientSet
	timeout time.Duration
}

var _ Tasks = (*Gateway)(nil)

// NewGateway connects to the A2A gateway of the kagent control plane
// described by cfg. The connection is established on first use.
func NewGateway(cfg Config) (*Gateway, error) {
	if cfg.APIURL == "" {
		return nil, errors.New("kagent API URL is required")
	}
	timeout := cfg.Timeout
	if timeout <= 0 {
		timeout = DefaultTimeout
	}
	gateway, err := kagentclient.NewGateway(cfg.APIURL,
		kagentclient.WithGRPCDialOptions(
			grpc.WithPerRPCCredentials(identity{tokenFile: cfg.TokenFile, userID: cfg.UserID}),
		),
		kagentclient.WithGRPCTimeout(timeout),
	)
	if err != nil {
		return nil, fmt.Errorf("create kagent gateway client: %w", err)
	}
	return &Gateway{gateway: gateway, timeout: timeout}, nil
}

// Close releases the connection to kagent.
func (g *Gateway) Close() error {
	return g.gateway.Close()
}

// session returns an A2A client for a Session and a context bounded by the
// call timeout.
func (g *Gateway) session(ctx context.Context, sessionID string) (*a2aclient.Client, context.Context, context.CancelFunc, error) {
	ctx, cancel := context.WithTimeout(ctx, g.timeout)
	client, err := g.gateway.A2A.ForSession(ctx, sessionID)
	if err != nil {
		cancel()
		return nil, nil, nil, classifyTask("find session", err)
	}
	return client, ctx, cancel, nil
}

// Send implements Tasks.
func (g *Gateway) Send(ctx context.Context, sessionID string, message Message) (*Task, error) {
	client, ctx, cancel, err := g.session(ctx, sessionID)
	if err != nil {
		return nil, err
	}
	defer cancel()

	if message.TaskID != "" {
		// kagent takes a message that starts a task once, and returns the
		// task when the message is sent again. It keeps no such record of an
		// answer, which is found in the history of the task it answers.
		read, err := client.GetTask(ctx, &a2a.GetTaskRequest{ID: a2a.TaskID(message.TaskID)})
		if err != nil {
			return nil, classifyTask("get task", err)
		}
		answered, err := fromA2A(read)
		if err != nil {
			return nil, err
		}
		if slices.Contains(answered.Messages, message.ID) {
			return answered, nil
		}
	}

	sent := a2a.NewMessage(a2a.MessageRoleUser, a2a.NewTextPart(message.Text))
	sent.ID = message.ID
	sent.ContextID = sessionID
	sent.TaskID = a2a.TaskID(message.TaskID)
	config := &a2a.SendMessageConfig{ReturnImmediately: true}
	if message.CallbackURL != "" {
		config.PushConfig = &a2a.PushConfig{URL: message.CallbackURL}
	}
	result, err := client.SendMessage(ctx, &a2a.SendMessageRequest{Message: sent, Config: config})
	if err != nil {
		return nil, classifyTask("send message", err)
	}
	task, isTask := result.(*a2a.Task)
	if !isTask {
		return nil, fmt.Errorf("send message: kagent answered with %T, not a task", result)
	}
	return fromA2A(task)
}

// FindTaskByOpeningMessage implements Tasks.
func (g *Gateway) FindTaskByOpeningMessage(ctx context.Context, sessionID, messageID string) (*Task, error) {
	client, ctx, cancel, err := g.session(ctx, sessionID)
	if err != nil {
		return nil, err
	}
	defer cancel()

	request := &a2a.ListTasksRequest{ContextID: sessionID, PageSize: 100}
	for {
		page, err := client.ListTasks(ctx, request)
		if err != nil {
			return nil, classifyTask("list tasks", err)
		}
		for _, task := range page.Tasks {
			if task.ContextID != sessionID || len(task.History) == 0 || task.History[0].ID != messageID {
				continue
			}
			// ListTasks omits artifacts. Fetch only the matching task's result.
			found, err := client.GetTask(ctx, &a2a.GetTaskRequest{ID: task.ID, HistoryLength: new(0)})
			if err != nil {
				return nil, classifyTask("get task", err)
			}
			return fromA2A(found)
		}
		if page.NextPageToken == "" {
			return nil, nil
		}
		request.PageToken = page.NextPageToken
	}
}

// Get implements Tasks.
func (g *Gateway) Get(ctx context.Context, sessionID, taskID string) (*Task, error) {
	client, ctx, cancel, err := g.session(ctx, sessionID)
	if err != nil {
		return nil, err
	}
	defer cancel()

	task, err := client.GetTask(ctx, &a2a.GetTaskRequest{ID: a2a.TaskID(taskID), HistoryLength: new(0)})
	if err != nil {
		return nil, classifyTask("get task", err)
	}
	return fromA2A(task)
}

// Cancel implements Tasks.
func (g *Gateway) Cancel(ctx context.Context, sessionID, taskID string) (*Task, error) {
	client, ctx, cancel, err := g.session(ctx, sessionID)
	if err != nil {
		return nil, err
	}
	defer cancel()

	task, err := client.CancelTask(ctx, &a2a.CancelTaskRequest{ID: a2a.TaskID(taskID)})
	if err != nil {
		return nil, classifyTask("cancel task", err)
	}
	return fromA2A(task)
}

// fromA2A reduces an A2A task to what Slipway acts on.
func fromA2A(task *a2a.Task) (*Task, error) {
	data, err := structuredResult(task)
	if err != nil {
		return nil, fmt.Errorf("encode structured result of task %s: %w", task.ID, err)
	}
	result := &Task{ID: string(task.ID), SessionID: task.ContextID, Text: said(task), Data: data}
	for _, message := range task.History {
		result.Messages = append(result.Messages, message.ID)
	}
	switch task.Status.State {
	case a2a.TaskStateCompleted:
		result.State = TaskCompleted
	case a2a.TaskStateFailed:
		result.State = TaskFailed
		result.FailureMessage = statusText(task.Status)
	case a2a.TaskStateCanceled:
		result.State = TaskCanceled
	case a2a.TaskStateRejected:
		result.State = TaskRejected
		result.FailureMessage = statusText(task.Status)
	case a2a.TaskStateInputRequired:
		result.State = TaskInputRequired
	case a2a.TaskStateAuthRequired:
		result.State = TaskAuthRequired
	default:
		result.State = TaskWorking
	}
	return result, nil
}

// structuredResult prefers the latest kagent result over untyped A2A data.
// Parts with a kagent activity type do not provide result data.
func structuredResult(task *a2a.Task) (json.RawMessage, error) {
	var fallback any
	for _, artifact := range slices.Backward(task.Artifacts) {
		for _, part := range slices.Backward(artifact.Parts) {
			if _, typed := part.Metadata[kagenta2a.PartTypeMetadataKey]; typed {
				continue
			}
			data := part.Data()
			if data == nil {
				continue
			}
			if kagenta2a.IsStructuredOutputPart(part) {
				return json.Marshal(data)
			}
			if fallback == nil {
				fallback = data
			}
		}
	}
	if fallback == nil {
		return nil, nil
	}
	return json.Marshal(fallback)
}

// said gathers what the agent said in a task: the text of its artifacts, or
// of its status message when it produced none.
func said(task *a2a.Task) string {
	var text []string
	for _, artifact := range task.Artifacts {
		text = appendTextParts(text, artifact.Parts)
	}
	if len(text) == 0 {
		return statusText(task.Status)
	}
	return strings.Join(text, "\n")
}

func statusText(taskStatus a2a.TaskStatus) string {
	if taskStatus.Message == nil {
		return ""
	}
	return strings.Join(appendTextParts(nil, taskStatus.Message.Parts), "\n")
}

func appendTextParts(text []string, parts a2a.ContentParts) []string {
	for _, part := range parts {
		if value := part.Text(); value != "" {
			text = append(text, value)
		}
	}
	return text
}

// classifyTask turns a failed call into the outcome callers act on. Failures
// that call for an unchanged retry keep their original error.
func classifyTask(operation string, err error) error {
	var outcome error
	switch {
	case errors.Is(err, a2a.ErrTaskNotFound), status.Code(err) == codes.NotFound:
		outcome = ErrNotFound
	case errors.Is(err, a2a.ErrUnsupportedOperation), errors.Is(err, a2a.ErrTaskNotCancelable),
		status.Code(err) == codes.Aborted, status.Code(err) == codes.FailedPrecondition:
		// kagent reports a Session that cannot take a message at the moment
		// as an operation it does not support.
		outcome = ErrBusy
	case errors.Is(err, a2a.ErrInvalidRequest), errors.Is(err, a2a.ErrInvalidParams),
		status.Code(err) == codes.InvalidArgument:
		outcome = ErrInvalid
	case errors.Is(err, a2a.ErrUnauthenticated), errors.Is(err, a2a.ErrUnauthorized),
		status.Code(err) == codes.PermissionDenied, status.Code(err) == codes.Unauthenticated:
		outcome = ErrDenied
	default:
		return fmt.Errorf("%s: %w", operation, err)
	}
	return fmt.Errorf("%s: %w: %v", operation, outcome, err)
}

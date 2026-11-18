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

package fake

import (
	"bytes"
	"context"
	"encoding/json"
	"iter"
	"net/http"
	"slices"

	"github.com/a2aproject/a2a-go/v2/a2a"
	"github.com/a2aproject/a2a-go/v2/a2asrv"
	"github.com/google/uuid"
)

// task is one A2A task of a Session.
type task struct {
	api      *a2a.Task
	callback string
}

// gateway serves kagent's A2A gateway for the Server's Sessions. A message
// starts a task that stays in progress until the test settles it. A Session
// holds one task that has not ended: while the agent works on it the Session
// takes no message, and while it waits for an answer the Session takes only
// that answer.
type gateway struct {
	server *Server
}

var _ a2asrv.RequestHandler = gateway{}

// Tasks returns the tasks of a Session, oldest first.
func (s *Server) Tasks(sessionID string) []*a2a.Task {
	s.mu.Lock()
	defer s.mu.Unlock()
	var found []*a2a.Task
	for _, held := range s.tasks {
		if held.api.ContextID == sessionID {
			found = append(found, cloneTask(held.api))
		}
	}
	return found
}

// Settle moves a task to a state in which the agent has stopped working on
// it, records what the agent said, and calls the task's callback as kagent
// does.
func (s *Server) Settle(taskID string, state a2a.TaskState, said string) {
	s.SettleWithStatus(taskID, a2a.TaskStatus{State: state}, said)
}

// SettleWithStatus sets the terminal status separately from the artifact text.
func (s *Server) SettleWithStatus(taskID string, terminal a2a.TaskStatus, said string) {
	s.mu.Lock()
	var held *task
	for _, candidate := range s.tasks {
		if string(candidate.api.ID) == taskID {
			held = candidate
		}
	}
	if held == nil {
		s.mu.Unlock()
		return
	}
	held.api.Status = terminal
	if said != "" {
		held.api.Artifacts = []*a2a.Artifact{{ID: a2a.NewArtifactID(), Parts: a2a.ContentParts{a2a.NewTextPart(said)}}}
	}
	if session := s.sessions[held.api.ContextID]; session != nil {
		session.busy = false
	}
	settled := cloneTask(held.api)
	callback := held.callback
	s.mu.Unlock()

	notify(callback, settled)
}

// notify tells a task's callback that the task settled.
func notify(callback string, settled *a2a.Task) {
	if callback == "" {
		return
	}
	notice, _ := json.Marshal(map[string]any{"statusUpdate": map[string]any{
		"taskId": string(settled.ID), "contextId": settled.ContextID,
		"status": map[string]any{"state": string(settled.Status.State)},
	}})
	response, err := http.Post(callback, "application/json", bytes.NewReader(notice))
	if err == nil {
		_ = response.Body.Close()
	}
}

func cloneTask(source *a2a.Task) *a2a.Task {
	copied := *source
	copied.History = slices.Clone(source.History)
	copied.Artifacts = slices.Clone(source.Artifacts)
	return &copied
}

// SendMessage implements the A2A gateway.
func (g gateway) SendMessage(ctx context.Context, request *a2a.SendMessageRequest) (a2a.SendMessageResult, error) {
	s := g.server
	s.mu.Lock()
	defer s.mu.Unlock()
	message := request.Message
	if err := s.begin(ctx, Call{Method: "SendMessage", Subject: message.ID}); err != nil {
		return nil, err
	}
	session, err := s.live(message.ContextID)
	if err != nil {
		return nil, a2a.ErrTaskNotFound
	}

	var held *task
	switch {
	case message.TaskID != "":
		// An answer to a task that waits for one.
		for _, candidate := range s.tasks {
			if candidate.api.ID == message.TaskID && candidate.api.ContextID == message.ContextID {
				held = candidate
			}
		}
		switch {
		case held == nil:
			return nil, a2a.ErrTaskNotFound
		case held.api.Status.State.Terminal():
			return nil, a2a.NewError(a2a.ErrInvalidParams, "task in a terminal state")
		case session.busy:
			return nil, a2a.NewError(a2a.ErrUnsupportedOperation, "conflict")
		}
	case s.openedBy(message) != nil:
		// A message opens one task. Sending it again returns that task.
		return cloneTask(s.openedBy(message).api), nil
	case session.busy:
		return nil, a2a.NewError(a2a.ErrUnsupportedOperation, "conflict")
	case s.unended(message.ContextID) != nil:
		return nil, a2a.NewError(a2a.ErrUnsupportedOperation, "session already has an active task")
	}
	if held == nil {
		held = &task{api: &a2a.Task{ID: a2a.TaskID(uuid.NewString()), ContextID: message.ContextID}}
		s.tasks = append(s.tasks, held)
	}
	held.api.Status = a2a.TaskStatus{State: a2a.TaskStateWorking}
	held.api.History = append(held.api.History, message)
	if request.Config != nil && request.Config.PushConfig != nil {
		held.callback = request.Config.PushConfig.URL
	}
	session.busy = true

	if err := s.finish(); err != nil {
		return nil, err
	}
	return cloneTask(held.api), nil
}

// openedBy returns the task of the message's Session that the message opened.
func (s *Server) openedBy(message *a2a.Message) *task {
	for _, held := range s.tasks {
		if held.api.ContextID == message.ContextID && len(held.api.History) > 0 && held.api.History[0].ID == message.ID {
			return held
		}
	}
	return nil
}

// unended returns the task of a Session that has not ended.
func (s *Server) unended(sessionID string) *task {
	for _, held := range s.tasks {
		if held.api.ContextID == sessionID && !held.api.Status.State.Terminal() {
			return held
		}
	}
	return nil
}

// CancelTask implements the A2A gateway. A task that has ended is returned
// as it is.
func (g gateway) CancelTask(ctx context.Context, request *a2a.CancelTaskRequest) (*a2a.Task, error) {
	canceled, callback, err := g.server.cancel(ctx, request.ID)
	if err != nil {
		return nil, err
	}
	notify(callback, canceled)
	return canceled, nil
}

// cancel ends a task that has not ended. It returns the task, and the
// callback to tell of it when the call changed the task.
func (s *Server) cancel(ctx context.Context, id a2a.TaskID) (*a2a.Task, string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.begin(ctx, Call{Method: "CancelTask", Subject: string(id)}); err != nil {
		return nil, "", err
	}
	for _, held := range s.tasks {
		if held.api.ID != id {
			continue
		}
		session, err := s.live(held.api.ContextID)
		if err != nil {
			return nil, "", a2a.ErrTaskNotFound
		}
		if held.api.Status.State.Terminal() {
			return cloneTask(held.api), "", nil
		}
		held.api.Status = a2a.TaskStatus{State: a2a.TaskStateCanceled}
		session.busy = false
		return cloneTask(held.api), held.callback, nil
	}
	return nil, "", a2a.ErrTaskNotFound
}

// GetTask implements the A2A gateway.
func (g gateway) GetTask(ctx context.Context, request *a2a.GetTaskRequest) (*a2a.Task, error) {
	s := g.server
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.begin(ctx, Call{Method: "GetTask", Subject: string(request.ID)}); err != nil {
		return nil, err
	}
	for _, held := range s.tasks {
		if held.api.ID == request.ID {
			if _, err := s.live(held.api.ContextID); err != nil {
				return nil, a2a.ErrTaskNotFound
			}
			task := cloneTask(held.api)
			if limit := request.HistoryLength; limit != nil && *limit >= 0 && *limit < len(task.History) {
				task.History = task.History[len(task.History)-*limit:]
			}
			return task, nil
		}
	}
	return nil, a2a.ErrTaskNotFound
}

// ListTasks implements the A2A gateway. It lists the oldest tasks first.
func (g gateway) ListTasks(ctx context.Context, request *a2a.ListTasksRequest) (*a2a.ListTasksResponse, error) {
	s := g.server
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.begin(ctx, Call{Method: "ListTasks", Subject: request.ContextID}); err != nil {
		return nil, err
	}
	if _, err := s.live(request.ContextID); err != nil {
		return nil, a2a.ErrTaskNotFound
	}
	response := &a2a.ListTasksResponse{}
	afterCursor := request.PageToken == ""
	for _, held := range s.tasks {
		if held.api.ContextID != request.ContextID {
			continue
		}
		if request.Status != "" && held.api.Status.State != request.Status {
			continue
		}
		response.TotalSize++
		if !afterCursor {
			afterCursor = string(held.api.ID) == request.PageToken
			continue
		}
		if request.PageSize != 0 && len(response.Tasks) == request.PageSize {
			response.NextPageToken = string(response.Tasks[len(response.Tasks)-1].ID)
			continue
		}
		task := cloneTask(held.api)
		if !request.IncludeArtifacts {
			task.Artifacts = nil
		}
		response.Tasks = append(response.Tasks, task)
	}
	return response, nil
}

// The fake serves no other part of the A2A gateway.

func (gateway) SubscribeToTask(context.Context, *a2a.SubscribeToTaskRequest) iter.Seq2[a2a.Event, error] {
	return func(yield func(a2a.Event, error) bool) { yield(nil, a2a.ErrUnsupportedOperation) }
}

func (gateway) SendStreamingMessage(context.Context, *a2a.SendMessageRequest) iter.Seq2[a2a.Event, error] {
	return func(yield func(a2a.Event, error) bool) { yield(nil, a2a.ErrUnsupportedOperation) }
}

func (gateway) GetTaskPushConfig(context.Context, *a2a.GetTaskPushConfigRequest) (*a2a.PushConfig, error) {
	return nil, a2a.ErrUnsupportedOperation
}

func (gateway) ListTaskPushConfigs(context.Context, *a2a.ListTaskPushConfigRequest) (*a2a.ListTaskPushConfigResponse, error) {
	return nil, a2a.ErrUnsupportedOperation
}

func (gateway) CreateTaskPushConfig(context.Context, *a2a.PushConfig) (*a2a.PushConfig, error) {
	return nil, a2a.ErrUnsupportedOperation
}

func (gateway) DeleteTaskPushConfig(context.Context, *a2a.DeleteTaskPushConfigRequest) error {
	return a2a.ErrUnsupportedOperation
}

func (gateway) GetExtendedAgentCard(context.Context, *a2a.GetExtendedAgentCardRequest) (*a2a.AgentCard, error) {
	return nil, a2a.ErrUnsupportedOperation
}

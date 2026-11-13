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
)

// TaskState is the state of a task as far as Slipway acts on it.
type TaskState string

const (
	// TaskWorking means the agent has the task and has not finished with it.
	TaskWorking TaskState = "Working"
	// TaskCompleted means the agent finished the task.
	TaskCompleted TaskState = "Completed"
	// TaskFailed means the task ended in an error.
	TaskFailed TaskState = "Failed"
	// TaskCanceled means the task was canceled before it finished.
	TaskCanceled TaskState = "Canceled"
	// TaskRejected means the agent refused the task.
	TaskRejected TaskState = "Rejected"
	// TaskInputRequired means the agent waits for a reply before it goes on.
	TaskInputRequired TaskState = "InputRequired"
	// TaskAuthRequired means the agent waits for authorization before it goes
	// on.
	TaskAuthRequired TaskState = "AuthRequired"
)

// Settled reports whether the agent has stopped working on the task: it has
// finished with it, or it waits for whoever sent it.
func (s TaskState) Settled() bool {
	return s != TaskWorking
}

// Waiting reports whether the agent waits for whoever sent the task before
// it goes on. A Session takes no other work while one of its tasks waits.
func (s TaskState) Waiting() bool {
	return s == TaskInputRequired || s == TaskAuthRequired
}

// ErrInvalid means kagent rejected a message as one it can never accept:
// it answers a task that has ended, or names a callback kagent does not
// allow. Test for it with errors.Is.
var ErrInvalid = errors.New("kagent rejected the message")

// Task is the part of a kagent task Slipway reads.
type Task struct {
	// ID identifies the task.
	ID string
	// SessionID is the Session the task belongs to.
	SessionID string
	// State is the state of the task.
	State TaskState
	// Text is what the agent said in the task.
	Text string
	// Data holds the last structured result the agent returned.
	Data json.RawMessage
	// Messages holds the IDs of the messages the task has taken and given,
	// oldest first.
	Messages []string
}

// Message is a piece of work for a Session.
type Message struct {
	// ID identifies the message. A message is delivered once, however often
	// it is sent.
	ID string
	// Text is what the agent is asked.
	Text string
	// TaskID makes the message the answer to a task that waits for one. Empty
	// starts a task.
	TaskID string
	// CallbackURL is called by kagent when the task settles. Empty asks for
	// no call.
	CallbackURL string
}

// Tasks sends work to Sessions and reads its results, as the identity that
// owns the Sessions.
type Tasks interface {
	// Send delivers a message to a Session and returns its task without
	// waiting for the agent. A message that was delivered before is not
	// delivered again: Send returns the task that took it, so a caller that
	// cannot tell whether a Send took effect sends again. Send returns
	// ErrNotFound when the Session, or the task the message answers, does
	// not exist; ErrBusy when the Session cannot take the message while
	// another task is unfinished; and ErrInvalid when kagent can never
	// accept the message.
	Send(ctx context.Context, sessionID string, message Message) (*Task, error)
	// Get returns a task of a Session. It returns ErrNotFound when the
	// Session or the task does not exist.
	Get(ctx context.Context, sessionID, taskID string) (*Task, error)
	// Waiting returns the task of a Session that waits for an answer, or nil
	// when none does. It returns ErrNotFound when the Session does not exist.
	Waiting(ctx context.Context, sessionID string) (*Task, error)
	// Active returns the unfinished task of a Session, or nil when there is
	// none. It returns ErrNotFound when the Session does not exist.
	Active(ctx context.Context, sessionID string) (*Task, error)
	// Cancel ends a task of a Session and returns it. A task that has ended
	// is returned as it is. Cancel returns ErrNotFound when the Session or
	// the task does not exist.
	Cancel(ctx context.Context, sessionID, taskID string) (*Task, error)
}

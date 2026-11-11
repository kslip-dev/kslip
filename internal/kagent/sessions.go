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

// Package kagent is Slipway's view of the kagent control plane: the Session
// operations Slipway performs and the outcomes it distinguishes.
package kagent

import (
	"context"
	"errors"

	"k8s.io/apimachinery/pkg/types"
)

// SessionState is the condition of a Session as far as Slipway acts on it.
type SessionState string

const (
	// SessionCreating means kagent has accepted the Session and has not
	// finished creating its runtime. Repeating the create request drives it
	// forward.
	SessionCreating SessionState = "Creating"
	// SessionReady means the Session accepts work. Its runtime may be
	// suspended; kagent resumes it on the next interaction.
	SessionReady SessionState = "Ready"
	// SessionCrashed means the runtime crashed and Revert can restore it to
	// its last snapshot.
	SessionCrashed SessionState = "Crashed"
	// SessionFailed means the Session cannot accept work and no operation
	// restores it.
	SessionFailed SessionState = "Failed"
	// SessionDeleted means the Session is deleted or being deleted.
	SessionDeleted SessionState = "Deleted"
)

// Session is the part of a kagent Session Slipway reads.
type Session struct {
	// ID identifies the Session and is the A2A context ID of its conversation.
	ID string
	// Revision is the Agent revision the Session pins.
	Revision string
	// State is the condition of the Session.
	State SessionState
	// FailureReason is kagent's reason for a failed or crashed Session.
	FailureReason string
}

// Outcomes of a Session operation that callers handle differently from a
// failure worth retrying unchanged. Test for them with errors.Is.
var (
	// ErrNotFound means the Session does not exist for this caller.
	ErrNotFound = errors.New("session not found")
	// ErrBusy means work in the Session conflicts with the operation: an
	// active turn, a checkpoint, or another lifecycle operation.
	ErrBusy = errors.New("session is busy")
	// ErrPrecondition means the operation can never succeed as requested. On
	// create, the Agent has no revision to run or the request ID belongs to a
	// deleted Session. On revert, the runtime is beyond recovery.
	ErrPrecondition = errors.New("session precondition failed")
	// ErrRequestConflict means the request ID was used for a different
	// Session.
	ErrRequestConflict = errors.New("session request ID conflict")
	// ErrDenied means kagent rejected the caller's credentials or authority.
	ErrDenied = errors.New("kagent denied the request")
)

// Sessions manages kagent Sessions on behalf of one identity. Every Session
// it creates belongs to that identity, and only that identity can send work
// to it.
type Sessions interface {
	// Create returns the Session for requestID, creating it from the Agent's
	// latest successful revision when none exists. A repeated call with the
	// same arguments returns the same Session and drives an unfinished
	// creation forward. A request ID stays reserved after its Session is
	// deleted.
	Create(ctx context.Context, agent types.NamespacedName, requestID, name string) (*Session, error)
	// Get returns the Session with the given ID.
	Get(ctx context.Context, id string) (*Session, error)
	// Delete removes the Session and its runtime. Without force it returns
	// ErrBusy while a turn is active; with force it ends the turn.
	Delete(ctx context.Context, id string, force bool) error
	// Revert restores a crashed Session to its last snapshot. It returns
	// ErrPrecondition when the runtime is beyond recovery.
	Revert(ctx context.Context, id string) (*Session, error)
}

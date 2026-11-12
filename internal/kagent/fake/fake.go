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

// Package fake serves kagent's Session API and A2A gateway from memory, with
// the rules Slipway depends on, so tests exercise the real clients over gRPC.
package fake

import (
	"context"
	"fmt"
	"net"
	"sync"

	a2agrpc "github.com/a2aproject/a2a-go/v2/a2agrpc/v1"
	"github.com/google/uuid"
	apiv1 "github.com/kagent-dev/kagent/go/api/gen/kagent/api/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"k8s.io/apimachinery/pkg/types"
)

// Call records one request the server received.
type Call struct {
	// Method is the RPC name, such as CreateSession.
	Method string
	// Subject is the request ID of a create and the Session ID of any other
	// call.
	Subject string
	// Force is the force flag of a delete.
	Force bool
	// Authorization and UserID are the caller's credentials.
	Authorization string
	UserID        string
}

type agent struct {
	uid      string
	revision string
}

type session struct {
	api       *apiv1.Session
	agent     types.NamespacedName
	deleted   bool
	busy      bool
	recovery  bool // whether a revert can restore a crash
	remaining int  // create calls needed before the runtime is ready
}

// Server is an in-memory kagent Session API.
type Server struct {
	apiv1.UnimplementedSessionServiceServer

	mu          sync.Mutex
	agents      map[types.NamespacedName]agent
	sessions    map[string]*session
	requests    map[string]string // request ID to Session ID, kept after deletion
	tasks       []*task           // every task, oldest first
	calls       []Call
	failures    []codes.Code
	lost        []codes.Code
	createSteps int

	listener net.Listener
	grpc     *grpc.Server
}

// Start serves the API on a loopback port until Stop is called.
func Start() (*Server, error) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return nil, fmt.Errorf("listen: %w", err)
	}
	server := &Server{
		agents:   map[types.NamespacedName]agent{},
		sessions: map[string]*session{},
		requests: map[string]string{},
		listener: listener,
		grpc:     grpc.NewServer(),
	}
	apiv1.RegisterSessionServiceServer(server.grpc, server)
	a2agrpc.NewHandler(gateway{server: server}).RegisterWith(server.grpc)
	go func() { _ = server.grpc.Serve(listener) }()
	return server, nil
}

// Stop shuts the server down.
func (s *Server) Stop() {
	s.grpc.Stop()
}

// URL is the address clients connect to.
func (s *Server) URL() string {
	return "http://" + s.listener.Addr().String()
}

// SetAgent registers an Agent or replaces its UID and latest successful
// revision. An empty revision means the Agent has compiled none.
func (s *Server) SetAgent(key types.NamespacedName, uid, revision string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.agents[key] = agent{uid: uid, revision: revision}
}

// SetCreateSteps makes each Session created from now on report Creating until
// its create request has been repeated the given number of times.
func (s *Server) SetCreateSteps(steps int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.createSteps = steps
}

// FailNext makes the next calls fail with the given codes, one per call,
// before they take effect.
func (s *Server) FailNext(failures ...codes.Code) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.failures = append(s.failures, failures...)
}

// LoseNextResponses makes the next calls take effect and then fail with the
// given codes, one per call, as when a response is lost on the way back.
func (s *Server) LoseNextResponses(failures ...codes.Code) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.lost = append(s.lost, failures...)
}

// SetBusy marks whether a Session has an active turn.
func (s *Server) SetBusy(id string, busy bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if found := s.sessions[id]; found != nil {
		found.busy = busy
	}
}

// Crash marks a Session's runtime as crashed. recoverable decides whether a
// revert restores it.
func (s *Server) Crash(id string, recoverable bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if found := s.sessions[id]; found != nil {
		found.api.State = apiv1.RuntimeState_RUNTIME_STATE_FAILED
		found.api.Operation = apiv1.RuntimeOperation_RUNTIME_OPERATION_REVERT
		found.api.Failure = &apiv1.Failure{Reason: "RuntimeCrashed", Message: "Runtime crashed"}
		found.recovery = recoverable
	}
}

// Fail marks a Session as failed with no operation that restores it.
func (s *Server) Fail(id string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if found := s.sessions[id]; found != nil {
		found.api.State = apiv1.RuntimeState_RUNTIME_STATE_FAILED
		found.api.Operation = apiv1.RuntimeOperation_RUNTIME_OPERATION_NONE
		found.api.Failure = &apiv1.Failure{Reason: "SnapshotTagFailed", Message: "Snapshot failed"}
	}
}

// Expire deletes a Session the way idle expiration does.
func (s *Server) Expire(id string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if found := s.sessions[id]; found != nil {
		found.deleted = true
	}
}

// Reserve marks a request ID as used by a Session that has since been deleted.
func (s *Server) Reserve(requestID string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	id := uuid.NewString()
	s.sessions[id] = &session{api: &apiv1.Session{Id: id}, deleted: true}
	s.requests[requestID] = id
}

// Live returns the IDs of the Sessions that exist.
func (s *Server) Live() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	var ids []string
	for id, found := range s.sessions {
		if !found.deleted {
			ids = append(ids, id)
		}
	}
	return ids
}

// Calls returns the requests received so far.
func (s *Server) Calls() []Call {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]Call(nil), s.calls...)
}

// begin records a call and reports an injected failure for it, if any.
func (s *Server) begin(ctx context.Context, call Call) error {
	headers, _ := metadata.FromIncomingContext(ctx)
	if values := headers.Get("authorization"); len(values) > 0 {
		call.Authorization = values[0]
	}
	if values := headers.Get("x-user-id"); len(values) > 0 {
		call.UserID = values[0]
	}
	s.calls = append(s.calls, call)
	if len(s.failures) == 0 {
		return nil
	}
	code := s.failures[0]
	s.failures = s.failures[1:]
	return status.Error(code, "injected failure")
}

// finish reports an injected lost response for a call that took effect.
func (s *Server) finish() error {
	if len(s.lost) == 0 {
		return nil
	}
	code := s.lost[0]
	s.lost = s.lost[1:]
	return status.Error(code, "injected lost response")
}

// CreateSession implements the kagent Session API.
func (s *Server) CreateSession(ctx context.Context, request *apiv1.CreateSessionRequest) (*apiv1.CreateSessionResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.begin(ctx, Call{Method: "CreateSession", Subject: request.GetRequestId()}); err != nil {
		return nil, err
	}
	key := types.NamespacedName{Namespace: request.GetAgent().GetNamespace(), Name: request.GetAgent().GetName()}

	if id, used := s.requests[request.GetRequestId()]; used {
		existing := s.sessions[id]
		switch {
		case existing.deleted:
			return nil, status.Error(codes.FailedPrecondition, "request_id belongs to a deleted Session")
		case existing.agent != key || existing.api.GetName() != request.GetName():
			return nil, status.Error(codes.AlreadyExists, "request_id was already used for a different Session")
		}
		if existing.remaining > 0 {
			existing.remaining--
			if existing.remaining == 0 {
				existing.api.State = apiv1.RuntimeState_RUNTIME_STATE_READY
				existing.api.Operation = apiv1.RuntimeOperation_RUNTIME_OPERATION_NONE
			}
		}
		if err := s.finish(); err != nil {
			return nil, err
		}
		return &apiv1.CreateSessionResponse{Session: snapshot(existing)}, nil
	}

	source, found := s.agents[key]
	if !found || source.revision == "" {
		return nil, status.Error(codes.FailedPrecondition, "Agent does not have a ready prepared revision")
	}
	id := uuid.NewString()
	created := &session{
		agent:     key,
		remaining: s.createSteps,
		api: &apiv1.Session{
			Id:               id,
			ContextId:        id,
			Name:             request.GetName(),
			PreparedRevision: source.revision,
			Agent: &apiv1.AgentProvenance{
				Ref: &apiv1.ResourceReference{Namespace: key.Namespace, Name: key.Name},
				Uid: source.uid,
			},
			State:     apiv1.RuntimeState_RUNTIME_STATE_READY,
			Operation: apiv1.RuntimeOperation_RUNTIME_OPERATION_NONE,
		},
	}
	if created.remaining > 0 {
		created.api.State = apiv1.RuntimeState_RUNTIME_STATE_CREATING
		created.api.Operation = apiv1.RuntimeOperation_RUNTIME_OPERATION_CREATE
	}
	s.sessions[id] = created
	s.requests[request.GetRequestId()] = id
	if err := s.finish(); err != nil {
		return nil, err
	}
	return &apiv1.CreateSessionResponse{Session: snapshot(created)}, nil
}

// snapshot copies a Session for a response, which is serialized after the
// server's lock is released.
func snapshot(source *session) *apiv1.Session {
	return proto.Clone(source.api).(*apiv1.Session)
}

// live returns a Session that exists, or the error kagent reports for one
// that does not.
func (s *Server) live(id string) (*session, error) {
	found := s.sessions[id]
	if found == nil || found.deleted {
		return nil, status.Error(codes.NotFound, "Session not found")
	}
	return found, nil
}

// GetSession implements the kagent Session API.
func (s *Server) GetSession(ctx context.Context, request *apiv1.GetSessionRequest) (*apiv1.GetSessionResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.begin(ctx, Call{Method: "GetSession", Subject: request.GetSessionId()}); err != nil {
		return nil, err
	}
	found, err := s.live(request.GetSessionId())
	if err != nil {
		return nil, err
	}
	return &apiv1.GetSessionResponse{Session: snapshot(found)}, nil
}

// DeleteSession implements the kagent Session API.
func (s *Server) DeleteSession(ctx context.Context, request *apiv1.DeleteSessionRequest) (*apiv1.DeleteSessionResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	call := Call{Method: "DeleteSession", Subject: request.GetSessionId(), Force: request.GetForce()}
	if err := s.begin(ctx, call); err != nil {
		return nil, err
	}
	found, err := s.live(request.GetSessionId())
	if err != nil {
		return nil, err
	}
	if found.busy && !request.GetForce() {
		return nil, status.Error(codes.Aborted, "session has an active task or checkpoint")
	}
	found.deleted = true
	found.api.State = apiv1.RuntimeState_RUNTIME_STATE_DELETED
	if err := s.finish(); err != nil {
		return nil, err
	}
	return &apiv1.DeleteSessionResponse{Session: snapshot(found)}, nil
}

// RevertSession implements the kagent Session API.
func (s *Server) RevertSession(ctx context.Context, request *apiv1.RevertSessionRequest) (*apiv1.RevertSessionResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.begin(ctx, Call{Method: "RevertSession", Subject: request.GetSessionId()}); err != nil {
		return nil, err
	}
	found, err := s.live(request.GetSessionId())
	if err != nil {
		return nil, err
	}
	if found.api.GetFailure().GetReason() == "RuntimeCrashed" {
		if !found.recovery {
			return nil, status.Error(codes.FailedPrecondition, "recorded Actor is missing")
		}
		found.api.State = apiv1.RuntimeState_RUNTIME_STATE_READY
		found.api.Operation = apiv1.RuntimeOperation_RUNTIME_OPERATION_NONE
		found.api.Failure = nil
	}
	if err := s.finish(); err != nil {
		return nil, err
	}
	return &apiv1.RevertSessionResponse{Session: snapshot(found)}, nil
}

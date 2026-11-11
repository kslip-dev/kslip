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
	"errors"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"

	apiv1 "github.com/kagent-dev/kagent/go/api/gen/kagent/api/v1"
	. "github.com/onsi/gomega"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"k8s.io/apimachinery/pkg/types"

	"github.com/tflynn3/slipway/internal/kagent/fake"
)

var agent = types.NamespacedName{Namespace: "team", Name: "builder"}

// serve starts a kagent API holding one Agent and returns it with a client
// configured by adjust.
func serve(t *testing.T, adjust func(*Config)) (*fake.Server, *Client) {
	t.Helper()
	server, err := fake.Start()
	if err != nil {
		t.Fatalf("start kagent API: %v", err)
	}
	t.Cleanup(server.Stop)
	server.SetAgent(agent, "agent-uid", "rev-1")

	cfg := Config{APIURL: server.URL()}
	if adjust != nil {
		adjust(&cfg)
	}
	client, err := NewClient(cfg)
	if err != nil {
		t.Fatalf("create client: %v", err)
	}
	t.Cleanup(func() { _ = client.Close() })
	return server, client
}

func TestSessionLifecycle(t *testing.T) {
	g := NewWithT(t)
	ctx := context.Background()
	server, client := serve(t, nil)

	created, err := client.Create(ctx, agent, "request-1", "team/seat")
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(created.ID).NotTo(BeEmpty())
	g.Expect(created.Revision).To(Equal("rev-1"))
	g.Expect(created.State).To(Equal(SessionReady))

	again, err := client.Create(ctx, agent, "request-1", "team/seat")
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(again.ID).To(Equal(created.ID), "a repeated request returns the same Session")

	read, err := client.Get(ctx, created.ID)
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(read).To(Equal(created))

	server.Crash(created.ID, true)
	crashed, err := client.Get(ctx, created.ID)
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(crashed.State).To(Equal(SessionCrashed))
	g.Expect(crashed.FailureReason).To(Equal("RuntimeCrashed"))
	reverted, err := client.Revert(ctx, created.ID)
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(reverted.State).To(Equal(SessionReady))

	server.SetBusy(created.ID, true)
	g.Expect(client.Delete(ctx, created.ID, false)).To(MatchError(ErrBusy))
	g.Expect(client.Delete(ctx, created.ID, true)).To(Succeed())

	_, err = client.Get(ctx, created.ID)
	g.Expect(err).To(MatchError(ErrNotFound))
	g.Expect(client.Delete(ctx, created.ID, true)).To(MatchError(ErrNotFound))
	_, err = client.Create(ctx, agent, "request-1", "team/seat")
	g.Expect(err).To(MatchError(ErrPrecondition), "a request ID stays reserved after its Session is deleted")
}

func TestCreateOutcomes(t *testing.T) {
	g := NewWithT(t)
	ctx := context.Background()
	_, client := serve(t, nil)

	_, err := client.Create(ctx, types.NamespacedName{Namespace: "team", Name: "absent"}, "request-1", "team/seat")
	g.Expect(err).To(MatchError(ErrPrecondition), "an Agent with no revision cannot run a Session")

	_, err = client.Create(ctx, agent, "request-2", "team/seat")
	g.Expect(err).NotTo(HaveOccurred())
	_, err = client.Create(ctx, agent, "request-2", "team/other")
	g.Expect(err).To(MatchError(ErrRequestConflict))
}

func TestRevertBeyondRecovery(t *testing.T) {
	g := NewWithT(t)
	ctx := context.Background()
	server, client := serve(t, nil)

	created, err := client.Create(ctx, agent, "request-1", "team/seat")
	g.Expect(err).NotTo(HaveOccurred())
	server.Crash(created.ID, false)
	_, err = client.Revert(ctx, created.ID)
	g.Expect(err).To(MatchError(ErrPrecondition))
}

func TestStatusClassification(t *testing.T) {
	outcomes := []error{ErrNotFound, ErrBusy, ErrPrecondition, ErrRequestConflict, ErrDenied}
	cases := map[codes.Code]error{
		codes.NotFound:           ErrNotFound,
		codes.Aborted:            ErrBusy,
		codes.FailedPrecondition: ErrPrecondition,
		codes.AlreadyExists:      ErrRequestConflict,
		codes.PermissionDenied:   ErrDenied,
		codes.Unauthenticated:    ErrDenied,
		codes.Unavailable:        nil,
		codes.DeadlineExceeded:   nil,
		codes.Internal:           nil,
	}
	for code, want := range cases {
		t.Run(code.String(), func(t *testing.T) {
			g := NewWithT(t)
			server, client := serve(t, nil)
			server.FailNext(code)

			_, err := client.Get(context.Background(), "5f0c6a52-7a7c-4f43-9d6a-0d2c5b3c1a10")
			g.Expect(err).To(HaveOccurred())
			g.Expect(status.Code(errors.Unwrap(err))).To(Or(Equal(code), Equal(codes.Unknown)))
			for _, outcome := range outcomes {
				g.Expect(errors.Is(err, outcome)).To(Equal(outcome == want), "%v against %v", err, outcome)
			}
			if want == nil {
				g.Expect(status.Code(err)).To(Equal(code), "a status that calls for a retry keeps its code")
			}
		})
	}
}

func TestSessionStates(t *testing.T) {
	crashed := &apiv1.Failure{Reason: "RuntimeCrashed"}
	cases := map[string]struct {
		session *apiv1.Session
		want    SessionState
	}{
		"ready": {&apiv1.Session{State: apiv1.RuntimeState_RUNTIME_STATE_READY}, SessionReady},
		"suspended runtimes resume on the next interaction": {
			&apiv1.Session{State: apiv1.RuntimeState_RUNTIME_STATE_SUSPENDED}, SessionReady,
		},
		"creating": {&apiv1.Session{State: apiv1.RuntimeState_RUNTIME_STATE_CREATING}, SessionCreating},
		"a failed creation is finished by repeating the request": {
			&apiv1.Session{
				State:     apiv1.RuntimeState_RUNTIME_STATE_FAILED,
				Operation: apiv1.RuntimeOperation_RUNTIME_OPERATION_CREATE,
				Failure:   &apiv1.Failure{Reason: "PreparationFailed"},
			}, SessionCreating,
		},
		"crashed": {
			&apiv1.Session{State: apiv1.RuntimeState_RUNTIME_STATE_FAILED, Failure: crashed}, SessionCrashed,
		},
		"a pending revert is a crash": {
			&apiv1.Session{
				State:     apiv1.RuntimeState_RUNTIME_STATE_FAILED,
				Operation: apiv1.RuntimeOperation_RUNTIME_OPERATION_REVERT,
			}, SessionCrashed,
		},
		"failed": {
			&apiv1.Session{State: apiv1.RuntimeState_RUNTIME_STATE_FAILED, Failure: &apiv1.Failure{Reason: "SnapshotTagFailed"}},
			SessionFailed,
		},
		"deleting":    {&apiv1.Session{State: apiv1.RuntimeState_RUNTIME_STATE_DELETING}, SessionDeleted},
		"deleted":     {&apiv1.Session{State: apiv1.RuntimeState_RUNTIME_STATE_DELETED}, SessionDeleted},
		"unspecified": {&apiv1.Session{}, SessionFailed},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			NewWithT(t).Expect(fromAPI(tc.session).State).To(Equal(tc.want))
		})
	}
}

func TestIdentity(t *testing.T) {
	ctx := context.Background()
	last := func(server *fake.Server) fake.Call {
		calls := server.Calls()
		return calls[len(calls)-1]
	}

	t.Run("no identity", func(t *testing.T) {
		g := NewWithT(t)
		server, client := serve(t, nil)
		_, err := client.Create(ctx, agent, "request-1", "team/seat")
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(last(server).Authorization).To(BeEmpty())
		g.Expect(last(server).UserID).To(BeEmpty())
	})

	t.Run("user ID", func(t *testing.T) {
		g := NewWithT(t)
		server, client := serve(t, func(cfg *Config) { cfg.UserID = "slipway@example.com" })
		_, err := client.Create(ctx, agent, "request-1", "team/seat")
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(last(server).UserID).To(Equal("slipway@example.com"))
		g.Expect(last(server).Authorization).To(BeEmpty())
	})

	t.Run("token is read on every call", func(t *testing.T) {
		g := NewWithT(t)
		file := filepath.Join(t.TempDir(), "token")
		g.Expect(os.WriteFile(file, []byte("first\n"), 0o600)).To(Succeed())
		server, client := serve(t, func(cfg *Config) { cfg.TokenFile = file })

		_, err := client.Create(ctx, agent, "request-1", "team/seat")
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(last(server).Authorization).To(Equal("Bearer first"))

		g.Expect(os.WriteFile(file, []byte("second"), 0o600)).To(Succeed())
		_, err = client.Create(ctx, agent, "request-1", "team/seat")
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(last(server).Authorization).To(Equal("Bearer second"), "a rotated token takes effect on the next call")
	})

	t.Run("missing token file fails the call", func(t *testing.T) {
		g := NewWithT(t)
		server, client := serve(t, func(cfg *Config) { cfg.TokenFile = filepath.Join(t.TempDir(), "absent") })
		_, err := client.Create(ctx, agent, "request-1", "team/seat")
		g.Expect(err).To(MatchError(ContainSubstring("read kagent token")))
		g.Expect(server.Calls()).To(BeEmpty())
	})
}

func TestCallsAreBounded(t *testing.T) {
	g := NewWithT(t)
	// A listener that accepts connections and never answers.
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	g.Expect(err).NotTo(HaveOccurred())
	defer func() { _ = listener.Close() }()

	client, err := NewClient(Config{APIURL: "http://" + listener.Addr().String(), Timeout: 200 * time.Millisecond})
	g.Expect(err).NotTo(HaveOccurred())
	defer func() { _ = client.Close() }()

	started := time.Now()
	_, err = client.Get(context.Background(), "5f0c6a52-7a7c-4f43-9d6a-0d2c5b3c1a10")
	g.Expect(err).To(HaveOccurred())
	g.Expect(time.Since(started)).To(BeNumerically("<", 5*time.Second))
	g.Expect(status.Code(err)).To(Equal(codes.DeadlineExceeded))
}

func TestNewClientValidatesTheEndpoint(t *testing.T) {
	g := NewWithT(t)
	_, err := NewClient(Config{})
	g.Expect(err).To(MatchError(ContainSubstring("kagent API URL is required")))
	_, err = NewClient(Config{APIURL: "kagent-controller:8083"})
	g.Expect(err).To(HaveOccurred(), "the endpoint needs a scheme")
	_, err = NewClient(Config{APIURL: "http://kagent-controller:8083/api"})
	g.Expect(err).To(HaveOccurred(), "the endpoint carries no path")
}

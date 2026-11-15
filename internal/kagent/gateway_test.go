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
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"

	"github.com/a2aproject/a2a-go/v2/a2a"
	kagenta2a "github.com/kagent-dev/kagent/go/api/a2a"
	. "github.com/onsi/gomega"
	"google.golang.org/grpc/codes"

	"github.com/tflynn3/slipway/internal/kagent/fake"
)

// seat starts a kagent API holding one Session and returns it with a gateway
// client configured by adjust, and the Session's ID.
func seat(t *testing.T, adjust func(*Config)) (*fake.Server, *Gateway, string) {
	t.Helper()
	server, sessions := serve(t, adjust)
	session, err := sessions.Create(context.Background(), agent, "request-1", "team/seat")
	if err != nil {
		t.Fatalf("create session: %v", err)
	}

	cfg := Config{APIURL: server.URL()}
	if adjust != nil {
		adjust(&cfg)
	}
	gateway, err := NewGateway(cfg)
	if err != nil {
		t.Fatalf("create gateway: %v", err)
	}
	t.Cleanup(func() { _ = gateway.Close() })
	return server, gateway, session.ID
}

func TestSendStartsATask(t *testing.T) {
	g := NewWithT(t)
	ctx := context.Background()
	server, gateway, session := seat(t, nil)

	sent, err := gateway.Send(ctx, session, Message{ID: "message-1", Text: "Add a total to the cart."})
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(sent.ID).NotTo(BeEmpty())
	g.Expect(sent.SessionID).To(Equal(session))
	g.Expect(sent.State).To(Equal(TaskWorking), "a send returns without waiting for the agent")

	tasks := server.Tasks(session)
	g.Expect(tasks).To(HaveLen(1))
	g.Expect(tasks[0].History).To(HaveLen(1))
	g.Expect(tasks[0].History[0].ID).To(Equal("message-1"))
	g.Expect(tasks[0].History[0].Parts[0].Text()).To(Equal("Add a total to the cart."))

	read, err := gateway.Get(ctx, session, sent.ID)
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(read.Messages).To(BeEmpty(), "status polling does not need message history")
	sent.Messages = nil
	g.Expect(read).To(Equal(sent))
}

func TestGetReportsHowATaskSettled(t *testing.T) {
	cases := map[a2a.TaskState]TaskState{
		a2a.TaskStateCompleted:     TaskCompleted,
		a2a.TaskStateFailed:        TaskFailed,
		a2a.TaskStateCanceled:      TaskCanceled,
		a2a.TaskStateRejected:      TaskRejected,
		a2a.TaskStateInputRequired: TaskInputRequired,
		a2a.TaskStateAuthRequired:  TaskAuthRequired,
	}
	for wire, want := range cases {
		t.Run(string(want), func(t *testing.T) {
			g := NewWithT(t)
			ctx := context.Background()
			server, gateway, session := seat(t, nil)
			sent, err := gateway.Send(ctx, session, Message{ID: "message-1", Text: "Do the work."})
			g.Expect(err).NotTo(HaveOccurred())

			server.Settle(sent.ID, wire, "Here is what happened.")
			settled, err := gateway.Get(ctx, session, sent.ID)
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(settled.State).To(Equal(want))
			g.Expect(settled.State.Settled()).To(BeTrue())
			g.Expect(settled.Text).To(Equal("Here is what happened."))
		})
	}
	NewWithT(t).Expect(TaskWorking.Settled()).To(BeFalse())
}

func TestA2AResultSelection(t *testing.T) {
	const reply = `{"commit":"candidate"}`
	futureActivity := a2a.NewDataPart(map[string]any{"commit": "future-activity"})
	futureActivity.SetMeta(kagenta2a.PartTypeMetadataKey, "future")
	activity := a2a.ContentParts{
		kagenta2a.NewToolCallPart("tool-1", "bash", map[string]any{"command": "git rev-parse HEAD"}),
		kagenta2a.NewToolResultPart("tool-1", "bash", "candidate"),
		futureActivity,
	}
	cases := []struct {
		name     string
		before   a2a.ContentParts
		after    a2a.ContentParts
		wantData string
		wantText string
	}{
		{
			name:   "marked result wins over later generic data",
			before: a2a.ContentParts{a2a.NewTextPart("Checking the branch.")},
			after: a2a.ContentParts{
				kagenta2a.NewStructuredOutputPart(map[string]any{"commit": "older"}, "schema"),
				kagenta2a.NewStructuredOutputPart(map[string]any{"commit": "candidate"}, "schema"),
				a2a.NewDataPart(map[string]any{"commit": "generic"}),
			},
			wantData: reply,
			wantText: "Checking the branch.",
		},
		{
			name:     "untyped data fallback",
			before:   a2a.ContentParts{a2a.NewDataPart(map[string]any{"commit": "candidate"})},
			wantData: reply,
		},
		{
			name:     "plain text fallback",
			after:    a2a.ContentParts{a2a.NewTextPart(reply)},
			wantText: reply,
		},
		{name: "activity only"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			result, err := fromA2A(&a2a.Task{
				Status: a2a.TaskStatus{State: a2a.TaskStateCompleted},
				Artifacts: []*a2a.Artifact{
					{Parts: tc.before}, {Parts: activity}, {Parts: tc.after}, {Parts: activity},
				},
			})
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(string(result.Data)).To(Equal(tc.wantData))
			g.Expect(result.Text).To(Equal(tc.wantText))
		})
	}
}

func TestSendAgainAfterALostResponse(t *testing.T) {
	g := NewWithT(t)
	ctx := context.Background()
	server, gateway, session := seat(t, nil)

	// The message reaches kagent and its response is lost on the way back.
	server.LoseNextResponses(codes.Unavailable)
	_, err := gateway.Send(ctx, session, Message{ID: "message-1", Text: "Rename the package."})
	g.Expect(err).To(HaveOccurred())

	asked, err := gateway.Send(ctx, session, Message{ID: "message-1", Text: "Rename the package."})
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(server.Tasks(session)).To(HaveLen(1), "the message starts one task")
	g.Expect(asked.ID).To(Equal(string(server.Tasks(session)[0].ID)))

	// The same happens to the answer the task then asks for.
	server.Settle(asked.ID, a2a.TaskStateInputRequired, "Rename it to what?")
	server.LoseNextResponses(codes.Unavailable)
	_, err = gateway.Send(ctx, session, Message{ID: "message-2", Text: "To cart.", TaskID: asked.ID})
	g.Expect(err).To(HaveOccurred())

	answered, err := gateway.Send(ctx, session, Message{ID: "message-2", Text: "To cart.", TaskID: asked.ID})
	g.Expect(err).NotTo(HaveOccurred(), "the Session is busy with the answer it took")
	g.Expect(answered.ID).To(Equal(asked.ID))
	g.Expect(answered.State).To(Equal(TaskWorking))
	g.Expect(server.Tasks(session)[0].History).To(HaveLen(2), "the task is answered once")
}

func TestSendToABusySession(t *testing.T) {
	g := NewWithT(t)
	ctx := context.Background()
	server, gateway, session := seat(t, nil)

	first, err := gateway.Send(ctx, session, Message{ID: "message-1", Text: "Do the work."})
	g.Expect(err).NotTo(HaveOccurred())
	_, err = gateway.Send(ctx, session, Message{ID: "message-2", Text: "Do more work."})
	g.Expect(err).To(MatchError(ErrBusy), "a Session runs one task at a time")

	server.Settle(first.ID, a2a.TaskStateCompleted, "Done.")
	second, err := gateway.Send(ctx, session, Message{ID: "message-2", Text: "Do more work."})
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(second.ID).NotTo(Equal(first.ID))
}

func TestSendOfAMessageThatOpenedATask(t *testing.T) {
	g := NewWithT(t)
	ctx := context.Background()
	server, gateway, session := seat(t, nil)

	first, err := gateway.Send(ctx, session, Message{ID: "message-1", Text: "Do the work."})
	g.Expect(err).NotTo(HaveOccurred())
	again, err := gateway.Send(ctx, session, Message{ID: "message-1", Text: "Do the work."})
	g.Expect(err).NotTo(HaveOccurred(), "the Session is busy with the task the message opened")
	g.Expect(again.ID).To(Equal(first.ID))
	g.Expect(server.Tasks(session)).To(HaveLen(1), "a message opens one task")
	g.Expect(server.Tasks(session)[0].History).To(HaveLen(1))
}

func TestSendContinuesATaskThatWaitsForInput(t *testing.T) {
	g := NewWithT(t)
	ctx := context.Background()
	server, gateway, session := seat(t, nil)

	asked, err := gateway.Send(ctx, session, Message{ID: "message-1", Text: "Rename the package."})
	g.Expect(err).NotTo(HaveOccurred())
	server.Settle(asked.ID, a2a.TaskStateInputRequired, "Rename it to what?")

	answered, err := gateway.Send(ctx, session, Message{ID: "message-2", Text: "To cart.", TaskID: asked.ID})
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(answered.ID).To(Equal(asked.ID), "the reply goes to the same task")
	g.Expect(answered.State).To(Equal(TaskWorking))
	g.Expect(server.Tasks(session)).To(HaveLen(1))
	g.Expect(server.Tasks(session)[0].History).To(HaveLen(2))
}

func TestSendWhileATaskWaitsForAnAnswer(t *testing.T) {
	g := NewWithT(t)
	ctx := context.Background()
	server, gateway, session := seat(t, nil)

	asked, err := gateway.Send(ctx, session, Message{ID: "message-1", Text: "Rename the package."})
	g.Expect(err).NotTo(HaveOccurred())
	server.Settle(asked.ID, a2a.TaskStateInputRequired, "Rename it to what?")
	waiting, err := gateway.Get(ctx, session, asked.ID)
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(waiting.State.Waiting()).To(BeTrue())

	_, err = gateway.Send(ctx, session, Message{ID: "message-2", Text: "Add a total to the cart."})
	g.Expect(err).To(MatchError(ErrBusy), "a Session holds one task that has not ended")

	_, err = gateway.Send(ctx, session, Message{ID: "message-3", Text: "To cart.", TaskID: asked.ID})
	g.Expect(err).NotTo(HaveOccurred())
	server.Settle(asked.ID, a2a.TaskStateCompleted, "The package is named cart.")
	ended, err := gateway.Get(ctx, session, asked.ID)
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(ended.State.Waiting()).To(BeFalse())

	_, err = gateway.Send(ctx, session, Message{ID: "message-4", Text: "And to basket.", TaskID: asked.ID})
	g.Expect(err).To(MatchError(ErrInvalid), "a task that has ended takes no answer")
	_, err = gateway.Send(ctx, session, Message{ID: "message-2", Text: "Add a total to the cart."})
	g.Expect(err).NotTo(HaveOccurred())
}

func TestActiveReturnsTheUnfinishedTask(t *testing.T) {
	for _, state := range []a2a.TaskState{a2a.TaskStateInputRequired, a2a.TaskStateAuthRequired} {
		t.Run(string(state), func(t *testing.T) {
			g := NewWithT(t)
			ctx := context.Background()
			server, gateway, session := seat(t, nil)

			none, err := gateway.Active(ctx, session)
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(none).To(BeNil())

			done, err := gateway.Send(ctx, session, Message{ID: "message-1", Text: "Add a total to the cart."})
			g.Expect(err).NotTo(HaveOccurred())
			working, err := gateway.Active(ctx, session)
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(working).NotTo(BeNil())
			g.Expect(working.ID).To(Equal(done.ID))
			server.Settle(done.ID, a2a.TaskStateCompleted, "The cart shows a total.")

			asked, err := gateway.Send(ctx, session, Message{ID: "message-2", Text: "Rename the package."})
			g.Expect(err).NotTo(HaveOccurred())
			server.Settle(asked.ID, state, "Rename it to what?")
			waiting, err := gateway.Active(ctx, session)
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(waiting).NotTo(BeNil())
			g.Expect(waiting.ID).To(Equal(asked.ID))
			g.Expect(waiting.State.Waiting()).To(BeTrue())
		})
	}
}

func TestCancelEndsATask(t *testing.T) {
	g := NewWithT(t)
	ctx := context.Background()
	server, gateway, session := seat(t, nil)

	received := make(chan string, 1)
	receiver := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, request *http.Request) {
		body, _ := io.ReadAll(request.Body)
		received <- string(body)
	}))
	defer receiver.Close()

	asked, err := gateway.Send(ctx, session, Message{ID: "message-1", Text: "Rename the package.", CallbackURL: receiver.URL})
	g.Expect(err).NotTo(HaveOccurred())
	server.Settle(asked.ID, a2a.TaskStateInputRequired, "Rename it to what?")
	g.Eventually(received).Should(Receive(ContainSubstring("TASK_STATE_INPUT_REQUIRED")))

	canceled, err := gateway.Cancel(ctx, session, asked.ID)
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(canceled.ID).To(Equal(asked.ID))
	g.Expect(canceled.State).To(Equal(TaskCanceled))
	g.Eventually(received).Should(Receive(ContainSubstring("TASK_STATE_CANCELED")))

	_, err = gateway.Send(ctx, session, Message{ID: "message-2", Text: "Add a total to the cart."})
	g.Expect(err).NotTo(HaveOccurred(), "the Session is free for other work")

	again, err := gateway.Cancel(ctx, session, asked.ID)
	g.Expect(err).NotTo(HaveOccurred(), "a task that has ended is returned as it is")
	g.Expect(again.State).To(Equal(TaskCanceled))
}

func TestCallbackIsCalledWhenATaskSettles(t *testing.T) {
	g := NewWithT(t)
	ctx := context.Background()
	server, gateway, session := seat(t, nil)

	received := make(chan string, 1)
	receiver := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, request *http.Request) {
		body, _ := io.ReadAll(request.Body)
		received <- string(body)
	}))
	defer receiver.Close()

	sent, err := gateway.Send(ctx, session, Message{ID: "message-1", Text: "Do the work.", CallbackURL: receiver.URL})
	g.Expect(err).NotTo(HaveOccurred())
	server.Settle(sent.ID, a2a.TaskStateCompleted, "Done.")

	g.Eventually(received).Should(Receive(And(
		ContainSubstring(sent.ID),
		ContainSubstring("TASK_STATE_COMPLETED"),
	)))
}

func TestTasksOfAMissingSession(t *testing.T) {
	g := NewWithT(t)
	ctx := context.Background()
	server, gateway, session := seat(t, nil)
	sent, err := gateway.Send(ctx, session, Message{ID: "message-1", Text: "Do the work."})
	g.Expect(err).NotTo(HaveOccurred())

	_, err = gateway.Get(ctx, session, "5f0c6a52-7a7c-4f43-9d6a-0d2c5b3c1a10")
	g.Expect(err).To(MatchError(ErrNotFound), "an unknown task")
	_, err = gateway.Cancel(ctx, session, "5f0c6a52-7a7c-4f43-9d6a-0d2c5b3c1a10")
	g.Expect(err).To(MatchError(ErrNotFound), "an unknown task")
	_, err = gateway.Send(ctx, session, Message{ID: "message-2", Text: "An answer.", TaskID: "5f0c6a52-7a7c-4f43-9d6a-0d2c5b3c1a10"})
	g.Expect(err).To(MatchError(ErrNotFound), "an answer to an unknown task")

	server.Expire(session)
	_, err = gateway.Send(ctx, session, Message{ID: "message-3", Text: "Do more work."})
	g.Expect(err).To(MatchError(ErrNotFound))
	_, err = gateway.Get(ctx, session, sent.ID)
	g.Expect(err).To(MatchError(ErrNotFound))
	_, err = gateway.Cancel(ctx, session, sent.ID)
	g.Expect(err).To(MatchError(ErrNotFound))
	_, err = gateway.Active(ctx, session)
	g.Expect(err).To(MatchError(ErrNotFound))
}

func TestGatewayFailures(t *testing.T) {
	ctx := context.Background()
	t.Run("denied", func(t *testing.T) {
		g := NewWithT(t)
		server, gateway, session := seat(t, nil)
		// The first call looks the Session up; the second sends.
		server.FailNext(codes.OK, codes.PermissionDenied)
		_, err := gateway.Send(ctx, session, Message{ID: "message-1", Text: "Do the work."})
		g.Expect(err).To(MatchError(ErrDenied))
	})
	t.Run("unavailable", func(t *testing.T) {
		g := NewWithT(t)
		server, gateway, session := seat(t, nil)
		server.FailNext(codes.Unavailable)
		_, err := gateway.Send(ctx, session, Message{ID: "message-1", Text: "Do the work."})
		g.Expect(err).To(HaveOccurred())
		for _, outcome := range []error{ErrNotFound, ErrBusy, ErrDenied} {
			g.Expect(err).NotTo(MatchError(outcome))
		}
	})
}

func TestGatewayPresentsSlipwaysIdentity(t *testing.T) {
	g := NewWithT(t)
	ctx := context.Background()
	file := filepath.Join(t.TempDir(), "token")
	g.Expect(os.WriteFile(file, []byte("seat-owner"), 0o600)).To(Succeed())
	server, gateway, session := seat(t, func(cfg *Config) {
		cfg.TokenFile = file
		cfg.UserID = "slipway@example.com"
	})

	_, err := gateway.Send(ctx, session, Message{ID: "message-1", Text: "Do the work."})
	g.Expect(err).NotTo(HaveOccurred())
	calls := server.Calls()
	sent := calls[len(calls)-1]
	g.Expect(sent.Method).To(Equal("SendMessage"))
	g.Expect(sent.Authorization).To(Equal("Bearer seat-owner"))
	g.Expect(sent.UserID).To(Equal("slipway@example.com"))
}

func TestNewGatewayRequiresAnEndpoint(t *testing.T) {
	_, err := NewGateway(Config{})
	NewWithT(t).Expect(err).To(MatchError(ContainSubstring("kagent API URL is required")))
}

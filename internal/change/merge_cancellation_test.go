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

package change

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os/exec"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	. "github.com/onsi/gomega"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"

	"github.com/tflynn3/slipway/internal/kagent"
	"github.com/tflynn3/slipway/internal/seat"
	"github.com/tflynn3/slipway/internal/testenv"
)

func TestMergeCancellationOnTemporal(t *testing.T) {
	g := NewWithT(t)
	address, stop, err := testenv.StartTemporal(t.Context())
	g.Expect(err).NotTo(HaveOccurred())
	t.Cleanup(func() {
		if err := stop(); err != nil {
			t.Errorf("stop Temporal: %v", err)
		}
	})
	temporalClient, err := client.Dial(client.Options{HostPort: address})
	g.Expect(err).NotTo(HaveOccurred())
	t.Cleanup(temporalClient.Close)

	t.Run("cancels a retry in backoff", func(t *testing.T) {
		g := NewWithT(t)
		f := newGitFixture(t)
		in := f.input(nil)
		head := f.commit("task", f.initial)
		var attempts atomic.Int32
		git := GitActivities{CheckLease: func(context.Context, LeaseKey) error {
			if attempts.Add(1) == 1 {
				return temporal.NewApplicationErrorWithOptions("temporarily unavailable", "TestRetry", temporal.ApplicationErrorOptions{
					NextRetryDelay: 3 * time.Second,
				})
			}
			return nil
		}}
		run, ctx := startMergeCancellationTest(t, temporalClient, git, f, in, head, oneTask)
		g.Eventually(func(g Gomega) {
			info, err := temporalClient.DescribeWorkflow(ctx, run.GetID(), run.GetRunID())
			g.Expect(err).NotTo(HaveOccurred())
			pending := info.RawResponse.GetPendingActivities()
			g.Expect(pending).To(HaveLen(1))
			g.Expect(pending[0].State).To(Equal(enumspb.PENDING_ACTIVITY_STATE_SCHEDULED))
			g.Expect(pending[0].Attempt).To(BeEquivalentTo(2))
		}).WithTimeout(10 * time.Second).Should(Succeed())
		g.Expect(temporalClient.CancelWorkflow(ctx, run.GetID(), run.GetRunID())).To(Succeed())

		var canceled *temporal.CanceledError
		g.Expect(errors.As(run.Get(ctx, nil), &canceled)).To(BeTrue())
		g.Expect(attempts.Load()).To(BeEquivalentTo(1))
		g.Expect(f.base()).To(Equal(f.initial))
	})

	t.Run("reports a push that was already in flight", func(t *testing.T) {
		t.Run("completed Change", func(t *testing.T) { testMergeCompletedDuringCancellation(t, temporalClient, oneTask) })
		t.Run("partial Change", func(t *testing.T) { testMergeCompletedDuringCancellation(t, temporalClient, twoTasks) })
	})

	t.Run("stops before a push when canceled during fetch", func(t *testing.T) {
		g := NewWithT(t)
		f := newGitFixture(t)
		fetching := make(chan struct{})
		release := make(chan struct{})
		fetchStarted := sync.OnceFunc(func() { close(fetching) })
		in := f.input(func(backend http.Handler) http.Handler {
			return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if strings.HasSuffix(r.URL.Path, "/info/refs") && r.URL.Query().Get("service") == "git-upload-pack" {
					fetchStarted()
					select {
					case <-release:
					case <-r.Context().Done():
						return
					}
				}
				backend.ServeHTTP(w, r)
			})
		})
		releaseFetch := sync.OnceFunc(func() { close(release) })
		defer releaseFetch()
		head := f.commit("task", f.initial)
		run, ctx := startMergeCancellationTest(t, temporalClient, GitActivities{CheckLease: acceptLease}, f, in, head, oneTask)
		g.Eventually(fetching).WithTimeout(5 * time.Second).Should(BeClosed())
		cancelActiveMerge(t, ctx, temporalClient, run)
		releaseFetch()

		var canceled *temporal.CanceledError
		g.Expect(errors.As(run.Get(ctx, nil), &canceled)).To(BeTrue())
		var result Result
		g.Expect(canceled.Details(&result)).To(Succeed())
		g.Expect(result.Tasks).To(BeEmpty())
		g.Expect(f.base()).To(Equal(f.initial))
	})
}

func testMergeCompletedDuringCancellation(t *testing.T, temporalClient client.Client, plan string) {
	t.Helper()
	g := NewWithT(t)
	f := newGitFixture(t)
	pushed := make(chan struct{})
	release := make(chan struct{})
	in := f.input(func(backend http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/git-receive-pack") {
				backend.ServeHTTP(httptest.NewRecorder(), r)
				close(pushed)
				select {
				case <-release:
				case <-r.Context().Done():
				}
				http.Error(w, "response lost", http.StatusBadGateway)
				return
			}
			backend.ServeHTTP(w, r)
		})
	})
	releasePush := sync.OnceFunc(func() { close(release) })
	defer releasePush()
	head := f.commit("task", f.initial)
	run, ctx := startMergeCancellationTest(t, temporalClient, GitActivities{CheckLease: acceptLease}, f, in, head, plan)
	g.Eventually(pushed).WithTimeout(5 * time.Second).Should(BeClosed())
	cancelActiveMerge(t, ctx, temporalClient, run)
	releasePush()

	var result Result
	if plan == oneTask {
		g.Expect(run.Get(ctx, &result)).To(Succeed())
	} else {
		var canceled *temporal.CanceledError
		g.Expect(errors.As(run.Get(ctx, nil), &canceled)).To(BeTrue())
		g.Expect(canceled.Details(&result)).To(Succeed())
	}
	g.Expect(result.Tasks).To(HaveLen(1))
	g.Expect(result.Tasks[0].Commit).To(Equal(head))
	g.Expect(f.base()).To(Equal(head))
}

func cancelActiveMerge(t *testing.T, ctx context.Context, temporalClient client.Client, run client.WorkflowRun) {
	t.Helper()
	g := NewWithT(t)
	g.Expect(temporalClient.CancelWorkflow(ctx, run.GetID(), run.GetRunID())).To(Succeed())
	g.Eventually(func(g Gomega) {
		info, err := temporalClient.DescribeWorkflow(ctx, run.GetID(), run.GetRunID())
		g.Expect(err).NotTo(HaveOccurred())
		pending := info.RawResponse.GetPendingActivities()
		g.Expect(pending).To(HaveLen(1))
		g.Expect(pending[0].State).To(Equal(enumspb.PENDING_ACTIVITY_STATE_CANCEL_REQUESTED))
	}).WithTimeout(3 * time.Second).Should(Succeed())
}

func startMergeCancellationTest(
	t *testing.T, temporalClient client.Client, git GitActivities, f *gitFixture, in MergeInput, head, plan string,
) (client.WorkflowRun, context.Context) {
	t.Helper()
	g := NewWithT(t)
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	t.Cleanup(cancel)
	taskQueue := t.Name()
	temporalWorker := worker.New(temporalClient, taskQueue, worker.Options{})
	temporalWorker.RegisterWorkflowWithOptions(Workflow, workflow.RegisterOptions{Name: WorkflowName})
	temporalWorker.RegisterActivityWithOptions(func(context.Context, Input) (Seats, error) {
		return Seats{Planner: testSeats.Planner, Builders: testSeats.Builders[:1]}, nil
	}, activity.RegisterOptions{Name: ResolveSeatsActivity})
	temporalWorker.RegisterActivityWithOptions(func(ctx context.Context, _ LeaseRequest) error {
		execution := activity.GetInfo(ctx).WorkflowExecution
		taskRef := "refs/heads/slipway/" + execution.RunID + "-01"
		return exec.CommandContext(ctx, "git", "--git-dir", f.bare, "update-ref", taskRef, head).Run()
	}, activity.RegisterOptions{Name: AcquireLeaseActivity})
	temporalWorker.RegisterActivityWithOptions(func(context.Context, LeaseKey) (LeaseStatus, error) {
		return LeaseStatus{Held: true, MergeReady: true}, nil
	}, activity.RegisterOptions{Name: RenewLeaseActivity})
	temporalWorker.RegisterActivityWithOptions(func(context.Context, LeaseKey) error {
		return nil
	}, activity.RegisterOptions{Name: ReleaseLeaseActivity})
	seat.Register(temporalWorker, &seat.Activities{Workflows: dispatchFunc(func(_ string, assignment seat.Assignment) error {
		outcome := seat.Outcome{AssignmentID: assignment.ID, State: kagent.TaskCompleted}
		if assignment.Seat == testSeats.Planner {
			outcome.Data = json.RawMessage(plan)
		}
		return temporalClient.SignalWorkflow(ctx, assignment.ReplyTo, "", "seat-outcome", outcome)
	})})
	temporalWorker.RegisterActivityWithOptions(git.Merge, activity.RegisterOptions{Name: MergeActivity})
	g.Expect(temporalWorker.Start()).To(Succeed())
	t.Cleanup(temporalWorker.Stop)
	input := testChange
	input.Repository, input.BaseBranch = in.Repository, in.BaseBranch
	run, err := temporalClient.ExecuteWorkflow(ctx, client.StartWorkflowOptions{TaskQueue: taskQueue}, WorkflowName, input)
	g.Expect(err).NotTo(HaveOccurred())
	return run, ctx
}

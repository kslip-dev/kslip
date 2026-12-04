/*
Copyright The kslip Authors.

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

package app

import (
	"context"
	"fmt"
	"net/http/cgi"
	"net/http/httptest"
	"os/exec"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/a2aproject/a2a-go/v2/a2a"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/tools/events"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	fakeclient "sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/config"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	v1 "github.com/kslip-dev/kslip/api/v1alpha1"
	"github.com/kslip-dev/kslip/internal/change"
	"github.com/kslip-dev/kslip/internal/controller"
	"github.com/kslip-dev/kslip/internal/kagent"
	"github.com/kslip-dev/kslip/internal/kagent/fake"
	"github.com/kslip-dev/kslip/internal/seat"
	"github.com/kslip-dev/kslip/internal/workflow"
)

func TestWorkflowSchedulesIdleSeatsAndPreservesIntents(t *testing.T) {
	g := NewWithT(t)
	ctx := t.Context()
	kube, err := client.New(cfg, client.Options{Scheme: NewScheme()})
	g.Expect(err).NotTo(HaveOccurred())
	set := createWorkflowTeam(t, g, kube)
	queued := &v1.Assignment{Spec: v1.AssignmentSpec{ClaimName: set.Name + "-0", Text: "Existing work"}}
	queued.Namespace, queued.GenerateName = "default", "workflow-queue-"
	createWorkflowTestObject(t, g, kube, queued)

	run := &v1.WorkflowRun{Spec: v1.WorkflowRunSpec{AgentSet: set.Name, Steps: []v1.WorkflowStep{
		workflowAgentStep("first"), workflowAgentStep("second"), workflowAgentStep("third"),
	}}}
	run.Namespace, run.GenerateName = "default", "workflow-run-"
	createWorkflowTestObject(t, g, kube, run)
	advanceWorkflow(t, g, kube, run, 3)
	g.Expect(run.Status.Steps[0].ClaimName).To(Equal(set.Name + "-1"))
	g.Expect(run.Status.Steps[1].ClaimName).To(Equal(set.Name + "-2"))
	g.Expect(run.Status.Steps[2].Reason).To(Equal("WaitingForSeat"))
	g.Expect(run.Status.Steps[2].ReadyAt).NotTo(BeNil())
	thirdReadyAt := run.Status.Steps[2].ReadyAt.DeepCopy()
	g.Expect(run.Status.Steps[0].Phase).To(Equal(v1.WorkflowStepDispatching))

	advanceWorkflow(t, g, kube, run, 1)
	first := readWorkflowAssignment(t, g, kube, run, 0)
	second := readWorkflowAssignment(t, g, kube, run, 1)
	g.Expect(first.Spec.ClaimName).To(Equal(set.Name + "-1"))
	g.Expect(second.Spec.ClaimName).To(Equal(set.Name + "-2"))
	g.Expect(first.Spec.CancelOnWait).To(BeTrue())
	g.Expect(first.Spec.Text).To(ContainSubstring(string(run.UID)))

	// Simulate an interrupted reconciliation after creating the first child
	// but before saving its UID. A fresh reconciler adopts the same work.
	run.Status.Steps[0].AssignmentUID = ""
	run.Status.Steps[0].Phase = v1.WorkflowStepDispatching
	g.Expect(kube.Status().Update(ctx, run)).To(Succeed())
	advanceWorkflow(t, g, kube, run, 1)
	g.Expect(run.Status.Steps[0].AssignmentUID).To(Equal(first.UID))
	g.Expect(run.Status.Steps[2].Phase).To(Equal(v1.WorkflowStepPending))

	queued.Status.Phase = v1.AssignmentSucceeded
	g.Expect(kube.Status().Update(ctx, queued)).To(Succeed())
	advanceWorkflow(t, g, kube, run, 2)
	third := readWorkflowAssignment(t, g, kube, run, 2)
	g.Expect(third.Spec.ClaimName).To(Equal(set.Name + "-0"))
	g.Expect(third.Annotations[seat.WorkflowStepReadyAtAnnotation]).To(Equal(thirdReadyAt.UTC().Format(time.RFC3339Nano)))
}

func TestWorkflowCancellationPreservesCompletedResultAndWaitsForSeat(t *testing.T) {
	g := NewWithT(t)
	ctx := t.Context()
	kube, err := client.New(cfg, client.Options{Scheme: NewScheme()})
	g.Expect(err).NotTo(HaveOccurred())
	set := createWorkflowTeam(t, g, kube)
	after := workflowAgentStep("after")
	after.DependsOn = []string{"first"}
	after.InputsFrom = map[string]v1.WorkflowFieldRef{"revision": {Step: "first", Field: "commit"}}
	run := &v1.WorkflowRun{Spec: v1.WorkflowRunSpec{AgentSet: set.Name, Steps: []v1.WorkflowStep{
		workflowAgentStep("first"), after,
	}}}
	run.Namespace, run.GenerateName = "default", "workflow-run-"
	createWorkflowTestObject(t, g, kube, run)
	advanceWorkflow(t, g, kube, run, 4)
	first := readWorkflowAssignment(t, g, kube, run, 0)
	first.Status = v1.AssignmentStatus{Phase: v1.AssignmentSucceeded, Data: `{"commit":"candidate"}`}
	g.Expect(kube.Status().Update(ctx, first)).To(Succeed())

	advanceWorkflow(t, g, kube, run, 1)
	g.Expect(run.Status.StartedAt).NotTo(BeNil())
	g.Expect(run.Status.Steps[0].Phase).To(Equal(v1.WorkflowStepSucceeded))
	g.Expect(run.Status.Steps[0].StartedAt).NotTo(BeNil())
	g.Expect(run.Status.Steps[0].FinishedAt).NotTo(BeNil())
	g.Expect(run.Status.Steps[1].Phase).To(Equal(v1.WorkflowStepPending))
	g.Expect(run.Status.Steps[1].StartedAt).To(BeNil())
	advanceWorkflow(t, g, kube, run, 2)
	active := readWorkflowAssignment(t, g, kube, run, 1)
	g.Expect(active.Spec.Text).To(ContainSubstring(`"inputs":{"revision":"candidate"}`))
	active.Status.Phase = v1.AssignmentRunning
	g.Expect(kube.Status().Update(ctx, active)).To(Succeed())

	run.Spec.Cancel = true
	g.Expect(kube.Update(ctx, run)).To(Succeed())
	advanceWorkflow(t, g, kube, run, 2)
	active = readWorkflowAssignment(t, g, kube, run, 1)
	g.Expect(active.Spec.Cancel).To(BeTrue())
	g.Expect(run.Status.Phase).To(Equal(v1.WorkflowRunStopping))
	active.Status = v1.AssignmentStatus{Phase: v1.AssignmentStopping, Reason: "StopUnconfirmed", Message: "worker is unavailable"}
	g.Expect(kube.Status().Update(ctx, active)).To(Succeed())
	advanceWorkflow(t, g, kube, run, 1)
	g.Expect(run.Status.CleanupMessage).To(ContainSubstring("worker is unavailable"))

	active.Status.Phase = v1.AssignmentCanceled
	g.Expect(kube.Status().Update(ctx, active)).To(Succeed())
	advanceWorkflow(t, g, kube, run, 1)
	g.Expect(run.Status.Phase).To(Equal(v1.WorkflowRunCanceled))
	g.Expect(run.Status.Steps[0].Output.Raw).To(MatchJSON(`{"commit":"candidate"}`))
	g.Expect(run.Status.Steps[1].Phase).To(Equal(v1.WorkflowStepCanceled))
}

func TestWorkflowReportsAssignmentFailure(t *testing.T) {
	for _, tc := range []struct{ name, reason, diagnostic, want string }{
		{"with diagnostic", "Failed", "Provider returned HTTP 400 Bad Request", "Failed: Provider returned HTTP 400 Bad Request"},
		{"without diagnostic", "Failed", "", "Failed"},
		{"waiting diagnostic", "InputRequired", "Which branch should I use?", "InputRequired: Which branch should I use?"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			kube, err := client.New(cfg, client.Options{Scheme: NewScheme()})
			g.Expect(err).NotTo(HaveOccurred())
			set := createWorkflowTeam(t, g, kube)
			run := &v1.WorkflowRun{Spec: v1.WorkflowRunSpec{AgentSet: set.Name, Steps: []v1.WorkflowStep{
				workflowAgentStep("build"),
			}}}
			run.Namespace, run.GenerateName = set.Namespace, "workflow-run-"
			createWorkflowTestObject(t, g, kube, run)
			advanceWorkflow(t, g, kube, run, 4)
			work := readWorkflowAssignment(t, g, kube, run, 0)
			work.Status = v1.AssignmentStatus{Phase: v1.AssignmentFailed, Reason: tc.reason, Message: tc.diagnostic}
			g.Expect(kube.Status().Update(t.Context(), work)).To(Succeed())

			advanceWorkflow(t, g, kube, run, 2)
			g.Expect(run.Status.Phase).To(Equal(v1.WorkflowRunFailed))
			g.Expect(run.Status.Reason).To(Equal("AssignmentFailed"))
			g.Expect(run.Status.Steps[0].Message).To(Equal(tc.want))
			g.Expect(run.Status.Message).To(Equal("step build: " + tc.want))
		})
	}
}

func TestWorkflowCutoffPreventsQueuedAssignmentSend(t *testing.T) {
	for _, tc := range []struct {
		name   string
		phase  v1.AssignmentPhase
		reason string
	}{
		{name: "cancel", phase: v1.AssignmentCanceled, reason: "Canceled"},
		{name: "expire", phase: v1.AssignmentFailed, reason: "DeadlineExceeded"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			ctx := t.Context()
			kube, err := client.New(cfg, client.Options{Scheme: NewScheme()})
			g.Expect(err).NotTo(HaveOccurred())
			set := createWorkflowTeam(t, g, kube)
			claimKey := client.ObjectKey{Namespace: set.Namespace, Name: set.Name + "-0"}
			fakeGateway, err := fake.Start()
			g.Expect(err).NotTo(HaveOccurred())
			t.Cleanup(fakeGateway.Stop)
			agentKey := client.ObjectKey{Namespace: set.Namespace, Name: "workflow-agent"}
			fakeGateway.SetAgent(agentKey, "agent-uid", "agent-revision")
			apiConfig := kagent.Config{APIURL: fakeGateway.URL()}
			sessions, err := kagent.NewClient(apiConfig)
			g.Expect(err).NotTo(HaveOccurred())
			t.Cleanup(func() { g.Expect(sessions.Close()).To(Succeed()) })
			session, err := sessions.Create(ctx, agentKey, "binding-1", claimKey.Name)
			g.Expect(err).NotTo(HaveOccurred())
			tasks, err := kagent.NewGateway(apiConfig)
			g.Expect(err).NotTo(HaveOccurred())
			t.Cleanup(func() { g.Expect(tasks.Close()).To(Succeed()) })
			claim := &v1.AgentClaim{}
			g.Expect(kube.Get(ctx, claimKey, claim)).To(Succeed())
			claim.Status.Session.ID = session.ID
			g.Expect(kube.Status().Update(ctx, claim)).To(Succeed())

			run := &v1.WorkflowRun{Spec: v1.WorkflowRunSpec{AgentSet: set.Name, Steps: []v1.WorkflowStep{workflowAgentStep("build")}}}
			run.Namespace, run.GenerateName = "default", "workflow-run-"
			createWorkflowTestObject(t, g, kube, run)
			advanceWorkflow(t, g, kube, run, 4)
			work := readWorkflowAssignment(t, g, kube, run, 0)
			g.Expect(work.Status.TaskID).To(BeEmpty())
			g.Expect(work.Spec.Cancel).To(BeFalse())
			g.Expect(metav1.IsControlledBy(work, run)).To(BeTrue())

			if tc.name == "cancel" {
				run.Spec.Cancel = true
				g.Expect(kube.Update(ctx, run)).To(Succeed())
			} else {
				// Simulate the clock passing the absolute parent deadline while the child deadline still has time.
				run.Status.Deadline = new(metav1.NewTime(time.Now().Add(-time.Second)))
				g.Expect(kube.Status().Update(ctx, run)).To(Succeed())
			}
			// Observe the cutoff using the real WorkflowRun controller. It needs another turn to propagate the child Cancel.
			advanceWorkflow(t, g, kube, run, 1)
			g.Expect(run.Status.Phase).To(Equal(v1.WorkflowRunStopping))
			g.Expect(readWorkflowAssignment(t, g, kube, run, 0).Spec.Cancel).To(BeFalse())

			dispatcher := &seat.Reconciler{Client: kube, APIReader: kube, Tasks: tasks}
			for range 8 {
				_, err := dispatcher.Reconcile(ctx, ctrl.Request{NamespacedName: claimKey})
				g.Expect(err).NotTo(HaveOccurred())
			}
			work = readWorkflowAssignment(t, g, kube, run, 0)
			g.Expect(work.Status.Phase).To(Equal(tc.phase))
			g.Expect(work.Status.Reason).To(Equal(tc.reason))
			g.Expect(fakeGateway.Tasks(session.ID)).To(BeEmpty())
		})
	}
}

func TestWorkflowRunWithLeaseDispatchesThroughSeatReconciler(t *testing.T) {
	for _, kind := range []string{"repository", "scope"} {
		t.Run(kind, func(t *testing.T) {
			g := NewWithT(t)
			ctx := t.Context()
			kube, err := client.New(cfg, client.Options{Scheme: NewScheme()})
			g.Expect(err).NotTo(HaveOccurred())
			set := createWorkflowTeam(t, g, kube)
			claimKey := client.ObjectKey{Namespace: set.Namespace, Name: set.Name + "-0"}

			fakeGateway, err := fake.Start()
			g.Expect(err).NotTo(HaveOccurred())
			t.Cleanup(fakeGateway.Stop)
			agentKey := client.ObjectKey{Namespace: set.Namespace, Name: "workflow-agent"}
			fakeGateway.SetAgent(agentKey, "agent-uid", "agent-revision")
			apiConfig := kagent.Config{APIURL: fakeGateway.URL()}
			sessions, err := kagent.NewClient(apiConfig)
			g.Expect(err).NotTo(HaveOccurred())
			t.Cleanup(func() { g.Expect(sessions.Close()).To(Succeed()) })
			session, err := sessions.Create(ctx, agentKey, "binding-lease-"+kind, claimKey.Name)
			g.Expect(err).NotTo(HaveOccurred())
			tasks, err := kagent.NewGateway(apiConfig)
			g.Expect(err).NotTo(HaveOccurred())
			t.Cleanup(func() { g.Expect(tasks.Close()).To(Succeed()) })

			claim := &v1.AgentClaim{}
			g.Expect(kube.Get(ctx, claimKey, claim)).To(Succeed())
			claim.Status.Session.ID = session.ID
			g.Expect(kube.Status().Update(ctx, claim)).To(Succeed())

			run := &v1.WorkflowRun{Spec: v1.WorkflowRunSpec{
				AgentSet: set.Name,
				Steps:    []v1.WorkflowStep{workflowAgentStep("build")},
			}}
			var leaseRepoKey string
			if kind == "repository" {
				repoURL := startTestGitRepo(t, g)
				leaseRepoKey, err = change.RepositoryKey(repoURL)
				g.Expect(err).NotTo(HaveOccurred())
				run.Spec.RepositoryLease = &v1.WorkflowRepositoryLease{
					Repository:   repoURL,
					TargetBranch: "main",
					Mode:         v1.PathLeaseExclusive,
					Writes:       []v1.PathPattern{"cmd/**"},
				}
			} else {
				leaseRepoKey = "staging/checkout"
				run.Spec.Lease = &v1.WorkflowScopeLease{
					Scope:  leaseRepoKey,
					Mode:   v1.PathLeaseExclusive,
					Writes: []v1.PathPattern{"rings/canary/**"},
				}
			}
			run.Namespace, run.GenerateName = set.Namespace, "workflow-lease-"
			createWorkflowTestObject(t, g, kube, run)

			// Run workflow, pathlease, and seat reconcilers together with real PathLease holder formatting.
			leaseReconciler := &controller.PathLeaseReconciler{Client: kube, Recorder: events.NewFakeRecorder(16)}
			dispatcher := &seat.Reconciler{Client: kube, APIReader: kube, Tasks: tasks}

			advanceWorkflow(t, g, kube, run, 4)
			var leaseKey client.ObjectKey
			if kind == "repository" {
				leaseKey = client.ObjectKey{Namespace: run.Namespace, Name: run.RepositoryLeaseName()}
			} else {
				leaseKey = client.ObjectKey{Namespace: run.Namespace, Name: run.ScopeLeaseName()}
			}
			lease := &v1.PathLease{}
			g.Expect(kube.Get(ctx, leaseKey, lease)).To(Succeed())
			if kind == "repository" {
				g.Expect(lease.Spec.Holder).To(Equal(run.RepositoryLeaseHolder()))
			} else {
				g.Expect(lease.Spec.Holder).To(Equal(run.ScopeLeaseHolder()))
			}

			_, err = leaseReconciler.Reconcile(ctx, ctrl.Request{
				Namespace: run.Namespace, Name: leaseRepoKey,
			})
			g.Expect(err).NotTo(HaveOccurred())

			// WorkflowRun sees Held, captures BaseCommit (for repository leases), and creates the Assignment.
			advanceWorkflow(t, g, kube, run, 5)
			work := readWorkflowAssignment(t, g, kube, run, 0)
			g.Expect(work.Spec.ClaimName).To(Equal(claimKey.Name))

			// Seat reconciler validates the real workflow PathLease and dispatches to kagent.
			for range 6 {
				_, err = dispatcher.Reconcile(ctx, ctrl.Request{NamespacedName: claimKey})
				g.Expect(err).NotTo(HaveOccurred())
			}
			work = readWorkflowAssignment(t, g, kube, run, 0)
			g.Expect(work.Status.Phase).To(Equal(v1.AssignmentRunning))
			dispatched := fakeGateway.Tasks(session.ID)
			g.Expect(dispatched).To(HaveLen(1))

			// Complete the task and confirm WorkflowRun succeeds and releases its lease.
			fakeGateway.Settle(string(dispatched[0].ID), a2a.TaskStateCompleted, "done")
			for range 4 {
				_, err = dispatcher.Reconcile(ctx, ctrl.Request{NamespacedName: claimKey})
				g.Expect(err).NotTo(HaveOccurred())
			}
			work = readWorkflowAssignment(t, g, kube, run, 0)
			g.Expect(work.Status.Phase).To(Equal(v1.AssignmentSucceeded))

			advanceWorkflow(t, g, kube, run, 4)
			g.Expect(run.Status.Phase).To(Equal(v1.WorkflowRunSucceeded))
			g.Expect(apierrors.IsNotFound(kube.Get(ctx, leaseKey, &v1.PathLease{}))).To(BeTrue())
		})
	}
}

func startTestGitRepo(t *testing.T, g Gomega) string {
	t.Helper()
	root := t.TempDir()
	bare := filepath.Join(root, "repo.git")
	runGit := func(args ...string) string {
		cmd := exec.CommandContext(t.Context(), "git", append([]string{"--git-dir", bare}, args...)...)
		out, err := cmd.CombinedOutput()
		g.Expect(err).NotTo(HaveOccurred(), "git %v failed: %s", args, out)
		return strings.TrimSpace(string(out))
	}
	runGit("init", "--bare")
	runGit("config", "user.name", "kslip Test")
	runGit("config", "user.email", "kslip@example.com")
	tree := runGit("mktree")
	base := runGit("commit-tree", tree, "-m", "initial")
	runGit("update-ref", "refs/heads/main", base)

	gitPath, err := exec.LookPath("git")
	g.Expect(err).NotTo(HaveOccurred())
	server := httptest.NewServer(&cgi.Handler{
		Path: gitPath,
		Args: []string{"http-backend"},
		Env:  []string{"GIT_PROJECT_ROOT=" + root, "GIT_HTTP_EXPORT_ALL=1"},
	})
	t.Cleanup(server.Close)
	return server.URL + "/repo.git"
}

func TestWorkflowWakesWhenAssignmentQueueEmpties(t *testing.T) {
	g := NewWithT(t)
	ctx := t.Context()
	kube, err := client.NewWithWatch(cfg, client.Options{Scheme: NewScheme()})
	g.Expect(err).NotTo(HaveOccurred())
	set := createWorkflowTeam(t, g, kube)
	var blocker *v1.Assignment
	for _, index := range []string{"2", "1", "0"} {
		blocker = &v1.Assignment{Spec: v1.AssignmentSpec{ClaimName: set.Name + "-" + index, Text: "Already queued"}}
		blocker.Namespace, blocker.GenerateName = set.Namespace, "wake-work-"
		createWorkflowTestObject(t, g, kube, blocker)
	}
	run := &v1.WorkflowRun{Spec: v1.WorkflowRunSpec{AgentSet: set.Name, Steps: []v1.WorkflowStep{workflowAgentStep("build")}}}
	run.Namespace, run.GenerateName = set.Namespace, "wake-run-"
	createWorkflowTestObject(t, g, kube, run)
	runKey := client.ObjectKeyFromObject(run)
	manager, err := ctrl.NewManager(cfg, ctrl.Options{
		Scheme: NewScheme(), Metrics: metricsserver.Options{BindAddress: "0"},
		Controller: config.Controller{SkipNameValidation: new(true)},
	})
	g.Expect(err).NotTo(HaveOccurred())
	// Observe a live queue check before releasing a seat.
	var scans atomic.Int32
	reader := interceptor.NewClient(kube, interceptor.Funcs{
		List: func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
			err := c.List(ctx, list, opts...)
			listOptions := (&client.ListOptions{}).ApplyOptions(opts)
			if _, ok := list.(*v1.AssignmentList); ok && err == nil && listOptions.FieldSelector != nil {
				claim, matched := listOptions.FieldSelector.RequiresExactMatch("spec.claimName")
				if !matched || claim == set.Name+"-2" {
					scans.Add(1)
				}
			}
			return err
		},
	})
	reconciler := &workflow.Reconciler{Client: manager.GetClient(), APIReader: reader}
	g.Expect(reconciler.SetupWithManager(manager)).To(Succeed())
	managerCtx, cancel := context.WithCancel(ctx)
	stopped := make(chan error, 1)
	go func() { stopped <- manager.Start(managerCtx) }()
	t.Cleanup(func() {
		cancel()
		g.Eventually(stopped).WithTimeout(10 * time.Second).Should(Receive(Succeed()))
	})
	g.Eventually(func(g Gomega) {
		g.Expect(kube.Get(ctx, runKey, run)).To(Succeed())
		g.Expect(run.Status.Steps).To(HaveLen(1))
		g.Expect(run.Status.Steps[0].Reason).To(Equal("WaitingForSeat"))
	}).WithTimeout(15 * time.Second).WithPolling(100 * time.Millisecond).Should(Succeed())

	g.Eventually(scans.Load).WithTimeout(2 * time.Second).Should(BeNumerically(">=", 1))

	// No claim status changes when work leaves an unreserved seat's queue.
	blocker.Status.Phase = v1.AssignmentCanceled
	g.Expect(kube.Status().Update(ctx, blocker)).To(Succeed())
	g.Eventually(func(g Gomega) {
		g.Expect(kube.Get(ctx, runKey, run)).To(Succeed())
		g.Expect(run.Status.Steps[0].ClaimName).To(Equal(blocker.Spec.ClaimName))
	}).WithTimeout(2 * time.Second).WithPolling(100 * time.Millisecond).Should(Succeed())
}

func TestSeatSelectionChecksLiveWhenQueueHintsAreStale(t *testing.T) {
	g := NewWithT(t)
	ctx := t.Context()
	kube, err := client.NewWithWatch(cfg, client.Options{Scheme: NewScheme()})
	g.Expect(err).NotTo(HaveOccurred())
	namespace := &corev1.Namespace{}
	namespace.GenerateName = "seat-selection-"
	createWorkflowTestObject(t, g, kube, namespace)
	claims := make([]*v1.AgentClaim, 2)
	queued := make([]*v1.Assignment, 0, len(claims))
	for i := range claims {
		claims[i] = &v1.AgentClaim{Namespace: namespace.Name, Name: fmt.Sprintf("worker-%d", i)}
		work := &v1.Assignment{Spec: v1.AssignmentSpec{ClaimName: claims[i].Name, Text: "Existing work"}}
		work.Namespace, work.GenerateName = namespace.Name, "queued-"
		createWorkflowTestObject(t, g, kube, work)
		queued = append(queued, work)
	}
	hints := fakeclient.NewClientBuilder().WithScheme(NewScheme()).
		WithIndex(&v1.Assignment{}, seat.AssignmentQueueIndex, seat.AssignmentQueueKey).
		WithObjects(queued[0].DeepCopy(), queued[1].DeepCopy()).Build()

	lists := 0
	live := interceptor.NewClient(kube, interceptor.Funcs{
		List: func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
			lists++
			return c.List(ctx, list, opts...)
		},
	})
	name, err := seat.SelectIdle(ctx, live, hints, claims, nil)
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(name).To(BeEmpty())
	g.Expect(lists).To(Equal(1), "busy candidates share one live list")

	queued[1].Status.Phase = v1.AssignmentSucceeded
	g.Expect(kube.Status().Update(ctx, queued[1])).To(Succeed())
	lists = 0
	name, err = seat.SelectIdle(ctx, live, hints, claims, nil)
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(name).To(Equal(claims[1].Name), "a stale busy hint cannot hide the only idle seat")
	g.Expect(lists).To(Equal(1))

	g.Expect(hints.Delete(ctx, queued[0])).To(Succeed())
	lists = 0
	name, err = seat.SelectIdle(ctx, live, hints, claims, nil)
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(name).To(Equal(claims[1].Name), "a stale empty hint cannot select a busy seat")
	g.Expect(lists).To(Equal(2))
}

func workflowAgentStep(name string) v1.WorkflowStep {
	return v1.WorkflowStep{Name: name, Agent: &v1.WorkflowAgentStep{Group: "worker", Instructions: "Run " + name}}
}

func createWorkflowTeam(t *testing.T, g Gomega, kube client.Client) *v1.AgentSet {
	t.Helper()
	group := v1.ClaimGroup{Name: "worker", Replicas: new(int32(3))}
	group.Template.Spec.AgentRef.Name = "workflow-agent"
	set := &v1.AgentSet{Spec: v1.AgentSetSpec{Claims: []v1.ClaimGroup{group}}}
	set.Namespace, set.GenerateName = "default", "workflow-team-"
	createWorkflowTestObject(t, g, kube, set)
	for _, index := range []string{"0", "1", "2"} {
		claim := &v1.AgentClaim{Spec: group.Template.Spec}
		claim.Namespace, claim.Name = set.Namespace, set.Name+"-"+index
		claim.Labels = map[string]string{
			v1.LabelAgentSetName: set.Name, v1.LabelClaimGroup: group.Name, v1.LabelClaimIndex: index,
		}
		claim.OwnerReferences = []metav1.OwnerReference{*metav1.NewControllerRef(set, v1.GroupVersion.WithKind("AgentSet"))}
		createWorkflowTestObject(t, g, kube, claim)
		claim.Status = v1.AgentClaimStatus{Phase: v1.AgentClaimBound, Session: &v1.BoundSession{ID: "session-" + index}}
		g.Expect(kube.Status().Update(t.Context(), claim)).To(Succeed())
	}
	return set
}

func createWorkflowTestObject(t testing.TB, g Gomega, kube client.Client, object client.Object) {
	t.Helper()
	g.Expect(kube.Create(t.Context(), object)).To(Succeed())
	t.Cleanup(func() { _ = kube.Delete(context.Background(), object) })
}

func advanceWorkflow(t *testing.T, g Gomega, kube client.Client, run *v1.WorkflowRun, count int) {
	t.Helper()
	key := client.ObjectKeyFromObject(run)
	for range count {
		r := &workflow.Reconciler{Client: kube}
		_, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: key})
		g.Expect(err).NotTo(HaveOccurred())
	}
	g.Expect(kube.Get(t.Context(), key, run)).To(Succeed())
}

func readWorkflowAssignment(t *testing.T, g Gomega, kube client.Client, run *v1.WorkflowRun, index int) *v1.Assignment {
	t.Helper()
	work := &v1.Assignment{}
	key := client.ObjectKey{Namespace: run.Namespace, Name: run.Status.Steps[index].AssignmentName}
	g.Expect(kube.Get(t.Context(), key, work)).To(Succeed())
	return work
}

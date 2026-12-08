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

package seat

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/a2aproject/a2a-go/v2/a2a"
	. "github.com/onsi/gomega"
	"google.golang.org/grpc/codes"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/events"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	fakekube "sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	v1 "github.com/kslip-dev/kslip/api/v1alpha1"
	"github.com/kslip-dev/kslip/internal/kagent"
	fakekagent "github.com/kslip-dev/kslip/internal/kagent/fake"
)

type seatBench struct {
	t       *testing.T
	g       *WithT
	server  *fakekagent.Server
	key     client.ObjectKey
	session string
	r       *Reconciler
}

func newSeatBench(t *testing.T) *seatBench {
	t.Helper()
	g := NewWithT(t)
	server, err := fakekagent.Start()
	g.Expect(err).NotTo(HaveOccurred())
	t.Cleanup(server.Stop)

	const namespace = "team"
	key := client.ObjectKey{Namespace: namespace, Name: "builder"}
	server.SetAgent(key, "agent-uid", "agent-revision")
	cfg := kagent.Config{APIURL: server.URL()}
	sessions, err := kagent.NewClient(cfg)
	g.Expect(err).NotTo(HaveOccurred())
	t.Cleanup(func() { g.Expect(sessions.Close()).To(Succeed()) })
	session, err := sessions.Create(t.Context(), key, "binding-1", key.Name)
	g.Expect(err).NotTo(HaveOccurred())
	gateway, err := kagent.NewGateway(cfg)
	g.Expect(err).NotTo(HaveOccurred())
	t.Cleanup(func() { g.Expect(gateway.Close()).To(Succeed()) })

	scheme := runtime.NewScheme()
	g.Expect(v1.AddToScheme(scheme)).To(Succeed())
	claim := &v1.AgentClaim{
		Namespace: namespace, Name: key.Name, UID: "claim-1",
		Status: v1.AgentClaimStatus{
			Phase: v1.AgentClaimBound, Bindings: 1, Session: &v1.BoundSession{ID: session.ID, Revision: "agent-revision", AgentUID: "agent-uid"},
		},
	}
	kube := fakekube.NewClientBuilder().WithScheme(scheme).WithObjects(claim).
		WithStatusSubresource(&v1.AgentClaim{}, &v1.Assignment{}, &v1.Change{}, &v1.WorkflowRun{}).
		WithInterceptorFuncs(interceptor.Funcs{List: listSeatBench}).
		Build()
	return &seatBench{
		t: t, g: g, server: server, key: key, session: session.ID,
		r: &Reconciler{Client: kube, Tasks: gateway, Sessions: sessions},
	}
}

// The fake client only supports equality field selectors. The API server
// validates the queue's actual field selector in the manager tests.
func listSeatBench(ctx context.Context, c client.WithWatch, out client.ObjectList, opts ...client.ListOption) error {
	queue, ok := out.(*v1.AssignmentList)
	options := (&client.ListOptions{}).ApplyOptions(opts)
	if !ok || options.FieldSelector == nil {
		return c.List(ctx, out, opts...)
	}
	if err := c.List(ctx, queue, client.InNamespace(options.Namespace)); err != nil {
		return err
	}
	queue.Items = slices.DeleteFunc(queue.Items, func(work v1.Assignment) bool {
		return !options.FieldSelector.Matches(fields.Set{claimField: work.Spec.ClaimName, phaseField: string(work.Status.Phase)})
	})
	return nil
}

func (s *seatBench) create(name string, at time.Time, owned bool) *v1.Assignment {
	s.t.Helper()
	work := &v1.Assignment{
		Namespace: s.key.Namespace, Name: name, UID: types.UID(name + "-uid"), CreationTimestamp: metav1.NewTime(at),
		Spec: v1.AssignmentSpec{ClaimName: s.key.Name, Text: "Run " + name, CancelOnWait: owned},
	}
	s.g.Expect(s.r.Create(s.t.Context(), work)).To(Succeed())
	return work
}

func (s *seatBench) update(work *v1.Assignment, change func(*v1.Assignment)) {
	s.t.Helper()
	s.g.Expect(s.r.Get(s.t.Context(), client.ObjectKeyFromObject(work), work)).To(Succeed())
	change(work)
	s.g.Expect(s.r.Update(s.t.Context(), work)).To(Succeed())
}

func (s *seatBench) reconcile() error {
	s.t.Helper()
	_, err := s.r.Reconcile(s.t.Context(), ctrl.Request{NamespacedName: s.key})
	return err
}

func (s *seatBench) retain(work *v1.Assignment) (ctrl.Result, error) {
	s.t.Helper()
	retention := &assignmentRetentionReconciler{Reconciler: s.r}
	return retention.Reconcile(s.t.Context(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(work)})
}

func (s *seatBench) phase(work *v1.Assignment, phase v1.AssignmentPhase) {
	s.t.Helper()
	for range 25 {
		s.g.Expect(s.r.Get(s.t.Context(), client.ObjectKeyFromObject(work), work)).To(Succeed())
		if work.Status.Phase == phase {
			return
		}
		s.g.Expect(s.reconcile()).To(Succeed())
	}
	s.t.Fatalf("assignment %s stays in phase %s, want %s", work.Name, work.Status.Phase, phase)
}

func TestDispatchRecoversAnAcceptedSendAcrossControllerRestart(t *testing.T) {
	b := newSeatBench(t)
	work := b.create("first", time.Now(), false)
	b.phase(work, v1.AssignmentSending)
	b.g.Expect(work.Status.SessionID).To(Equal(b.session))
	b.server.LoseNextResponses(codes.Unavailable)
	b.g.Expect(b.reconcile()).NotTo(Succeed())
	tasks := b.server.Tasks(b.session)
	b.g.Expect(tasks).To(HaveLen(1))

	// Recreate the reconciler with just its durable API state. The previous
	// attempt's local call window has passed, while kagent retains its task.
	b.r = &Reconciler{Client: b.r.Client, Tasks: b.r.Tasks}
	b.g.Expect(b.r.Get(t.Context(), client.ObjectKeyFromObject(work), work)).To(Succeed())
	b.g.Expect(work.Status.SendUntil).NotTo(BeNil())
	b.g.Expect(work.Status.TaskID).To(BeEmpty())
	work.Status.SendUntil = new(metav1.NewTime(time.Now().Add(-time.Second)))
	b.g.Expect(b.r.Status().Update(t.Context(), work)).To(Succeed())
	b.phase(work, v1.AssignmentRunning)
	b.g.Expect(work.Status.TaskID).To(Equal(string(tasks[0].ID)))
	b.g.Expect(b.server.Tasks(b.session)).To(HaveLen(1))
}

func TestDispatchCancelsAnAcceptedSendWithNoRecordedTask(t *testing.T) {
	b := newSeatBench(t)
	work := b.create("first", time.Now(), true)
	b.phase(work, v1.AssignmentSending)
	b.server.LoseNextResponses(codes.Unavailable)
	b.g.Expect(b.reconcile()).NotTo(Succeed())
	b.update(work, func(work *v1.Assignment) { work.Spec.Cancel = true })
	b.phase(work, v1.AssignmentCanceled)
	tasks := b.server.Tasks(b.session)
	b.g.Expect(tasks).To(HaveLen(1))
	b.g.Expect(tasks[0].Status.State).To(Equal(a2a.TaskStateCanceled))
	b.g.Expect(work.Status.TaskID).To(Equal(string(tasks[0].ID)))
}

func TestDispatchPreservesACompletedTaskWhenTheSendResponseWasLost(t *testing.T) {
	b := newSeatBench(t)
	work := b.create("first", time.Now(), false)
	b.phase(work, v1.AssignmentSending)
	b.server.LoseNextResponses(codes.Unavailable)
	b.g.Expect(b.reconcile()).NotTo(Succeed())
	tasks := b.server.Tasks(b.session)
	b.g.Expect(tasks).To(HaveLen(1))
	b.server.Settle(string(tasks[0].ID), a2a.TaskStateCompleted, "finished")

	b.update(work, func(work *v1.Assignment) { work.Spec.Cancel = true })
	b.phase(work, v1.AssignmentSucceeded)
	b.g.Expect(work.Status.TaskID).To(Equal(string(tasks[0].ID)))
	b.g.Expect(work.Status.Text).To(Equal("finished"))
	b.g.Expect(b.server.Tasks(b.session)).To(HaveLen(1))
}

func TestDispatchRequiresTheOwningWorkflow(t *testing.T) {
	for _, name := range []string{"missing", "replaced", "stopped"} {
		t.Run(name, func(t *testing.T) {
			b := newSeatBench(t)
			run := newAssignmentWorkflow(b)
			ref := *metav1.NewControllerRef(run, v1.GroupVersion.WithKind("WorkflowRun"))
			want := stopWorkflowLost
			switch name {
			case "replaced":
				run.UID = "replacement"
				b.g.Expect(b.r.Create(t.Context(), run)).To(Succeed())
			case "stopped":
				run.Status.Phase = v1.WorkflowRunFailed
				b.g.Expect(b.r.Create(t.Context(), run)).To(Succeed())
				want = stopWorkflowStopped
			}
			work := b.create("first", time.Now(), true)
			b.update(work, func(work *v1.Assignment) { work.OwnerReferences = []metav1.OwnerReference{ref} })
			b.phase(work, v1.AssignmentFailed)
			b.g.Expect(work.Status.Reason).To(Equal(want))
			b.g.Expect(b.server.Tasks(b.session)).To(BeEmpty())
		})
	}
}

func TestDispatchDoesNotStartAfterTheWorkflowLosesItsRepositoryLease(t *testing.T) {
	b := newSeatBench(t)
	run := newAssignmentWorkflow(b)
	run.Spec.RepositoryLease = &v1.WorkflowRepositoryLease{
		Repository: "https://git.example.org/team/repo", TargetBranch: "main", Writes: []v1.PathPattern{"cmd/**"},
	}
	run.Status.RepositoryLeaseUID = "lost-lease"
	b.g.Expect(b.r.Create(t.Context(), run)).To(Succeed())

	work := b.create("first", time.Now(), true)
	b.update(work, func(work *v1.Assignment) {
		work.OwnerReferences = []metav1.OwnerReference{*metav1.NewControllerRef(run, v1.GroupVersion.WithKind("WorkflowRun"))}
	})
	b.phase(work, v1.AssignmentFailed)
	b.g.Expect(work.Status.Reason).To(Equal(stopWorkflowStopped))
	b.g.Expect(b.server.Tasks(b.session)).To(BeEmpty())
}

func TestDispatchChecksWorkflowLeaseHolders(t *testing.T) {
	for _, kind := range []string{"repository", "scope"} {
		for _, tc := range []struct {
			name        string
			holder      func(*v1.WorkflowRun) string
			leaseUID    types.UID
			missing     bool
			wantPhase   v1.AssignmentPhase
			wantReason  string
			wantTaskLen int
		}{
			{
				name: "formatted holder",
				holder: func(run *v1.WorkflowRun) string {
					if kind == "repository" {
						return run.RepositoryLeaseHolder()
					}
					return run.ScopeLeaseHolder()
				},
				leaseUID:    "lease-uid-1",
				wantPhase:   v1.AssignmentRunning,
				wantTaskLen: 1,
			},
			{
				name: "legacy name holder",
				holder: func(run *v1.WorkflowRun) string {
					if kind == "repository" {
						return run.RepositoryLeaseName()
					}
					return run.ScopeLeaseName()
				},
				leaseUID:    "lease-uid-1",
				wantPhase:   v1.AssignmentRunning,
				wantTaskLen: 1,
			},
			{
				name: "wrong holder",
				holder: func(*v1.WorkflowRun) string {
					return "WorkflowRun/other/other-uid/repo"
				},
				leaseUID:    "lease-uid-1",
				wantPhase:   v1.AssignmentFailed,
				wantReason:  stopWorkflowStopped,
				wantTaskLen: 0,
			},
			{
				name: "wrong uid",
				holder: func(run *v1.WorkflowRun) string {
					if kind == "repository" {
						return run.RepositoryLeaseHolder()
					}
					return run.ScopeLeaseHolder()
				},
				leaseUID:    "different-lease-uid",
				wantPhase:   v1.AssignmentFailed,
				wantReason:  stopWorkflowStopped,
				wantTaskLen: 0,
			},
			{
				name:        "missing lease",
				missing:     true,
				wantPhase:   v1.AssignmentFailed,
				wantReason:  stopWorkflowStopped,
				wantTaskLen: 0,
			},
		} {
			t.Run(kind+"/"+tc.name, func(t *testing.T) {
				b := newSeatBench(t)
				run := newAssignmentWorkflow(b)
				var leaseName, repo string
				if kind == "repository" {
					run.Spec.RepositoryLease = &v1.WorkflowRepositoryLease{
						Repository: "https://git.example.org/team/repo", TargetBranch: "main", Writes: []v1.PathPattern{"cmd/**"},
					}
					run.Status.RepositoryLeaseUID = "lease-uid-1"
					leaseName = run.RepositoryLeaseName()
					repo = "git.example.org/team/repo"
				} else {
					run.Spec.Lease = &v1.WorkflowScopeLease{
						Scope: "prod/checkout", Writes: []v1.PathPattern{"rings/canary/**"},
					}
					run.Status.LeaseUID = "lease-uid-1"
					leaseName = run.ScopeLeaseName()
					repo = "prod/checkout"
				}
				b.g.Expect(b.r.Create(t.Context(), run)).To(Succeed())

				if !tc.missing {
					lease := &v1.PathLease{
						Namespace:  run.Namespace,
						Name:       leaseName,
						UID:        tc.leaseUID,
						Generation: 2,
						Spec: v1.PathLeaseSpec{
							Repository:           repo,
							Holder:               tc.holder(run),
							Mode:                 v1.PathLeaseExclusive,
							Writes:               []v1.PathPattern{"cmd/**"},
							LeaseDurationSeconds: 300,
							RenewTime:            new(metav1.NewMicroTime(time.Now())),
						},
						Status: v1.PathLeaseStatus{
							Phase:              v1.PathLeaseHeld,
							ObservedGeneration: 2,
						},
					}
					b.g.Expect(b.r.Create(t.Context(), lease)).To(Succeed())
				}

				work := b.create("first", time.Now(), true)
				b.update(work, func(work *v1.Assignment) {
					work.OwnerReferences = []metav1.OwnerReference{*metav1.NewControllerRef(run, v1.GroupVersion.WithKind("WorkflowRun"))}
				})
				b.phase(work, tc.wantPhase)
				if tc.wantReason != "" {
					b.g.Expect(work.Status.Reason).To(Equal(tc.wantReason))
				}
				b.g.Expect(b.server.Tasks(b.session)).To(HaveLen(tc.wantTaskLen))
			})
		}
	}
}

func TestDispatchRecoversAnAmbiguousSendAfterWorkflowCancellation(t *testing.T) {
	b := newSeatBench(t)
	run := newAssignmentWorkflow(b)
	b.g.Expect(b.r.Create(t.Context(), run)).To(Succeed())
	work := b.create("first", time.Now(), true)
	b.update(work, func(work *v1.Assignment) {
		work.OwnerReferences = []metav1.OwnerReference{*metav1.NewControllerRef(run, v1.GroupVersion.WithKind("WorkflowRun"))}
	})
	b.phase(work, v1.AssignmentSending)
	b.server.LoseNextResponses(codes.Unavailable)
	b.g.Expect(b.reconcile()).NotTo(Succeed())
	b.g.Expect(b.server.Tasks(b.session)).To(HaveLen(1))

	run.Spec.Cancel = true
	b.g.Expect(b.r.Update(t.Context(), run)).To(Succeed())
	b.g.Expect(b.r.Get(t.Context(), client.ObjectKeyFromObject(work), work)).To(Succeed())
	b.g.Expect(work.Status.TaskID).To(BeEmpty())
	b.g.Expect(work.Status.SendUntil).NotTo(BeNil())
	work.Status.SendUntil = new(metav1.NewTime(time.Now().Add(-time.Second)))
	b.g.Expect(b.r.Status().Update(t.Context(), work)).To(Succeed())

	b.phase(work, v1.AssignmentCanceled)
	tasks := b.server.Tasks(b.session)
	b.g.Expect(tasks).To(HaveLen(1))
	b.g.Expect(tasks[0].Status.State).To(Equal(a2a.TaskStateCanceled))
	b.g.Expect(work.Status.TaskID).To(Equal(string(tasks[0].ID)))
}

func newAssignmentWorkflow(b *seatBench) *v1.WorkflowRun {
	run := &v1.WorkflowRun{Status: v1.WorkflowRunStatus{
		Phase: v1.WorkflowRunRunning, Deadline: new(metav1.NewTime(time.Now().Add(time.Minute))),
	}}
	run.Namespace, run.Name, run.UID = b.key.Namespace, "workflow", "workflow-uid"
	return run
}

func TestDispatchQueuesWorkAndResumesTheWaitingTask(t *testing.T) {
	b := newSeatBench(t)
	now := time.Now()
	first := b.create("z-first", now.Add(-time.Second), false)
	second := b.create("a-second", now, false)
	b.phase(first, v1.AssignmentRunning)
	b.phase(second, v1.AssignmentPending)
	taskID := first.Status.TaskID
	b.server.Settle(taskID, a2a.TaskStateInputRequired, "What name?")
	b.phase(first, v1.AssignmentInputRequired)
	b.g.Expect(first.Status.Text).To(Equal("What name?"))
	b.g.Expect(b.server.Tasks(b.session)).To(HaveLen(1))

	b.update(first, func(work *v1.Assignment) { work.Spec.Reply = &v1.AssignmentReply{ID: "one", Text: "Use cart."} })
	b.phase(first, v1.AssignmentRunning)
	b.g.Expect(first.Status.TaskID).To(Equal(taskID))
	b.server.Settle(taskID, a2a.TaskStateInputRequired, "Which package?")
	b.phase(first, v1.AssignmentInputRequired)
	b.g.Expect(b.reconcile()).To(Succeed())
	tasks := b.server.Tasks(b.session)
	b.g.Expect(tasks).To(HaveLen(1))
	b.g.Expect(tasks[0].History).To(HaveLen(2), "the same reply is not delivered again")

	b.server.Settle(taskID, a2a.TaskStateCompleted, "Done")
	b.phase(first, v1.AssignmentSucceeded)
	b.phase(second, v1.AssignmentRunning)
	b.g.Expect(b.server.Tasks(b.session)).To(HaveLen(2))
}

func TestDispatchStopsOwnedWorkWaitingForInput(t *testing.T) {
	b := newSeatBench(t)
	work := b.create("first", time.Now(), true)
	b.phase(work, v1.AssignmentRunning)
	b.server.Settle(work.Status.TaskID, a2a.TaskStateInputRequired, "A question")
	b.phase(work, v1.AssignmentFailed)
	b.g.Expect(work.Status.Reason).To(Equal("InputRequired"))
	b.g.Expect(work.Status.Message).To(Equal("The assignment stopped because it needed an answer"))
	b.g.Expect(b.server.Tasks(b.session)[0].Status.State).To(Equal(a2a.TaskStateCanceled))
}

func TestDispatchPreservesWaitingDiagnosticAfterCancellationRetry(t *testing.T) {
	const question = "Which branch should I use? "
	const narration = "I am checking the branch."
	b := newSeatBench(t)
	work := b.create("first", time.Now(), true)
	b.phase(work, v1.AssignmentRunning)
	status := a2a.TaskStatus{State: a2a.TaskStateInputRequired,
		Message: a2a.NewMessage(a2a.MessageRoleAgent, a2a.NewTextPart(question+strings.Repeat("界", 1024)))}
	b.server.SettleWithStatus(work.Status.TaskID, status, narration)
	b.phase(work, v1.AssignmentStopping)
	diagnostic := work.Status.Message
	b.g.Expect(diagnostic).To(HavePrefix(question))
	b.g.Expect(len(diagnostic)).To(BeNumerically("<=", 1024))
	b.g.Expect(utf8.ValidString(diagnostic)).To(BeTrue())

	b.server.FailNext(codes.Unavailable)
	b.g.Expect(b.reconcile()).NotTo(Succeed())
	b.g.Expect(b.r.Get(t.Context(), client.ObjectKeyFromObject(work), work)).To(Succeed())
	b.g.Expect(work.Status.Reason).To(Equal("StopUnconfirmed"))
	b.g.Expect(work.Status.Message).To(Equal(diagnostic))

	b.phase(work, v1.AssignmentFailed)
	b.g.Expect(work.Status.Reason).To(Equal("InputRequired"))
	b.g.Expect(work.Status.Message).To(Equal(diagnostic))
	b.g.Expect(work.Status.Text).To(Equal(narration))
}

func TestDispatchRecordsTerminalDiagnostic(t *testing.T) {
	const detail = "Provider returned HTTP 400 Bad Request"
	const narration = "I am checking the branch."
	cases := []struct {
		name   string
		state  a2a.TaskState
		detail string
		want   string
	}{
		{"failed", a2a.TaskStateFailed, detail, detail},
		{"rejected", a2a.TaskStateRejected, detail, detail},
		{"missing detail", a2a.TaskStateFailed, "", "The kagent task failed"},
		{"bounded detail", a2a.TaskStateFailed, detail + " " + strings.Repeat("界", 1024), detail},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			b := newSeatBench(t)
			work := b.create("first", time.Now(), false)
			b.phase(work, v1.AssignmentRunning)
			terminal := a2a.TaskStatus{State: tc.state}
			if tc.detail != "" {
				terminal.Message = a2a.NewMessage(a2a.MessageRoleAgent, a2a.NewTextPart(tc.detail))
			}
			b.server.SettleWithStatus(work.Status.TaskID, terminal, narration)
			b.phase(work, v1.AssignmentFailed)
			b.g.Expect(work.Status.Message).To(HavePrefix(tc.want))
			b.g.Expect(work.Status.Message).NotTo(ContainSubstring(narration))
			b.g.Expect(len(work.Status.Message)).To(BeNumerically("<=", 1024))
			b.g.Expect(utf8.ValidString(work.Status.Message)).To(BeTrue())
			b.g.Expect(work.Status.Text).To(Equal(narration))
		})
	}
}

func TestDispatchPreservesCompletionWhenAReplyArrivesLate(t *testing.T) {
	b := newSeatBench(t)
	work := b.create("first", time.Now(), false)
	b.phase(work, v1.AssignmentRunning)
	b.server.Settle(work.Status.TaskID, a2a.TaskStateInputRequired, "Need an answer")
	b.phase(work, v1.AssignmentInputRequired)
	b.update(work, func(work *v1.Assignment) {
		work.Spec.Reply = &v1.AssignmentReply{ID: "late", Text: "Use cart."}
	})
	b.phase(work, v1.AssignmentSending)
	b.server.Settle(work.Status.TaskID, a2a.TaskStateCompleted, "Finished before the reply")

	b.phase(work, v1.AssignmentSucceeded)
	b.g.Expect(work.Status.Text).To(Equal("Finished before the reply"))
	b.g.Expect(work.Status.FinishedAt).NotTo(BeNil())
	b.g.Expect(b.server.Tasks(b.session)[0].History).To(HaveLen(1))
}

func TestDispatchReleasesSeatAfterInputTimeout(t *testing.T) {
	b := newSeatBench(t)
	now := time.Now()
	work := b.create("first", now, false)
	b.update(work, func(work *v1.Assignment) { work.Spec.InputTimeoutSeconds = new(int32(300)) })
	next := b.create("next", now.Add(time.Second), false)
	b.phase(work, v1.AssignmentRunning)
	b.server.Settle(work.Status.TaskID, a2a.TaskStateAuthRequired, "Need authorization")
	b.phase(work, v1.AssignmentAuthRequired)
	b.g.Expect(work.Status.InputDeadline).NotTo(BeNil())
	b.g.Expect(time.Until(work.Status.InputDeadline.Time)).To(BeNumerically("~", 5*time.Minute, 2*time.Second))
	work.Status.InputDeadline = new(metav1.NewTime(time.Now().Add(-time.Second)))
	b.g.Expect(b.r.Status().Update(t.Context(), work)).To(Succeed())

	b.phase(work, v1.AssignmentFailed)
	b.g.Expect(work.Status.Reason).To(Equal(stopInputDeadline))
	b.g.Expect(b.server.Tasks(b.session)[0].Status.State).To(Equal(a2a.TaskStateCanceled))
	b.phase(next, v1.AssignmentRunning)
}

func TestDispatchKeepsReplyWhenItsResponseIsLost(t *testing.T) {
	b := newSeatBench(t)
	work := b.create("first", time.Now(), false)
	b.update(work, func(work *v1.Assignment) { work.Spec.InputTimeoutSeconds = new(int32(300)) })
	b.phase(work, v1.AssignmentRunning)
	b.server.Settle(work.Status.TaskID, a2a.TaskStateInputRequired, "Need an answer")
	b.phase(work, v1.AssignmentInputRequired)
	b.update(work, func(work *v1.Assignment) {
		work.Spec.Reply = &v1.AssignmentReply{ID: "answer", Text: "Use cart."}
	})
	b.phase(work, v1.AssignmentSending)
	b.g.Expect(work.Status.InputDeadline).To(BeNil(), "the caller met the input deadline")
	b.server.LoseNextResponses(codes.Unavailable)
	b.g.Expect(b.reconcile()).NotTo(Succeed())

	b.g.Expect(b.r.Get(t.Context(), client.ObjectKeyFromObject(work), work)).To(Succeed())
	work.Status.SendUntil = new(metav1.NewTime(time.Now().Add(-time.Second)))
	b.g.Expect(b.r.Status().Update(t.Context(), work)).To(Succeed())
	b.phase(work, v1.AssignmentRunning)
	b.g.Expect(b.server.Tasks(b.session)[0].History).To(HaveLen(2), "the reply is accepted once")
}

func TestDispatchPreservesLargeJSONTextResult(t *testing.T) {
	b := newSeatBench(t)
	work := b.create("first", time.Now(), false)
	b.phase(work, v1.AssignmentRunning)
	jsonText := `{"value":"` + strings.Repeat("x", maxResultText) + `"}`
	b.server.Settle(work.Status.TaskID, a2a.TaskStateCompleted, jsonText)
	b.phase(work, v1.AssignmentSucceeded)
	b.g.Expect(work.Status.Text).To(HaveLen(maxResultText))
	b.g.Expect(work.Status.Data).To(Equal(jsonText))
}

func TestDispatchDeletesAnAssignmentAfterStoppingItsTask(t *testing.T) {
	b := newSeatBench(t)
	work := b.create("first", time.Now(), false)
	b.phase(work, v1.AssignmentRunning)
	b.g.Expect(b.r.Delete(t.Context(), work)).To(Succeed())
	b.phase(work, v1.AssignmentCanceled)
	_, err := b.retain(work)
	b.g.Expect(err).NotTo(HaveOccurred())
	err = b.r.Get(t.Context(), client.ObjectKeyFromObject(work), work)
	b.g.Expect(apierrors.IsNotFound(err)).To(BeTrue())
	b.g.Expect(b.server.Tasks(b.session)[0].Status.State).To(Equal(a2a.TaskStateCanceled))
}

func TestDispatchKeepsQueuedWorkAcrossSeatDeletion(t *testing.T) {
	b := newSeatBench(t)
	claim := &v1.AgentClaim{}
	b.g.Expect(b.r.Get(t.Context(), b.key, claim)).To(Succeed())
	claim.Finalizers = []string{v1.AgentClaimFinalizer}
	b.g.Expect(b.r.Update(t.Context(), claim)).To(Succeed())
	b.g.Expect(b.r.Delete(t.Context(), claim)).To(Succeed())

	work := b.create("first", time.Now(), false)
	b.phase(work, v1.AssignmentPending)
	b.g.Expect(b.reconcile()).To(Succeed())
	b.phase(work, v1.AssignmentPending)

	b.g.Expect(b.r.Get(t.Context(), b.key, claim)).To(Succeed())
	controllerutil.RemoveFinalizer(claim, v1.AgentClaimFinalizer)
	b.g.Expect(b.r.Update(t.Context(), claim)).To(Succeed())
	b.g.Expect(b.reconcile()).To(Succeed())
	b.phase(work, v1.AssignmentPending)
	b.g.Expect(b.server.Tasks(b.session)).To(BeEmpty())

	replacement := &v1.AgentClaim{Namespace: b.key.Namespace, Name: b.key.Name, UID: "replacement", Status: claim.Status}
	b.g.Expect(b.r.Create(t.Context(), replacement)).To(Succeed())
	b.phase(work, v1.AssignmentRunning)
	b.g.Expect(work.Status.ClaimUID).To(Equal(string(replacement.UID)))
}

func TestRetentionProtectsResultsNeededByAnActiveChange(t *testing.T) {
	b := newSeatBench(t)
	change := &v1.Change{Namespace: b.key.Namespace, Name: "change", UID: "change-uid", Status: v1.ChangeStatus{Phase: v1.ChangePlanning}}
	b.g.Expect(b.r.Create(t.Context(), change)).To(Succeed())
	work := b.create("first", time.Now(), false)
	b.update(work, func(work *v1.Assignment) {
		work.Annotations = map[string]string{v1.ChangeNameAnnotation: change.Name, v1.ChangeUIDAnnotation: string(change.UID)}
	})
	b.phase(work, v1.AssignmentRunning)
	b.server.Settle(work.Status.TaskID, a2a.TaskStateCompleted, "Done")
	b.phase(work, v1.AssignmentSucceeded)

	_, err := b.retain(work)
	b.g.Expect(err).NotTo(HaveOccurred())
	b.g.Expect(b.r.Get(t.Context(), client.ObjectKeyFromObject(work), work)).To(Succeed())
	b.g.Expect(work.Finalizers).NotTo(ContainElement(v1.AssignmentFinalizer))
	work.Status.FinishedAt = new(metav1.NewTime(time.Now().Add(-assignmentRetention - time.Minute)))
	b.g.Expect(b.r.Status().Update(t.Context(), work)).To(Succeed())

	next, err := b.retain(work)
	b.g.Expect(err).NotTo(HaveOccurred())
	b.g.Expect(next.RequeueAfter).To(BeNumerically(">", 0))
	b.g.Expect(b.r.Get(t.Context(), client.ObjectKeyFromObject(work), work)).To(Succeed())
	change.Status.Phase = v1.ChangeSucceeded
	b.g.Expect(b.r.Status().Update(t.Context(), change)).To(Succeed())

	_, err = b.retain(work)
	b.g.Expect(err).NotTo(HaveOccurred())
	err = b.r.Get(t.Context(), client.ObjectKeyFromObject(work), work)
	b.g.Expect(apierrors.IsNotFound(err)).To(BeTrue())
}

func TestRetentionKeepsAssignmentsNeededByActiveWorkflowRun(t *testing.T) {
	b := newSeatBench(t)
	run := &v1.WorkflowRun{
		Namespace: b.key.Namespace, Name: "flow", UID: "flow-uid",
		Spec: v1.WorkflowRunSpec{
			AgentSet: "team",
			Steps:    []v1.WorkflowStep{{Name: "build", Agent: &v1.WorkflowAgentStep{Group: "builder", Instructions: "Build"}}},
		},
		Status: v1.WorkflowRunStatus{Phase: v1.WorkflowRunRunning},
	}
	b.g.Expect(b.r.Create(t.Context(), run)).To(Succeed())

	work := b.create("flow-step", time.Now(), true)
	work.OwnerReferences = []metav1.OwnerReference{*metav1.NewControllerRef(run, v1.GroupVersion.WithKind("WorkflowRun"))}
	b.g.Expect(b.r.Update(t.Context(), work)).To(Succeed())
	work.Status.Phase = v1.AssignmentSucceeded
	work.Status.FinishedAt = new(metav1.NewTime(time.Now().Add(-assignmentRetention - time.Hour)))
	b.g.Expect(b.r.Status().Update(t.Context(), work)).To(Succeed())

	next, err := b.retain(work)
	b.g.Expect(err).NotTo(HaveOccurred())
	b.g.Expect(next.RequeueAfter).To(BeNumerically(">", 0))
	b.g.Expect(b.r.Get(t.Context(), client.ObjectKeyFromObject(work), work)).To(Succeed())

	run.Status.Phase = v1.WorkflowRunSucceeded
	b.g.Expect(b.r.Status().Update(t.Context(), run)).To(Succeed())

	_, err = b.retain(work)
	b.g.Expect(err).NotTo(HaveOccurred())
	err = b.r.Get(t.Context(), client.ObjectKeyFromObject(work), work)
	b.g.Expect(apierrors.IsNotFound(err)).To(BeTrue())
}

func TestDispatchCancelsQueuedWorkWithoutStartingATask(t *testing.T) {
	b := newSeatBench(t)
	now := time.Now()
	first := b.create("first", now, false)
	second := b.create("second", now.Add(time.Second), false)
	b.phase(first, v1.AssignmentRunning)
	b.update(second, func(work *v1.Assignment) { work.Spec.Cancel = true })
	b.phase(second, v1.AssignmentCanceled)
	b.g.Expect(b.server.Tasks(b.session)).To(HaveLen(1))
	b.g.Expect(b.server.Tasks(b.session)[0].Status.State).To(Equal(a2a.TaskStateWorking))
}

func TestDispatchDoesNotStartWorkDuringReplacement(t *testing.T) {
	b := newSeatBench(t)
	claim := &v1.AgentClaim{}
	b.g.Expect(b.r.Get(t.Context(), b.key, claim)).To(Succeed())
	claim.Status.Replacing = true
	b.g.Expect(b.r.Status().Update(t.Context(), claim)).To(Succeed())
	work := b.create("first", time.Now(), false)
	b.phase(work, v1.AssignmentPending)
	b.g.Expect(b.reconcile()).To(Succeed())
	b.g.Expect(b.server.Tasks(b.session)).To(BeEmpty())
	b.g.Expect(b.r.Get(t.Context(), b.key, claim)).To(Succeed())
	b.g.Expect(claim.Status.ActiveAssignment).To(BeNil())

	claim.Status.Replacing = false
	b.g.Expect(b.r.Status().Update(t.Context(), claim)).To(Succeed())
	b.phase(work, v1.AssignmentRunning)
	b.g.Expect(b.server.Tasks(b.session)).To(HaveLen(1))
}

func TestDispatchLeavesAnUnconfirmedStopReserved(t *testing.T) {
	b := newSeatBench(t)
	work := b.create("first", time.Now(), false)
	b.phase(work, v1.AssignmentRunning)
	b.update(work, func(work *v1.Assignment) { work.Spec.Cancel = true })
	b.phase(work, v1.AssignmentStopping)
	b.server.FailNext(codes.Unavailable)
	b.g.Expect(b.reconcile()).NotTo(Succeed())
	b.g.Expect(b.r.Get(t.Context(), client.ObjectKeyFromObject(work), work)).To(Succeed())
	b.g.Expect(work.Status.Reason).To(Equal("StopUnconfirmed"))
	b.g.Expect(work.Status.Phase.Terminal()).To(BeFalse())
	claim := &v1.AgentClaim{}
	b.g.Expect(b.r.Get(t.Context(), b.key, claim)).To(Succeed())
	b.g.Expect(claim.Status.ActiveAssignment).NotTo(BeNil())
	b.phase(work, v1.AssignmentCanceled)
}

func TestDispatchResetPolicyMarksResetAndBlocksAdmission(t *testing.T) {
	t.Run("OnFailure", func(t *testing.T) {
		b := newSeatBench(t)
		claim := &v1.AgentClaim{}
		b.g.Expect(b.r.Get(t.Context(), b.key, claim)).To(Succeed())
		claim.Spec.ResetPolicy = v1.ResetOnFailure
		b.g.Expect(b.r.Update(t.Context(), claim)).To(Succeed())

		now := time.Now()
		okWork := b.create("ok", now, false)
		b.phase(okWork, v1.AssignmentRunning)
		b.server.Settle(okWork.Status.TaskID, a2a.TaskStateCompleted, "done")
		b.phase(okWork, v1.AssignmentSucceeded)
		b.g.Expect(b.reconcile()).To(Succeed())
		b.g.Expect(b.r.Get(t.Context(), b.key, claim)).To(Succeed())
		b.g.Expect(claim.Status.ActiveAssignment).To(BeNil())
		b.g.Expect(claim.Status.ResetSessionID).To(BeEmpty())

		failWork := b.create("fail", now.Add(time.Second), false)
		nextWork := b.create("next", now.Add(2*time.Second), false)
		b.phase(failWork, v1.AssignmentRunning)
		b.server.Settle(failWork.Status.TaskID, a2a.TaskStateFailed, "boom")
		b.phase(failWork, v1.AssignmentFailed)
		b.g.Expect(b.reconcile()).To(Succeed())
		b.g.Expect(b.r.Get(t.Context(), b.key, claim)).To(Succeed())
		b.g.Expect(claim.Status.ActiveAssignment).To(BeNil())
		b.g.Expect(claim.Status.ResetSessionID).To(Equal(b.session))

		// Pending reset blocks admitting the next queued assignment.
		b.phase(nextWork, v1.AssignmentPending)
		b.g.Expect(b.reconcile()).To(Succeed())
		b.g.Expect(b.r.Get(t.Context(), b.key, claim)).To(Succeed())
		b.g.Expect(claim.Status.ActiveAssignment).To(BeNil())
		b.g.Expect(b.server.Tasks(b.session)).To(HaveLen(2))
	})

	t.Run("AfterAssignment", func(t *testing.T) {
		b := newSeatBench(t)
		claim := &v1.AgentClaim{}
		b.g.Expect(b.r.Get(t.Context(), b.key, claim)).To(Succeed())
		claim.Spec.ResetPolicy = v1.ResetAfterAssignment
		b.g.Expect(b.r.Update(t.Context(), claim)).To(Succeed())

		now := time.Now()
		first := b.create("first", now, false)
		second := b.create("second", now.Add(time.Second), false)
		b.phase(first, v1.AssignmentRunning)
		b.server.Settle(first.Status.TaskID, a2a.TaskStateCompleted, "done")
		b.phase(first, v1.AssignmentSucceeded)
		b.g.Expect(b.reconcile()).To(Succeed())
		b.g.Expect(b.r.Get(t.Context(), b.key, claim)).To(Succeed())
		b.g.Expect(claim.Status.ActiveAssignment).To(BeNil())
		b.g.Expect(claim.Status.ResetSessionID).To(Equal(b.session))

		b.phase(second, v1.AssignmentPending)
		b.g.Expect(b.reconcile()).To(Succeed())
		b.g.Expect(b.r.Get(t.Context(), b.key, claim)).To(Succeed())
		b.g.Expect(claim.Status.ActiveAssignment).To(BeNil())
		b.g.Expect(b.server.Tasks(b.session)).To(HaveLen(1))
	})
}

func TestDispatchSetsObservedGenerationReadyConditionAndEvents(t *testing.T) {
	b := newSeatBench(t)
	recorder := events.NewFakeRecorder(16)
	b.r.Recorder = recorder

	work := b.create("observed", time.Now(), false)
	work.Generation = 3
	b.g.Expect(b.r.Update(t.Context(), work)).To(Succeed())

	b.phase(work, v1.AssignmentRunning)
	b.g.Expect(work.Status.ObservedGeneration).To(Equal(int64(3)))
	ready := meta.FindStatusCondition(work.Status.Conditions, v1.AssignmentConditionReady)
	b.g.Expect(ready).NotTo(BeNil())
	b.g.Expect(ready.Status).To(Equal(metav1.ConditionFalse))

	b.server.Settle(work.Status.TaskID, a2a.TaskStateCompleted, "all good")
	b.phase(work, v1.AssignmentSucceeded)
	b.g.Expect(work.Status.ObservedGeneration).To(Equal(int64(3)))
	ready = meta.FindStatusCondition(work.Status.Conditions, v1.AssignmentConditionReady)
	b.g.Expect(ready).NotTo(BeNil())
	b.g.Expect(ready.Status).To(Equal(metav1.ConditionTrue))
	b.g.Expect(ready.Reason).To(Equal("Completed"))

	select {
	case event := <-recorder.Events:
		b.g.Expect(event).To(ContainSubstring("Normal Completed"))
	default:
		t.Fatal("expected completion event")
	}
}

func TestShortenAndSetResultHandleInvalidUTF8WithoutPanic(t *testing.T) {
	g := NewWithT(t)
	bad := strings.Repeat("\x80", maxResultText+10)
	g.Expect(shorten(bad, maxResultText)).To(BeEmpty())

	work := &v1.Assignment{}
	setResult(work, &kagent.Task{State: kagent.TaskCompleted, Text: "ok" + bad})
	g.Expect(work.Status.Text).To(Equal("ok"))
}

func TestDispatchFastFailsStopWhenSessionCrashed(t *testing.T) {
	b := newSeatBench(t)
	work := b.create("crashed-cancel", time.Now(), false)
	b.phase(work, v1.AssignmentRunning)

	// Simulate an ate-workers pod eviction crashing the runtime while cancellation is requested
	// and CancelTask times out against the dead actor.
	b.server.Crash(b.session, false)
	b.update(work, func(work *v1.Assignment) { work.Spec.Cancel = true })
	b.phase(work, v1.AssignmentStopping)
	b.server.FailNext(codes.DeadlineExceeded)

	b.g.Expect(b.reconcile()).To(Succeed())
	b.g.Expect(b.r.Get(t.Context(), client.ObjectKeyFromObject(work), work)).To(Succeed())
	b.g.Expect(work.Status.Phase).To(Equal(v1.AssignmentCanceled))

	// Next reconcile must release the seat reservation so AgentClaim can rebind cleanly.
	b.g.Expect(b.reconcile()).To(Succeed())
	claim := &v1.AgentClaim{}
	b.g.Expect(b.r.Get(t.Context(), b.key, claim)).To(Succeed())
	b.g.Expect(claim.Status.ActiveAssignment).To(BeNil())
	// The crashed session was force-deleted so rebinding cannot block on ErrBusy.
	b.g.Expect(b.server.Live()).NotTo(ContainElement(b.session))
}

func TestDispatchFastFailsStopWhenSessionFailed(t *testing.T) {
	b := newSeatBench(t)
	work := b.create("failed-cancel", time.Now(), false)
	b.phase(work, v1.AssignmentRunning)

	b.server.Fail(b.session)
	b.update(work, func(work *v1.Assignment) { work.Spec.Cancel = true })
	b.phase(work, v1.AssignmentStopping)
	b.server.FailNext(codes.Unavailable)

	b.g.Expect(b.reconcile()).To(Succeed())
	b.g.Expect(b.r.Get(t.Context(), client.ObjectKeyFromObject(work), work)).To(Succeed())
	b.g.Expect(work.Status.Phase).To(Equal(v1.AssignmentCanceled))
	b.g.Expect(b.server.Live()).NotTo(ContainElement(b.session))
}

type crashedActorTasks struct {
	kagent.Tasks
	cancelErr error
	getErr    error
}

func (c crashedActorTasks) Cancel(ctx context.Context, sessionID, taskID string) (*kagent.Task, error) {
	if c.cancelErr != nil {
		return nil, c.cancelErr
	}
	return c.Tasks.Cancel(ctx, sessionID, taskID)
}

func (c crashedActorTasks) Get(ctx context.Context, sessionID, taskID string) (*kagent.Task, error) {
	if c.getErr != nil {
		return nil, c.getErr
	}
	return c.Tasks.Get(ctx, sessionID, taskID)
}

func TestDispatchFastFailsOnCrashedActorErrorBeforeSessionStatePropagates(t *testing.T) {
	b := newSeatBench(t)
	work := b.create("actor-crashed", time.Now(), false)
	b.phase(work, v1.AssignmentRunning)

	crashedErr := errors.New("cancel task: rpc error: code = FailedPrecondition desc = actor in ACTOR_STATE_CRASHED")
	b.r.Tasks = crashedActorTasks{Tasks: b.r.Tasks, cancelErr: crashedErr, getErr: crashedErr}

	// Polling GetTask sees ACTOR_STATE_CRASHED -> transitions to Stopping (SessionLost).
	b.phase(work, v1.AssignmentStopping)
	b.g.Expect(work.Status.StopReason).To(Equal("SessionLost"))

	// Stopping sees ACTOR_STATE_CRASHED on CancelTask -> settles AssignmentFailed and frees seat.
	b.phase(work, v1.AssignmentFailed)
	b.g.Expect(b.reconcile()).To(Succeed())
	claim := &v1.AgentClaim{}
	b.g.Expect(b.r.Get(t.Context(), b.key, claim)).To(Succeed())
	b.g.Expect(claim.Status.ActiveAssignment).To(BeNil())
	b.g.Expect(b.server.Live()).NotTo(ContainElement(b.session))
}

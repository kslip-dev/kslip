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

package workflow

import (
	"context"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/tools/events"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	v1 "github.com/kslip-dev/kslip/api/v1alpha1"
)

func TestWorkflowRequeuesWhenDeadlinePassesDuringReconcile(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		scheme := runtime.NewScheme()
		if err := v1.AddToScheme(scheme); err != nil {
			t.Fatal(err)
		}
		run := &v1.WorkflowRun{
			Spec: v1.WorkflowRunSpec{AgentSet: "team", Steps: []v1.WorkflowStep{
				{Name: "build", Agent: &v1.WorkflowAgentStep{Group: "builders", Instructions: "Build the change"}},
			}},
			Status: v1.WorkflowRunStatus{
				Phase:    v1.WorkflowRunRunning,
				Deadline: new(metav1.NewTime(time.Now().Add(time.Second))),
				Steps: []v1.WorkflowStepStatus{
					{Name: "build", Phase: v1.WorkflowStepPending, Reason: "WaitingForAgentSet"},
				},
			},
		}
		run.Name = "run"
		run.Namespace = "team"
		run.Finalizers = []string{runFinalizer}
		kube := fake.NewClientBuilder().WithScheme(scheme).WithObjects(run).WithStatusSubresource(run).
			WithInterceptorFuncs(interceptor.Funcs{
				Get: func(ctx context.Context, kube client.WithWatch, key client.ObjectKey, object client.Object, opts ...client.GetOption) error {
					if _, ok := object.(*v1.AgentSet); ok {
						time.Sleep(2 * time.Second)
					}
					return kube.Get(ctx, key, object, opts...)
				},
			}).Build()
		reconciler := &Reconciler{Client: kube, Recorder: events.NewFakeRecorder(16)}
		key := client.ObjectKeyFromObject(run)
		result, err := reconciler.Reconcile(t.Context(), ctrl.Request{NamespacedName: key})
		if err != nil {
			t.Fatal(err)
		}
		if result.RequeueAfter != time.Millisecond {
			t.Fatalf("requeue after %s, want 1ms", result.RequeueAfter)
		}
		if _, err := reconciler.Reconcile(t.Context(), ctrl.Request{NamespacedName: key}); err != nil {
			t.Fatal(err)
		}
		if err := kube.Get(t.Context(), key, run); err != nil {
			t.Fatal(err)
		}
		if run.Status.Phase != v1.WorkflowRunStopping || run.Status.Reason != "TimedOut" {
			t.Fatalf("run status = %#v, want Stopping with reason TimedOut", run.Status)
		}
		ready := meta.FindStatusCondition(run.Status.Conditions, v1.WorkflowRunConditionReady)
		if ready == nil || ready.Status != metav1.ConditionFalse || ready.Reason != "TimedOut" {
			t.Fatalf("Ready condition = %#v, want False/TimedOut", ready)
		}
	})
}

func TestWorkflowCapsAssignmentDeadlineToCRDLimit(t *testing.T) {
	scheme := runtime.NewScheme()
	if err := v1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	set := &v1.AgentSet{
		Namespace: "team", Name: "team", UID: "set-uid",
		Spec: v1.AgentSetSpec{Claims: []v1.ClaimGroup{{
			Name: "builders", Replicas: new(int32(1)),
			Template: v1.AgentClaimTemplate{Spec: v1.AgentClaimSpec{AgentRef: v1.AgentReference{Name: "builder"}}},
		}}},
	}
	claim := &v1.AgentClaim{
		Namespace: "team", Name: "team-builders-0",
		Labels: map[string]string{
			v1.LabelAgentSetName: set.Name, v1.LabelClaimGroup: "builders", v1.LabelClaimIndex: "0",
		},
		OwnerReferences: []metav1.OwnerReference{*metav1.NewControllerRef(set, v1.GroupVersion.WithKind("AgentSet"))},
		Spec:            v1.AgentClaimSpec{AgentRef: v1.AgentReference{Name: "builder"}},
		Status:          v1.AgentClaimStatus{Phase: v1.AgentClaimBound, Session: &v1.BoundSession{ID: "session-0"}},
	}
	run := &v1.WorkflowRun{
		Namespace: "team", Name: "run", UID: "run-uid", Finalizers: []string{runFinalizer},
		Spec: v1.WorkflowRunSpec{
			AgentSet: set.Name, Timeout: "2h",
			Steps: []v1.WorkflowStep{{Name: "build", Agent: &v1.WorkflowAgentStep{Group: "builders", Instructions: "Build"}}},
		},
		Status: v1.WorkflowRunStatus{
			Phase: v1.WorkflowRunRunning,
			// Simulate API server clock ahead of the controller clock.
			Deadline: new(metav1.NewTime(time.Now().Add(maxTimeout + 30*time.Second))),
			Steps:    []v1.WorkflowStepStatus{{Name: "build", Phase: v1.WorkflowStepPending}},
		},
	}
	kube := fake.NewClientBuilder().WithScheme(scheme).WithObjects(set, claim, run).
		WithStatusSubresource(run).
		WithInterceptorFuncs(interceptor.Funcs{
			List: func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
				if _, ok := list.(*v1.AssignmentList); ok {
					return nil
				}
				return c.List(ctx, list, opts...)
			},
		}).Build()
	reconciler := &Reconciler{Client: kube, APIReader: kube}
	key := client.ObjectKeyFromObject(run)
	if _, err := reconciler.Reconcile(t.Context(), ctrl.Request{NamespacedName: key}); err != nil {
		t.Fatal(err)
	}
	if err := kube.Get(t.Context(), key, run); err != nil {
		t.Fatal(err)
	}
	want := int32(maxTimeout / time.Second)
	if got := run.Status.Steps[0].AssignmentDeadlineSeconds; got != want {
		t.Fatalf("AssignmentDeadlineSeconds = %d, want %d", got, want)
	}
}

func TestFinishAgentGateRejectedIncludesOutputDiagnostic(t *testing.T) {
	gate, err := compileGate("output.approved == true && output.score >= 75")
	if err != nil {
		t.Fatalf("compile gate: %v", err)
	}
	state := runState{
		run: &v1.WorkflowRun{
			Status: v1.WorkflowRunStatus{
				Phase: v1.WorkflowRunRunning,
				Steps: []v1.WorkflowStepStatus{{Name: "review", Phase: v1.WorkflowStepRunning}},
			},
		},
	}
	step := &state.run.Status.Steps[0]
	verdict := `{"approved":false,"score":35,"summary":"command injection in DebugAuditShell"}`
	if !state.finishAgent(step, stepContract{needsObject: true, gate: gate}, nil, v1.AssignmentStatus{Data: verdict}) {
		t.Fatalf("finishAgent() = false, want true")
	}
	if step.Phase != v1.WorkflowStepFailed || step.Reason != "GateRejected" {
		t.Fatalf("step = %+v, want Failed/GateRejected", step)
	}
	if !strings.Contains(step.Message, "command injection in DebugAuditShell") {
		t.Fatalf("step.Message = %q, want reviewer verdict included", step.Message)
	}
	if state.run.Status.Reason != "GateRejected" || !strings.Contains(state.run.Status.Message, `"score":35`) {
		t.Fatalf("run status = %q / %q, want GateRejected with verdict payload", state.run.Status.Reason, state.run.Status.Message)
	}
}

func TestWorkflowDeadlineStepAttribution(t *testing.T) {
	started := metav1.NewTime(time.Now().Add(-5 * time.Minute))
	expired := metav1.NewTime(time.Now().Add(-time.Second))

	type wantStep struct {
		phase      v1.WorkflowStepPhase
		reason     string
		message    string
		hasStarted bool
	}

	for _, tc := range []struct {
		name        string
		steps       []v1.WorkflowStep
		statuses    []v1.WorkflowStepStatus
		objects     func(run *v1.WorkflowRun) []client.Object
		settle      func(t *testing.T, kube client.Client, run *v1.WorkflowRun)
		wantMessage string
		wantSteps   []wantStep
	}{
		{
			name: "running agent step fails TimedOut while downstream pending steps cancel",
			steps: []v1.WorkflowStep{
				{Name: "design-schema", Agent: &v1.WorkflowAgentStep{Group: "architect", Instructions: "Design schema"}},
				{Name: "audit-schema", DependsOn: []string{"design-schema"}, Agent: &v1.WorkflowAgentStep{Group: "auditor", Instructions: "Audit"}},
				{Name: "open-schema-pr", DependsOn: []string{"audit-schema"}, Agent: &v1.WorkflowAgentStep{Group: "shipper", Instructions: "Open PR"}},
			},
			statuses: []v1.WorkflowStepStatus{
				{
					Name: "design-schema", Phase: v1.WorkflowStepRunning, StartedAt: &started,
					AssignmentName: "workflow-run-uid-assignment-design-schema", AssignmentUID: "work-uid",
				},
				{Name: "audit-schema", Phase: v1.WorkflowStepPending},
				{Name: "open-schema-pr", Phase: v1.WorkflowStepPending},
			},
			objects: func(run *v1.WorkflowRun) []client.Object {
				return []client.Object{&v1.Assignment{
					Namespace:       run.Namespace,
					Name:            "workflow-run-uid-assignment-design-schema",
					UID:             "work-uid",
					OwnerReferences: []metav1.OwnerReference{*metav1.NewControllerRef(run, v1.GroupVersion.WithKind("WorkflowRun"))},
					Status:          v1.AssignmentStatus{Phase: v1.AssignmentRunning},
				}}
			},
			settle: func(t *testing.T, kube client.Client, run *v1.WorkflowRun) {
				t.Helper()
				work := &v1.Assignment{}
				key := client.ObjectKey{Namespace: run.Namespace, Name: "workflow-run-uid-assignment-design-schema"}
				if err := kube.Get(t.Context(), key, work); err != nil {
					t.Fatal(err)
				}
				if !work.Spec.Cancel {
					t.Fatalf("expected cleanup to cancel active Assignment")
				}
				work.Status.Phase = v1.AssignmentCanceled
				if err := kube.Status().Update(t.Context(), work); err != nil {
					t.Fatal(err)
				}
			},
			wantMessage: "step design-schema: the workflow exceeded its deadline",
			wantSteps: []wantStep{
				{phase: v1.WorkflowStepFailed, reason: "TimedOut", message: "the workflow exceeded its deadline", hasStarted: true},
				{phase: v1.WorkflowStepCanceled, reason: "WorkflowStopped", hasStarted: false},
				{phase: v1.WorkflowStepCanceled, reason: "WorkflowStopped", hasStarted: false},
			},
		},
		{
			name: "dispatching step after succeeded step fails TimedOut",
			steps: []v1.WorkflowStep{
				{Name: "plan", Agent: &v1.WorkflowAgentStep{Group: "planner", Instructions: "Plan"}},
				{Name: "build", DependsOn: []string{"plan"}, Agent: &v1.WorkflowAgentStep{Group: "builder", Instructions: "Build"}},
				{Name: "ship", DependsOn: []string{"build"}, Agent: &v1.WorkflowAgentStep{Group: "shipper", Instructions: "Ship"}},
			},
			statuses: []v1.WorkflowStepStatus{
				{Name: "plan", Phase: v1.WorkflowStepSucceeded, Reason: "Completed", StartedAt: &started},
				{Name: "build", Phase: v1.WorkflowStepDispatching, StartedAt: &started, AssignmentName: "workflow-run-uid-assignment-build"},
				{Name: "ship", Phase: v1.WorkflowStepPending},
			},
			wantMessage: "step build: the workflow exceeded its deadline",
			wantSteps: []wantStep{
				{phase: v1.WorkflowStepSucceeded, reason: "Completed", hasStarted: true},
				{phase: v1.WorkflowStepFailed, reason: "TimedOut", message: "the workflow exceeded its deadline", hasStarted: true},
				{phase: v1.WorkflowStepCanceled, reason: "WorkflowStopped", hasStarted: false},
			},
		},
		{
			name: "parallel running steps all fail TimedOut while downstream pending step cancels",
			steps: []v1.WorkflowStep{
				{Name: "backend", Agent: &v1.WorkflowAgentStep{Group: "backend", Instructions: "Backend"}},
				{Name: "frontend", Agent: &v1.WorkflowAgentStep{Group: "frontend", Instructions: "Frontend"}},
				{Name: "qa", DependsOn: []string{"backend", "frontend"}, Agent: &v1.WorkflowAgentStep{Group: "qa", Instructions: "QA"}},
			},
			statuses: []v1.WorkflowStepStatus{
				{Name: "backend", Phase: v1.WorkflowStepRunning, StartedAt: &started},
				{Name: "frontend", Phase: v1.WorkflowStepRunning, StartedAt: &started},
				{Name: "qa", Phase: v1.WorkflowStepPending},
			},
			wantMessage: "steps backend, frontend: the workflow exceeded its deadline",
			wantSteps: []wantStep{
				{phase: v1.WorkflowStepFailed, reason: "TimedOut", message: "the workflow exceeded its deadline", hasStarted: true},
				{phase: v1.WorkflowStepFailed, reason: "TimedOut", message: "the workflow exceeded its deadline", hasStarted: true},
				{phase: v1.WorkflowStepCanceled, reason: "WorkflowStopped", hasStarted: false},
			},
		},
		{
			name: "running verify step fails TimedOut and clears cleanup message",
			steps: []v1.WorkflowStep{
				{Name: "build", Agent: &v1.WorkflowAgentStep{Group: "builder", Instructions: "Build"}},
				{Name: "verify-parity", DependsOn: []string{"build"}, Verify: &v1.WorkflowVerifyStep{Verifier: "repo-test"}},
				{Name: "ship", DependsOn: []string{"verify-parity"}, Agent: &v1.WorkflowAgentStep{Group: "shipper", Instructions: "Ship"}},
			},
			statuses: []v1.WorkflowStepStatus{
				{Name: "build", Phase: v1.WorkflowStepSucceeded, Reason: "Completed", StartedAt: &started},
				{
					Name: "verify-parity", Phase: v1.WorkflowStepRunning, Reason: "Verifying", StartedAt: &started,
					Verification: &v1.WorkflowVerification{
						Image:    "example.com/verifier@sha256:" + strings.Repeat("a", 64),
						Attempts: []v1.WorkflowVerificationAttempt{{Job: "workflow-run-uid-verify-1-1", UID: "job-uid"}},
					},
				},
				{Name: "ship", Phase: v1.WorkflowStepPending},
			},
			objects: func(run *v1.WorkflowRun) []client.Object {
				return []client.Object{&batchv1.Job{
					Namespace:       run.Namespace,
					Name:            "workflow-run-uid-verify-1-1",
					UID:             "job-uid",
					OwnerReferences: []metav1.OwnerReference{*metav1.NewControllerRef(run, v1.GroupVersion.WithKind("WorkflowRun"))},
				}}
			},
			wantMessage: "step verify-parity: the workflow exceeded its deadline",
			wantSteps: []wantStep{
				{phase: v1.WorkflowStepSucceeded, reason: "Completed", hasStarted: true},
				{phase: v1.WorkflowStepFailed, reason: "TimedOut", message: "the workflow exceeded its deadline", hasStarted: true},
				{phase: v1.WorkflowStepCanceled, reason: "WorkflowStopped", hasStarted: false},
			},
		},
		{
			name: "pending seat-starved steps stay Canceled without setting StartedAt",
			steps: []v1.WorkflowStep{
				{Name: "design-schema", Agent: &v1.WorkflowAgentStep{Group: "architect", Instructions: "Design"}},
				{Name: "audit-schema", DependsOn: []string{"design-schema"}, Agent: &v1.WorkflowAgentStep{Group: "auditor", Instructions: "Audit"}},
			},
			statuses: []v1.WorkflowStepStatus{
				{Name: "design-schema", Phase: v1.WorkflowStepPending, Reason: waitingForSeat},
				{Name: "audit-schema", Phase: v1.WorkflowStepPending},
			},
			wantMessage: "the workflow exceeded its deadline",
			wantSteps: []wantStep{
				{phase: v1.WorkflowStepCanceled, reason: "WorkflowStopped", hasStarted: false},
				{phase: v1.WorkflowStepCanceled, reason: "WorkflowStopped", hasStarted: false},
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			scheme := runtime.NewScheme()
			if err := v1.AddToScheme(scheme); err != nil {
				t.Fatal(err)
			}
			if err := batchv1.AddToScheme(scheme); err != nil {
				t.Fatal(err)
			}
			run := &v1.WorkflowRun{
				Namespace:  "team",
				Name:       "run",
				UID:        "run-uid",
				Finalizers: []string{runFinalizer},
				Spec:       v1.WorkflowRunSpec{AgentSet: "team", Steps: tc.steps},
				Status: v1.WorkflowRunStatus{
					Phase:    v1.WorkflowRunRunning,
					Deadline: &expired,
					Steps:    tc.statuses,
				},
			}
			objs := []client.Object{run}
			if tc.objects != nil {
				objs = append(objs, tc.objects(run)...)
			}
			kube := fake.NewClientBuilder().WithScheme(scheme).WithObjects(objs...).
				WithStatusSubresource(run, &v1.Assignment{}).Build()
			reconciler := &Reconciler{Client: kube, APIReader: kube, Recorder: events.NewFakeRecorder(16)}
			key := client.ObjectKeyFromObject(run)

			// Pass 1: deadline detected -> Stopping.
			if _, err := reconciler.Reconcile(t.Context(), ctrl.Request{NamespacedName: key}); err != nil {
				t.Fatal(err)
			}
			if err := kube.Get(t.Context(), key, run); err != nil {
				t.Fatal(err)
			}
			if run.Status.Phase != v1.WorkflowRunStopping || run.Status.Reason != "TimedOut" || run.Status.Message != tc.wantMessage {
				t.Fatalf("stopping status = (%q, %q, %q), want (Stopping, TimedOut, %q)",
					run.Status.Phase, run.Status.Reason, run.Status.Message, tc.wantMessage)
			}

			// Pass 2: cleanup initiates cancellation/deletion.
			if _, err := reconciler.Reconcile(t.Context(), ctrl.Request{NamespacedName: key}); err != nil {
				t.Fatal(err)
			}
			if tc.settle != nil {
				tc.settle(t, kube, run)
			}
			// Pass 3: cleanup completes once children have settled.
			if _, err := reconciler.Reconcile(t.Context(), ctrl.Request{NamespacedName: key}); err != nil {
				t.Fatal(err)
			}
			if err := kube.Get(t.Context(), key, run); err != nil {
				t.Fatal(err)
			}
			if run.Status.Phase != v1.WorkflowRunFailed || run.Status.Reason != "TimedOut" || run.Status.Message != tc.wantMessage {
				t.Fatalf("final status = (%q, %q, %q), want (Failed, TimedOut, %q)",
					run.Status.Phase, run.Status.Reason, run.Status.Message, tc.wantMessage)
			}
			if len(run.Status.Steps) != len(tc.wantSteps) {
				t.Fatalf("steps len = %d, want %d", len(run.Status.Steps), len(tc.wantSteps))
			}
			for i, want := range tc.wantSteps {
				got := run.Status.Steps[i]
				if got.Phase != want.phase || got.Reason != want.reason || got.Message != want.message {
					t.Fatalf("step %q = (%q, %q, %q), want (%q, %q, %q)",
						got.Name, got.Phase, got.Reason, got.Message, want.phase, want.reason, want.message)
				}
				if (got.StartedAt != nil) != want.hasStarted {
					t.Fatalf("step %q StartedAt = %v, want hasStarted=%v", got.Name, got.StartedAt, want.hasStarted)
				}
				if got.FinishedAt == nil {
					t.Fatalf("step %q FinishedAt = nil, want set", got.Name)
				}
			}
		})
	}
}

func TestWorkflowCancelAndStepFailureKeepOtherRunningStepsCanceled(t *testing.T) {
	started := metav1.NewTime(time.Now().Add(-time.Minute))
	deadline := metav1.NewTime(time.Now().Add(time.Hour))

	for _, tc := range []struct {
		name           string
		runReason      string
		wantRunPhase   v1.WorkflowRunPhase
		steps          []v1.WorkflowStepStatus
		wantStepPhases []v1.WorkflowStepPhase
		wantReasons    []string
	}{
		{
			name:         "user cancel marks running step Canceled",
			runReason:    "Canceled",
			wantRunPhase: v1.WorkflowRunCanceled,
			steps: []v1.WorkflowStepStatus{
				{Name: "a", Phase: v1.WorkflowStepRunning, StartedAt: &started},
				{Name: "b", Phase: v1.WorkflowStepPending},
			},
			wantStepPhases: []v1.WorkflowStepPhase{v1.WorkflowStepCanceled, v1.WorkflowStepCanceled},
			wantReasons:    []string{"WorkflowStopped", "WorkflowStopped"},
		},
		{
			name:         "step failure cancels sibling running step instead of marking it TimedOut",
			runReason:    "InvalidResult",
			wantRunPhase: v1.WorkflowRunFailed,
			steps: []v1.WorkflowStepStatus{
				{Name: "a", Phase: v1.WorkflowStepFailed, Reason: "InvalidResult", Message: "bad json", StartedAt: &started},
				{Name: "b", Phase: v1.WorkflowStepRunning, StartedAt: &started},
			},
			wantStepPhases: []v1.WorkflowStepPhase{v1.WorkflowStepFailed, v1.WorkflowStepCanceled},
			wantReasons:    []string{"InvalidResult", "WorkflowStopped"},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			scheme := runtime.NewScheme()
			if err := v1.AddToScheme(scheme); err != nil {
				t.Fatal(err)
			}
			run := &v1.WorkflowRun{
				Namespace: "team", Name: "run", UID: "run-uid", Finalizers: []string{runFinalizer},
				Spec: v1.WorkflowRunSpec{AgentSet: "team", Steps: []v1.WorkflowStep{
					{Name: "a", Agent: &v1.WorkflowAgentStep{Group: "g", Instructions: "A"}},
					{Name: "b", Agent: &v1.WorkflowAgentStep{Group: "g", Instructions: "B"}},
				}},
				Status: v1.WorkflowRunStatus{
					Phase:    v1.WorkflowRunStopping,
					Reason:   tc.runReason,
					Deadline: &deadline,
					Steps:    tc.steps,
				},
			}
			kube := fake.NewClientBuilder().WithScheme(scheme).WithObjects(run).WithStatusSubresource(run).Build()
			reconciler := &Reconciler{Client: kube, APIReader: kube}
			key := client.ObjectKeyFromObject(run)
			if _, err := reconciler.Reconcile(t.Context(), ctrl.Request{NamespacedName: key}); err != nil {
				t.Fatal(err)
			}
			if err := kube.Get(t.Context(), key, run); err != nil {
				t.Fatal(err)
			}
			if run.Status.Phase != tc.wantRunPhase {
				t.Fatalf("run phase = %q, want %q", run.Status.Phase, tc.wantRunPhase)
			}
			for i := range tc.wantStepPhases {
				if run.Status.Steps[i].Phase != tc.wantStepPhases[i] || run.Status.Steps[i].Reason != tc.wantReasons[i] {
					t.Fatalf("step %d = (%q, %q), want (%q, %q)", i,
						run.Status.Steps[i].Phase, run.Status.Steps[i].Reason, tc.wantStepPhases[i], tc.wantReasons[i])
				}
			}
		})
	}
}

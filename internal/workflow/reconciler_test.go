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

package workflow

import (
	"context"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/tools/events"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	v1 "github.com/tflynn3/slipway/api/v1alpha1"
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

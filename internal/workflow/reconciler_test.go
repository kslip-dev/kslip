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
	"testing"
	"testing/synctest"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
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
		reconciler := &Reconciler{Client: kube}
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
	})
}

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
	"errors"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	v1 "github.com/kslip-dev/kslip/api/v1alpha1"
)

func TestWorkflowRejectsInvalidSchemaReferencesBeforeDispatch(t *testing.T) {
	for _, tc := range []struct {
		name string
		data map[string]string
		want string
	}{
		{name: "missing ConfigMap", want: `ConfigMap "schemas" is missing`},
		{name: "missing key", data: map[string]string{}, want: `has no data key "result.json"`},
		{name: "invalid JSON", data: map[string]string{"result.json": `{"type":`}, want: "unexpected end of JSON input"},
		{name: "invalid schema", data: map[string]string{"result.json": `{"type":"anything"}`}, want: "output.schemaFrom"},
		{name: "oversized schema", data: map[string]string{"result.json": strings.Repeat(" ", maxReferencedSchemaBytes+1)},
			want: "exceeds 65536 bytes"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			builder, key := schemaRunClient(t, tc.data)
			kube := builder.Build()
			reconciler := &Reconciler{Client: kube}
			if _, err := reconciler.Reconcile(t.Context(), ctrl.Request{NamespacedName: key}); err != nil {
				t.Fatal(err)
			}
			run := &v1.WorkflowRun{}
			if err := kube.Get(t.Context(), key, run); err != nil {
				t.Fatal(err)
			}
			if run.Status.Phase != v1.WorkflowRunStopping || run.Status.Reason != "InvalidWorkflow" ||
				!strings.Contains(run.Status.Message, tc.want) || len(run.Status.Steps) != 0 {
				t.Fatalf("invalid schema must stop before dispatch: got %+v, want message containing %q", run.Status, tc.want)
			}
		})
	}
}

func TestWorkflowRetriesTransientSchemaRead(t *testing.T) {
	const schema = `{"type":"object"}`
	builder, key := schemaRunClient(t, map[string]string{"result.json": schema})
	reads := 0
	kube := builder.WithInterceptorFuncs(interceptor.Funcs{
		Get: func(ctx context.Context, kube client.WithWatch, key client.ObjectKey, object client.Object, opts ...client.GetOption) error {
			if _, ok := object.(*corev1.ConfigMap); ok {
				reads++
				if reads == 1 {
					return apierrors.NewServiceUnavailable("read failed")
				}
			}
			return kube.Get(ctx, key, object, opts...)
		},
	}).Build()
	reconciler := &Reconciler{Client: kube}
	if _, err := reconciler.Reconcile(t.Context(), ctrl.Request{NamespacedName: key}); !apierrors.IsServiceUnavailable(err) {
		t.Fatalf("first reconcile: got %v, want service unavailable", err)
	}
	if _, err := reconciler.Reconcile(t.Context(), ctrl.Request{NamespacedName: key}); err != nil {
		t.Fatal(err)
	}
	run := &v1.WorkflowRun{}
	if err := kube.Get(t.Context(), key, run); err != nil {
		t.Fatal(err)
	}
	if reads != 2 || run.Status.Phase != v1.WorkflowRunRunning || run.Status.OutputSchemas["schemas/result.json"] != schema {
		t.Fatalf("after retry: got %d reads and status %+v, want two reads and pinned schema", reads, run.Status)
	}
}

func TestOutputSchemasRespectsFinishByDeadline(t *testing.T) {
	builder, key := schemaRunClient(t, nil)
	kube := builder.Build()
	run := &v1.WorkflowRun{}
	if err := kube.Get(t.Context(), key, run); err != nil {
		t.Fatal(err)
	}
	run.Spec.FinishBy = new(metav1.NewTime(time.Now().Add(-time.Second)))
	if err := kube.Update(t.Context(), run); err != nil {
		t.Fatal(err)
	}
	s := runState{Reconciler: &Reconciler{Client: kube}, run: run}
	if _, err := s.outputSchemas(t.Context()); !errors.Is(err, errSchemaResolutionTimedOut) {
		t.Fatalf("outputSchemas err = %v, want errSchemaResolutionTimedOut", err)
	}
}

func schemaRunClient(t *testing.T, data map[string]string) (*fake.ClientBuilder, client.ObjectKey) {
	t.Helper()
	scheme := runtime.NewScheme()
	if err := errors.Join(v1.AddToScheme(scheme), corev1.AddToScheme(scheme)); err != nil {
		t.Fatal(err)
	}
	run := &v1.WorkflowRun{
		Spec: v1.WorkflowRunSpec{AgentSet: "team", Steps: []v1.WorkflowStep{
			{
				Name: "run", Agent: &v1.WorkflowAgentStep{Group: "builder", Instructions: "Build"},
				Output: &v1.WorkflowStepOutput{
					SchemaFrom: &v1.WorkflowSchemaReference{Name: "schemas", Key: "result.json"},
				},
			},
		}},
	}
	run.Name, run.Namespace = "run", "team"
	run.Finalizers = []string{runFinalizer}
	run.CreationTimestamp = metav1.NewTime(time.Now())
	builder := fake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(run).WithObjects(run)
	if data != nil {
		source := &corev1.ConfigMap{Data: data}
		source.Name, source.Namespace = "schemas", run.Namespace
		builder.WithObjects(source)
	}
	return builder, client.ObjectKeyFromObject(run)
}

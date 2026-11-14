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
	"os"
	"path/filepath"
	"testing"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/yaml"

	v1 "github.com/tflynn3/slipway/api/v1alpha1"
	"github.com/tflynn3/slipway/internal/testenv"
)

func TestWorkflowAPIResolvesSchemaReferencesAndFreezesGraph(t *testing.T) {
	cfg, stop, err := testenv.Start()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := stop(); err != nil {
			t.Error(err)
		}
	})
	scheme := runtime.NewScheme()
	if err := v1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	if err := corev1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	kube, err := client.New(cfg, client.Options{Scheme: scheme})
	if err != nil {
		t.Fatal(err)
	}
	sample, err := os.ReadFile(filepath.Join(testenv.Root(), "config", "samples", "workflowrun.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	var run v1.WorkflowRun
	if err := yaml.UnmarshalStrict(sample, &run); err != nil {
		t.Fatal(err)
	}
	run.Namespace = "default"
	// Cover both forms independently of which schema source the sample uses.
	run.Spec.Steps[0].Output = &v1.WorkflowStepOutput{Schema: jsonValue(`{"type":"object","required":["documents"]}`)}
	if err := kube.Create(t.Context(), &run); err != nil {
		t.Fatal(err)
	}
	configMap := createSchemaConfigMap(t, kube, run.Namespace)

	changed := run.DeepCopy()
	changed.Spec.Steps[0].Agent.Instructions = "Change the first instruction"
	assertWorkflowUpdateInvalid(t, kube, changed)
	changed = run.DeepCopy()
	changed.Spec.Steps[0].Output.Schema.Raw = []byte(`{"type":"object"}`)
	assertWorkflowUpdateInvalid(t, kube, changed)
	changed = run.DeepCopy()
	changed.Spec.Steps[1].Output.SchemaFrom.Key = "different.json"
	assertWorkflowUpdateInvalid(t, kube, changed)
	changed = run.DeepCopy()
	changed.Spec.Steps[3].SuccessWhen = "true"
	assertWorkflowUpdateInvalid(t, kube, changed)

	assertWorkflowOutputSourcesExclusive(t, kube, &run)
	assertWorkflowSchemaSnapshots(t, kube, &run, configMap)

	if err := kube.Get(t.Context(), client.ObjectKeyFromObject(&run), &run); err != nil {
		t.Fatal(err)
	}
	run.Spec.Cancel = true
	if err := kube.Update(t.Context(), &run); err != nil {
		t.Fatal(err)
	}
	run.Spec.Cancel = false
	assertWorkflowUpdateInvalid(t, kube, &run)
}

func createSchemaConfigMap(t *testing.T, kube client.Client, namespace string) *corev1.ConfigMap {
	t.Helper()
	sample, err := os.ReadFile(filepath.Join(testenv.Root(), "config", "samples", "workflow-schemas.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	source := &corev1.ConfigMap{}
	if err := yaml.UnmarshalStrict(sample, source); err != nil {
		t.Fatal(err)
	}
	source.Namespace = namespace
	if err := kube.Create(t.Context(), source); err != nil {
		t.Fatal(err)
	}
	return source
}

func assertWorkflowOutputSourcesExclusive(t *testing.T, kube client.Client, run *v1.WorkflowRun) {
	t.Helper()
	invalid := &v1.WorkflowRun{Spec: *run.Spec.DeepCopy()}
	invalid.Name, invalid.Namespace = "invalid-output", run.Namespace
	invalid.Spec.Steps[1].Output.Schema = jsonValue(`{"type":"object"}`)
	if err := kube.Create(t.Context(), invalid); !apierrors.IsInvalid(err) {
		t.Fatalf("create workflow with two schema sources: got %v, want invalid object", err)
	}
	invalid.Spec.Steps[1].Output = &v1.WorkflowStepOutput{}
	if err := kube.Create(t.Context(), invalid); !apierrors.IsInvalid(err) {
		t.Fatalf("create workflow with empty output contract: got %v, want invalid object", err)
	}
}

func assertWorkflowSchemaSnapshots(t *testing.T, kube client.Client, run *v1.WorkflowRun, configMap *corev1.ConfigMap) {
	t.Helper()
	key := client.ObjectKeyFromObject(run)
	for range 2 {
		r := &Reconciler{Client: kube}
		if _, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: key}); err != nil {
			t.Fatal(err)
		}
	}
	if err := kube.Get(t.Context(), key, run); err != nil {
		t.Fatal(err)
	}
	if run.Status.Phase != v1.WorkflowRunRunning || len(run.Status.OutputSchemas) != 2 {
		t.Fatalf("stored run status: got phase %q and %d snapshots, want Running and 2", run.Status.Phase, len(run.Status.OutputSchemas))
	}
	if err := kube.Delete(t.Context(), configMap); err != nil {
		t.Fatal(err)
	}

	r := &Reconciler{Client: kube}
	if _, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: key}); err != nil {
		t.Fatal(err)
	}
	if err := kube.Get(t.Context(), key, run); err != nil {
		t.Fatal(err)
	}
	if run.Status.Phase != v1.WorkflowRunRunning || run.Status.Steps[0].Reason != "WaitingForAgentSet" {
		t.Fatalf("run after deleting source: got phase %q and step reason %q, want Running and WaitingForAgentSet",
			run.Status.Phase, run.Status.Steps[0].Reason)
	}
	plan, err := validateSpec(run.Spec, run.Status.OutputSchemas)
	if err != nil {
		t.Fatal(err)
	}
	if err := plan.contracts["backend"].evaluate(nil, jsonValue(`{"candidateBranch":"task","commit":"bad-sha"}`)); err == nil {
		t.Fatal("expected persisted candidate schema to reject invalid commit")
	}
}

func assertWorkflowUpdateInvalid(t *testing.T, kube client.Client, run *v1.WorkflowRun) {
	t.Helper()
	if err := kube.Update(t.Context(), run); !apierrors.IsInvalid(err) {
		t.Fatalf("update immutable workflow: got %v, want invalid object", err)
	}
}

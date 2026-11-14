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

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/yaml"

	v1 "github.com/tflynn3/slipway/api/v1alpha1"
	"github.com/tflynn3/slipway/internal/testenv"
)

func TestWorkflowAPIKeepsInlineContractsAndFreezesGraph(t *testing.T) {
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
	if err := kube.Create(t.Context(), &run); err != nil {
		t.Fatal(err)
	}
	if _, err := validateSpec(run.Spec); err != nil {
		t.Fatalf("stored sample: %v", err)
	}

	changed := run.DeepCopy()
	changed.Spec.Steps[0].Agent.Instructions = "Change the first instruction"
	assertWorkflowUpdateInvalid(t, kube, changed)
	changed = run.DeepCopy()
	changed.Spec.Steps[0].Output.Schema.Raw = []byte(`{"type":"object"}`)
	assertWorkflowUpdateInvalid(t, kube, changed)
	changed = run.DeepCopy()
	changed.Spec.Steps[3].SuccessWhen = "true"
	assertWorkflowUpdateInvalid(t, kube, changed)

	run.Spec.Cancel = true
	if err := kube.Update(t.Context(), &run); err != nil {
		t.Fatal(err)
	}
	run.Spec.Cancel = false
	assertWorkflowUpdateInvalid(t, kube, &run)
}

func assertWorkflowUpdateInvalid(t *testing.T, kube client.Client, run *v1.WorkflowRun) {
	t.Helper()
	if err := kube.Update(t.Context(), run); !apierrors.IsInvalid(err) {
		t.Fatalf("update immutable workflow: got %v, want invalid object", err)
	}
}

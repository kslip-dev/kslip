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

// Package chart_test renders the Helm chart and checks what it produces
// against a real API server.
package chart_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"testing"

	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/util/yaml"
	"k8s.io/client-go/kubernetes/scheme"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/envtest"
)

const (
	chartPath = "../../charts/slipway"
	release   = "slipway"
	namespace = "slipway-system"
)

var kube client.Client

func TestMain(m *testing.M) {
	env := &envtest.Environment{}
	cfg, err := env.Start()
	if err != nil {
		fmt.Fprintf(os.Stderr, "start test control plane (run through `make test`): %v\n", err)
		os.Exit(1)
	}
	kube, err = client.New(cfg, client.Options{Scheme: scheme.Scheme})
	if err == nil {
		target := &corev1.Namespace{}
		target.Name = namespace
		err = kube.Create(context.Background(), target)
	}
	if err != nil {
		fmt.Fprintf(os.Stderr, "prepare test control plane: %v\n", err)
		os.Exit(1)
	}
	code := m.Run()
	if err := env.Stop(); err != nil {
		fmt.Fprintf(os.Stderr, "stop test control plane: %v\n", err)
		os.Exit(1)
	}
	os.Exit(code)
}

// render returns the objects the chart produces with the given value overrides.
func render(t *testing.T, set ...string) []*unstructured.Unstructured {
	t.Helper()
	helm := os.Getenv("HELM")
	if helm == "" {
		helm = "helm"
	}
	args := make([]string, 0, 5+2*len(set))
	args = append(args, "template", release, chartPath, "--namespace", namespace)
	for _, value := range set {
		args = append(args, "--set", value)
	}
	var stdout, stderr bytes.Buffer
	command := exec.Command(helm, args...)
	command.Stdout, command.Stderr = &stdout, &stderr
	if err := command.Run(); err != nil {
		t.Fatalf("helm %v: %v\n%s", args, err, stderr.String())
	}

	var objects []*unstructured.Unstructured
	decoder := yaml.NewYAMLOrJSONDecoder(&stdout, 4096)
	for {
		object := &unstructured.Unstructured{}
		err := decoder.Decode(object)
		if errors.Is(err, io.EOF) {
			return objects
		}
		if err != nil {
			t.Fatalf("decode rendered chart: %v", err)
		}
		if len(object.Object) > 0 {
			objects = append(objects, object)
		}
	}
}

// find returns the rendered object of a kind and name, or nil.
func find(objects []*unstructured.Unstructured, kind, name string) *unstructured.Unstructured {
	for _, object := range objects {
		if object.GetKind() == kind && object.GetName() == name {
			return object
		}
	}
	return nil
}

func controllerContainer(g Gomega, objects []*unstructured.Unstructured) map[string]any {
	deployment := find(objects, "Deployment", "slipway-controller")
	g.Expect(deployment).NotTo(BeNil())
	containers, found, err := unstructured.NestedSlice(deployment.Object, "spec", "template", "spec", "containers")
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(found).To(BeTrue())
	g.Expect(containers).To(HaveLen(1))
	return containers[0].(map[string]any)
}

func TestEveryRenderingIsAcceptedByTheAPIServer(t *testing.T) {
	cases := map[string][]string{
		"defaults":                 nil,
		"metrics disabled":         {"controller.metrics.enabled=false"},
		"leader election disabled": {"controller.leaderElection=false"},
		"existing service account": {"serviceAccount.create=false", "serviceAccount.name=existing"},
		"scheduling and metadata": {
			"controller.replicas=2",
			"controller.nodeSelector.zone=a",
			"controller.tolerations[0].operator=Exists",
			"controller.podLabels.team=agents",
			"controller.podAnnotations.note=value",
			"controller.extraArgs[0]=--zap-log-level=debug",
			"imagePullSecrets[0].name=registry",
			"serviceAccount.annotations.owner=agents",
		},
	}
	for name, set := range cases {
		t.Run(name, func(t *testing.T) {
			g := NewWithT(t)
			objects := render(t, set...)
			g.Expect(objects).NotTo(BeEmpty())
			for _, object := range objects {
				err := kube.Create(context.Background(), object.DeepCopy(), client.DryRunAll)
				g.Expect(err).NotTo(HaveOccurred(), "%s %s", object.GetKind(), object.GetName())
			}
		})
	}
}

func TestDefaultRendering(t *testing.T) {
	g := NewWithT(t)
	objects := render(t)

	container := controllerContainer(g, objects)
	g.Expect(container["image"]).To(Equal("slipway:0.0.0"))
	g.Expect(container["command"]).To(ConsistOf("/slipway-controller"))
	g.Expect(container["args"]).To(ConsistOf(
		"--health-probe-bind-address=:8081",
		"--leader-elect",
		"--metrics-bind-address=:8443",
	))

	for kind, name := range map[string]string{
		"ServiceAccount":     "slipway",
		"Role":               "slipway-leader-election",
		"RoleBinding":        "slipway-leader-election",
		"ClusterRoleBinding": "slipway-metrics-auth",
		"Service":            "slipway-controller-metrics",
	} {
		g.Expect(find(objects, kind, name)).NotTo(BeNil(), "%s %s", kind, name)
	}
	g.Expect(find(objects, "ClusterRole", "slipway-metrics-auth")).NotTo(BeNil())
	g.Expect(find(objects, "ClusterRole", "slipway-metrics-reader")).NotTo(BeNil())
}

func TestImageOverride(t *testing.T) {
	g := NewWithT(t)
	objects := render(t, "image.repository=registry.example.com/slipway", "image.tag=1.2.3")
	g.Expect(controllerContainer(g, objects)["image"]).To(Equal("registry.example.com/slipway:1.2.3"))
}

func TestMetricsDisabled(t *testing.T) {
	g := NewWithT(t)
	objects := render(t, "controller.metrics.enabled=false")

	g.Expect(controllerContainer(g, objects)["args"]).NotTo(ContainElement(ContainSubstring("--metrics-bind-address")))
	g.Expect(find(objects, "Service", "slipway-controller-metrics")).To(BeNil())
	g.Expect(find(objects, "ClusterRole", "slipway-metrics-auth")).To(BeNil())
	g.Expect(find(objects, "ClusterRoleBinding", "slipway-metrics-auth")).To(BeNil())
	g.Expect(find(objects, "ClusterRole", "slipway-metrics-reader")).To(BeNil())
}

func TestLeaderElectionDisabled(t *testing.T) {
	g := NewWithT(t)
	objects := render(t, "controller.leaderElection=false")

	g.Expect(controllerContainer(g, objects)["args"]).NotTo(ContainElement("--leader-elect"))
	g.Expect(find(objects, "Role", "slipway-leader-election")).To(BeNil())
	g.Expect(find(objects, "RoleBinding", "slipway-leader-election")).To(BeNil())
}

func TestExistingServiceAccount(t *testing.T) {
	g := NewWithT(t)
	objects := render(t, "serviceAccount.create=false", "serviceAccount.name=existing")

	g.Expect(find(objects, "ServiceAccount", "existing")).To(BeNil())
	deployment := find(objects, "Deployment", "slipway-controller")
	g.Expect(deployment).NotTo(BeNil())
	name, _, err := unstructured.NestedString(deployment.Object, "spec", "template", "spec", "serviceAccountName")
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(name).To(Equal("existing"))

	binding := find(objects, "RoleBinding", "slipway-leader-election")
	g.Expect(binding).NotTo(BeNil())
	subjects, _, err := unstructured.NestedSlice(binding.Object, "subjects")
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(subjects).To(HaveLen(1))
	g.Expect(subjects[0].(map[string]any)["name"]).To(Equal("existing"))
}

func TestRenderedObjectsDoNotExistInTheCluster(t *testing.T) {
	// A dry run must leave nothing behind for later cases to collide with.
	g := NewWithT(t)
	for _, object := range render(t) {
		existing := object.DeepCopy()
		err := kube.Get(context.Background(), client.ObjectKeyFromObject(object), existing)
		g.Expect(apierrors.IsNotFound(err)).To(BeTrue(), "%s %s: %v", object.GetKind(), object.GetName(), err)
	}
}

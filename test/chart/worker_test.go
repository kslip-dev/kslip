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

package chart_test

import (
	"encoding/json"
	"testing"

	. "github.com/onsi/gomega"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/intstr"
)

func workerDeployment(g Gomega, objects []*unstructured.Unstructured, name string) *appsv1.Deployment {
	object := find(objects, "Deployment", name)
	g.Expect(object).NotTo(BeNil())
	deployment := &appsv1.Deployment{}
	g.Expect(runtime.DefaultUnstructuredConverter.FromUnstructured(object.Object, deployment)).To(Succeed())
	g.Expect(deployment.Spec.Template.Spec.Containers).To(HaveLen(1))
	return deployment
}

func TestWorkerIsOptIn(t *testing.T) {
	g := NewWithT(t)
	objects := render(t, "worker.temporal.address=temporal:7233")
	g.Expect(find(objects, "Deployment", "slipway-worker")).To(BeNil())
	g.Expect(find(objects, "Service", "slipway-worker")).To(BeNil())
	g.Expect(find(objects, "ConfigMap", "slipway-change-plan")).To(BeNil())
	g.Expect(find(objects, "ClusterRole", "slipway-worker")).To(BeNil())
}

func TestWorkerRequiresATemporalAddress(t *testing.T) {
	g := NewWithT(t)
	_, stderr, err := helmTemplate("worker.enabled=true")
	g.Expect(err).To(HaveOccurred())
	g.Expect(stderr).To(ContainSubstring("worker.temporal.address is required"))
}

func TestCallbackIssuerRequiresKeys(t *testing.T) {
	g := NewWithT(t)
	_, stderr, err := helmTemplate("worker.enabled=true", "worker.temporal.address=temporal:7233",
		"worker.callback.enabled=true", "worker.callback.issuer=https://kagent.example.com")
	g.Expect(err).To(HaveOccurred())
	g.Expect(stderr).To(ContainSubstring("worker.callback.jwksURL is required"))
}

func TestWorkerWithPolling(t *testing.T) {
	g := NewWithT(t)
	objects := render(t, "worker.enabled=true", "worker.temporal.address=temporal:7233")
	deployment := workerDeployment(g, objects, "slipway-worker")
	pod := deployment.Spec.Template.Spec
	container := pod.Containers[0]
	g.Expect(container.Image).To(Equal("slipway:0.0.0"))
	g.Expect(container.Command).To(Equal([]string{"/slipway-worker"}))
	g.Expect(container.Args).To(ConsistOf(
		"--health-probe-bind-address=:8081",
		"--kagent-api-url=http://kagent-controller.kagent.svc.cluster.local:8083",
		"--kagent-token-file=/var/run/secrets/slipway.dev/kagent/token",
		"--callback-bind-address=127.0.0.1:0",
	))
	g.Expect(container.Env).To(ConsistOf(
		corev1.EnvVar{Name: "TEMPORAL_ADDRESS", Value: "temporal:7233"},
		corev1.EnvVar{Name: "TEMPORAL_NAMESPACE", Value: "default"},
	))
	g.Expect(container.LivenessProbe).NotTo(BeNil())
	g.Expect(container.LivenessProbe.HTTPGet).NotTo(BeNil())
	g.Expect(container.LivenessProbe.HTTPGet.Path).To(Equal("/healthz"))
	g.Expect(container.ReadinessProbe).NotTo(BeNil())
	g.Expect(container.ReadinessProbe.HTTPGet).NotTo(BeNil())
	g.Expect(container.ReadinessProbe.HTTPGet.Path).To(Equal("/readyz"))
	g.Expect(container.ReadinessProbe.TimeoutSeconds).To(BeNumerically(">", 5))
	g.Expect(pod.TerminationGracePeriodSeconds).NotTo(BeNil())
	g.Expect(*pod.TerminationGracePeriodSeconds).To(BeNumerically(">", 15))
	g.Expect(pod.ServiceAccountName).To(Equal("slipway"))
	g.Expect(container.VolumeMounts).To(ConsistOf(
		corev1.VolumeMount{Name: "git-scratch", MountPath: "/tmp"},
		corev1.VolumeMount{Name: "kagent-token", MountPath: "/var/run/secrets/slipway.dev/kagent", ReadOnly: true},
	))
	g.Expect(pod.Volumes).To(HaveLen(2))
	g.Expect(pod.Volumes[0].EmptyDir).NotTo(BeNil())
	g.Expect(pod.Volumes[1].Projected).NotTo(BeNil())
	g.Expect(pod.Volumes[1].Projected.Sources).To(HaveLen(1))
	token := pod.Volumes[1].Projected.Sources[0].ServiceAccountToken
	g.Expect(token).NotTo(BeNil())
	g.Expect(token.Audience).To(Equal("kagent-invocation"))
	g.Expect(token.Path).To(Equal("token"))
	g.Expect(find(objects, "Service", "slipway-worker")).To(BeNil())
}

func TestWorkerWithCallbacks(t *testing.T) {
	g := NewWithT(t)
	objects := render(t,
		"fullnameOverride=custom",
		"worker.enabled=true",
		"worker.temporal.address=temporal.example.com:7233",
		"worker.temporal.namespace=assignments",
		"worker.env[0].name=TEMPORAL_API_KEY",
		"worker.env[0].valueFrom.secretKeyRef.name=temporal",
		"worker.env[0].valueFrom.secretKeyRef.key=api-key",
		"worker.callback.enabled=true",
		"worker.callback.jwksURL=https://kagent.example.com/.well-known/jwks.json",
		"worker.callback.issuer=https://kagent.example.com",
		"kagent.auth.serviceAccountToken=false",
		"kagent.auth.userID=worker@example.com",
		"serviceAccount.create=false",
		"serviceAccount.name=existing",
		"image.repository=registry.example.com/slipway",
		"image.tag=1.2.3",
	)
	deployment := workerDeployment(g, objects, "custom-worker")
	pod := deployment.Spec.Template.Spec
	container := pod.Containers[0]
	g.Expect(pod.ServiceAccountName).To(Equal("existing"))
	g.Expect(pod.Volumes).To(HaveLen(1))
	g.Expect(pod.Volumes[0].EmptyDir).NotTo(BeNil())
	g.Expect(container.VolumeMounts).To(ConsistOf(corev1.VolumeMount{Name: "git-scratch", MountPath: "/tmp"}))
	g.Expect(container.Image).To(Equal("registry.example.com/slipway:1.2.3"))
	g.Expect(container.Args).NotTo(ContainElement(HavePrefix("--kagent-token-file")))
	g.Expect(container.Args).To(ContainElements(
		"--kagent-user-id=worker@example.com",
		"--callback-bind-address=:8080",
		"--callback-url=http://custom-worker.slipway-system.svc:8080",
		"--callback-jwks-url=https://kagent.example.com/.well-known/jwks.json",
		"--callback-issuer=https://kagent.example.com",
	))
	apiKey := &corev1.SecretKeySelector{Key: "api-key"}
	apiKey.Name = "temporal"
	g.Expect(container.Env).To(ConsistOf(
		corev1.EnvVar{Name: "TEMPORAL_ADDRESS", Value: "temporal.example.com:7233"},
		corev1.EnvVar{Name: "TEMPORAL_NAMESPACE", Value: "assignments"},
		corev1.EnvVar{Name: "TEMPORAL_API_KEY", ValueFrom: &corev1.EnvVarSource{
			SecretKeyRef: apiKey,
		}},
	))

	object := find(objects, "Service", "custom-worker")
	g.Expect(object).NotTo(BeNil())
	service := &corev1.Service{}
	g.Expect(runtime.DefaultUnstructuredConverter.FromUnstructured(object.Object, service)).To(Succeed())
	g.Expect(service.Spec.Type).To(Equal(corev1.ServiceTypeClusterIP))
	g.Expect(service.Spec.Selector).To(Equal(deployment.Spec.Selector.MatchLabels))
	g.Expect(service.Spec.Ports).To(ConsistOf(corev1.ServicePort{
		Name: "http", Port: 8080, Protocol: corev1.ProtocolTCP, TargetPort: intstr.FromString("callback"),
	}))
}

func TestWorkerCanManageLeasesAndPublishesPlannerSchema(t *testing.T) {
	g := NewWithT(t)
	objects := render(t, "worker.enabled=true", "worker.temporal.address=temporal:7233")
	role := find(objects, "ClusterRole", "slipway-worker")
	g.Expect(role).NotTo(BeNil())
	var parsed rbacv1.ClusterRole
	g.Expect(runtime.DefaultUnstructuredConverter.FromUnstructured(role.Object, &parsed)).To(Succeed())
	g.Expect(parsed.Rules).To(ConsistOf(rbacv1.PolicyRule{
		APIGroups: []string{"slipway.dev"}, Resources: []string{"pathleases"}, Verbs: []string{"create", "update", "delete"},
	}))

	binding := find(objects, "ClusterRoleBinding", "slipway-worker")
	g.Expect(binding).NotTo(BeNil())
	var bound rbacv1.ClusterRoleBinding
	g.Expect(runtime.DefaultUnstructuredConverter.FromUnstructured(binding.Object, &bound)).To(Succeed())
	g.Expect(bound.RoleRef.Name).To(Equal("slipway-worker"))
	g.Expect(bound.Subjects).To(ConsistOf(rbacv1.Subject{Kind: "ServiceAccount", Name: "slipway", Namespace: namespace}))

	config := find(objects, "ConfigMap", "slipway-change-plan")
	g.Expect(config).NotTo(BeNil())
	schema, found, err := unstructured.NestedString(config.Object, "data", "plan.json")
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(found).To(BeTrue())
	g.Expect(json.Valid([]byte(schema))).To(BeTrue())
}

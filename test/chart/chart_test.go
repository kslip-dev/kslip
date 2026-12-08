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

// Package chart_test renders the Helm chart and checks what it produces
// against a real API server.
package chart_test

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/util/yaml"
	"k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/envtest"
)

const (
	chartPath = "../../charts/kslip"
	release   = "kslip"
	namespace = "kslip-system"
)

var (
	kube    client.Client
	restCfg *rest.Config
)

func TestMain(m *testing.M) {
	env := &envtest.Environment{
		CRDDirectoryPaths: []string{filepath.Join(chartPath, "crds")},
	}
	cfg, err := env.Start()
	if err != nil {
		fmt.Fprintf(os.Stderr, "start test control plane (run through `make test`): %v\n", err)
		os.Exit(1)
	}
	restCfg = cfg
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
	stdout, stderr, err := helmTemplate(set...)
	if err != nil {
		t.Fatalf("render chart with values %v: %v\n%s", set, err, stderr)
	}

	var objects []*unstructured.Unstructured
	decoder := yaml.NewYAMLOrJSONDecoder(stdout, 4096)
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

func helmTemplate(set ...string) (*bytes.Buffer, string, error) {
	helm := os.Getenv("HELM")
	if helm == "" {
		helm = "helm"
	}
	args := make([]string, 0, 7+2*len(set))
	args = append(args, "template", release, chartPath, "--namespace", namespace, "--kube-version", "1.32.0")
	for _, value := range set {
		args = append(args, "--set", value)
	}
	var stdout, stderr bytes.Buffer
	command := exec.Command(helm, args...)
	command.Stdout, command.Stderr = &stdout, &stderr
	err := command.Run()
	return &stdout, stderr.String(), err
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
	deployment := find(objects, "Deployment", "kslip-controller")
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
		"kagent callbacks":         {"controller.callback.enabled=true"},
		"kagent without authentication": {
			"kagent.auth.serviceAccountToken=false",
			"kagent.auth.userID=kslip@example.com",
		},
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
		"pod disruption budget and network policy": {
			"controller.replicas=2",
			"controller.callback.enabled=true",
			"controller.podDisruptionBudget.enabled=true",
			"controller.networkPolicy.enabled=true",
			"controller.networkPolicy.callbackPeers[0].namespaceSelector.matchLabels.kubernetes\\.io/metadata\\.name=kagent",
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

func TestVerifierPodConfiguration(t *testing.T) {
	g := NewWithT(t)
	image := "registry.example.com/fetch@sha256:" + strings.Repeat("a", 64)
	objects := render(t, "controller.verifierRuntimeClassName=gvisor", "controller.verifierJobTTLSeconds=600",
		"controller.verifierSource.url=https://source.example.com",
		"controller.verifierSource.image="+image,
		"controller.verifierSource.serviceAccount=verifier", "controller.verifierSource.caConfigMap=source-ca")
	g.Expect(controllerContainer(g, objects)["args"]).To(ContainElements("--verifier-runtime-class=gvisor",
		"--verifier-job-ttl-seconds=600",
		"--verifier-source-url=https://source.example.com", "--verifier-source-image="+image,
		"--verifier-source-account=verifier", "--verifier-source-ca=source-ca"))

	zeroTTL := render(t, "controller.verifierJobTTLSeconds=0")
	g.Expect(controllerContainer(g, zeroTTL)["args"]).To(ContainElement("--verifier-job-ttl-seconds=0"))
}

func TestHTTPSCallbackUsesLoopbackAndRequiresAValidOrigin(t *testing.T) {
	g := NewWithT(t)
	objects := render(t, "fullnameOverride=custom", "controller.callback.enabled=true",
		"controller.callback.url=https://callbacks.kslip-system.svc.cluster.local:8443",
		"controller.networkPolicy.enabled=true")
	controller := find(objects, "Deployment", "custom-controller")
	g.Expect(controller).NotTo(BeNil())
	containers, _, err := unstructured.NestedSlice(controller.Object, "spec", "template", "spec", "containers")
	g.Expect(err).NotTo(HaveOccurred())
	args := containers[0].(map[string]any)["args"]
	g.Expect(args).To(ContainElements("--callback-bind-address=127.0.0.1:8080",
		"--callback-url=https://callbacks.kslip-system.svc.cluster.local:8443"))
	g.Expect(find(objects, "Service", "custom-callback")).To(BeNil())
	np := find(objects, "NetworkPolicy", "custom-controller")
	g.Expect(np).NotTo(BeNil())
	ingress, _, err := unstructured.NestedSlice(np.Object, "spec", "ingress")
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(ingress).To(HaveLen(2))
	for _, url := range []string{"http://callback.local", "https://", "https://u:p@host", "https://host/x",
		"https://host?key=1", "https://host#ref", "https://host:65536"} {
		_, stderr, err := helmTemplate("controller.callback.enabled=true", "controller.callback.url="+url)
		g.Expect(err).To(HaveOccurred(), url)
		g.Expect(stderr).To(ContainSubstring("controller.callback.url must be an HTTPS origin"), url)
	}
}

func TestLongFullnameOverrideFitsMetricsServiceLimit(t *testing.T) {
	g := NewWithT(t)
	longName := strings.Repeat("a", 50)
	objects := render(t, "fullnameOverride="+longName, "controller.callback.enabled=true")
	var foundMetrics, foundCallback bool
	for _, object := range objects {
		if object.GetKind() == "Service" {
			g.Expect(len(object.GetName())).To(BeNumerically("<=", 63), object.GetName())
			if strings.HasSuffix(object.GetName(), "-controller-metrics") {
				foundMetrics = true
			}
			if strings.HasSuffix(object.GetName(), "-callback") {
				foundCallback = true
			}
		}
		err := kube.Create(context.Background(), object.DeepCopy(), client.DryRunAll)
		g.Expect(err).NotTo(HaveOccurred(), "%s %s", object.GetKind(), object.GetName())
	}
	g.Expect(foundMetrics).To(BeTrue())
	g.Expect(foundCallback).To(BeTrue())
}

func TestNotesShowsExternalCallbackURLInHTTPSMode(t *testing.T) {
	g := NewWithT(t)
	helm := os.Getenv("HELM")
	if helm == "" {
		helm = "helm"
	}
	kubeconfig := filepath.Join(t.TempDir(), "kubeconfig")
	raw := fmt.Sprintf(`apiVersion: v1
kind: Config
clusters:
- name: envtest
  cluster:
    server: %s
    certificate-authority-data: %s
users:
- name: envtest
  user:
    client-certificate-data: %s
    client-key-data: %s
contexts:
- name: envtest
  context:
    cluster: envtest
    user: envtest
current-context: envtest
`,
		restCfg.Host,
		base64.StdEncoding.EncodeToString(restCfg.CAData),
		base64.StdEncoding.EncodeToString(restCfg.CertData),
		base64.StdEncoding.EncodeToString(restCfg.KeyData),
	)
	g.Expect(os.WriteFile(kubeconfig, []byte(raw), 0o600)).To(Succeed())

	var stdout, stderr bytes.Buffer
	cmd := exec.Command(helm, "install", release, chartPath,
		"--dry-run=client",
		"--kubeconfig", kubeconfig,
		"--namespace", namespace,
		"--set", "controller.callback.enabled=true",
		"--set", "controller.callback.url=https://callbacks.kslip-system.svc.cluster.local:8443",
	)
	cmd.Stdout, cmd.Stderr = &stdout, &stderr
	g.Expect(cmd.Run()).To(Succeed(), stderr.String())
	g.Expect(stdout.String()).To(ContainSubstring("https://callbacks.kslip-system.svc.cluster.local:8443"))
	g.Expect(stdout.String()).NotTo(ContainSubstring("http://kslip-callback"))
}

func TestDefaultRendering(t *testing.T) {
	g := NewWithT(t)
	objects := render(t)

	container := controllerContainer(g, objects)
	g.Expect(container["image"]).To(Equal("ghcr.io/kslip-dev/kslip:0.0.0"))
	memory, _, err := unstructured.NestedString(container, "resources", "limits", "memory")
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(memory).To(Equal("1Gi"))
	g.Expect(container["command"]).To(ConsistOf("/kslip-controller"))
	g.Expect(container["args"]).To(ConsistOf(
		"--health-probe-bind-address=:8081",
		"--leader-elect",
		"--metrics-bind-address=:8443",
		"--kagent-api-url=http://kagent-controller.kagent.svc.cluster.local:8083",
		"--kagent-token-file=/var/run/secrets/kslip.dev/kagent/token",
		"--session-resync-period=1m",
		"--verifier-job-ttl-seconds=300",
	))

	for kind, name := range map[string]string{
		"ServiceAccount": "kslip",
		"Role":           "kslip-leader-election",
		"RoleBinding":    "kslip-leader-election",
		"Service":        "kslip-controller-metrics",
	} {
		g.Expect(find(objects, kind, name)).NotTo(BeNil(), "%s %s", kind, name)
	}
	for _, name := range []string{"kslip-controller", "kslip-metrics-auth"} {
		g.Expect(find(objects, "ClusterRole", name)).NotTo(BeNil(), name)
		g.Expect(find(objects, "ClusterRoleBinding", name)).NotTo(BeNil(), name)
	}
	g.Expect(find(objects, "ClusterRole", "kslip-metrics-reader")).NotTo(BeNil())
	g.Expect(find(objects, "Service", "kslip-callback")).To(BeNil())

	config := find(objects, "ConfigMap", "kslip-change-plan")
	g.Expect(config).NotTo(BeNil())
	schema, found, err := unstructured.NestedString(config.Object, "data", "plan.json")
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(found).To(BeTrue())
	g.Expect(json.Valid([]byte(schema))).To(BeTrue())
}

func TestControllerCallbacksAndGitEnvironment(t *testing.T) {
	g := NewWithT(t)
	objects := render(t,
		"fullnameOverride=custom",
		"controller.callback.enabled=true",
		"controller.callback.jwksURL=https://kagent.example.com/.well-known/jwks.json",
		"controller.callback.issuer=https://kagent.example.com",
		"controller.gitScratchSizeLimit=3Gi",
		"controller.env[0].name=GIT_CONFIG_VALUE_0",
		"controller.env[0].valueFrom.secretKeyRef.name=credentials",
		"controller.env[0].valueFrom.secretKeyRef.key=extra-header",
	)
	deployment := find(objects, "Deployment", "custom-controller")
	g.Expect(deployment).NotTo(BeNil())
	containers, _, err := unstructured.NestedSlice(deployment.Object, "spec", "template", "spec", "containers")
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(containers).To(HaveLen(1))
	container := containers[0].(map[string]any)
	g.Expect(container["args"]).To(ContainElements(
		"--callback-bind-address=:8080",
		"--callback-url=http://custom-callback.kslip-system.svc:8080",
		"--callback-jwks-url=https://kagent.example.com/.well-known/jwks.json",
		"--callback-issuer=https://kagent.example.com",
	))
	g.Expect(container["env"]).To(ConsistOf(map[string]any{
		"name":      "GIT_CONFIG_VALUE_0",
		"valueFrom": map[string]any{"secretKeyRef": map[string]any{"name": "credentials", "key": "extra-header"}},
	}))
	g.Expect(container["ports"]).To(ContainElement(HaveKeyWithValue("name", "callback")))
	volumes, _, err := unstructured.NestedSlice(deployment.Object, "spec", "template", "spec", "volumes")
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(volumes).To(ContainElement(map[string]any{
		"name": "git-scratch", "emptyDir": map[string]any{"sizeLimit": "3Gi"},
	}))

	service := find(objects, "Service", "custom-callback")
	g.Expect(service).NotTo(BeNil())
	labels, _, err := unstructured.NestedStringMap(deployment.Object, "spec", "selector", "matchLabels")
	g.Expect(err).NotTo(HaveOccurred())
	selector, _, err := unstructured.NestedStringMap(service.Object, "spec", "selector")
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(selector).To(Equal(labels))
	ports, _, err := unstructured.NestedSlice(service.Object, "spec", "ports")
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(ports).To(ConsistOf(map[string]any{
		"name": "http", "port": int64(8080), "targetPort": "callback", "protocol": "TCP",
	}))
}

func TestCallbackIssuerRequiresKeys(t *testing.T) {
	g := NewWithT(t)
	_, stderr, err := helmTemplate("controller.callback.enabled=true", "controller.callback.issuer=https://kagent.example.com")
	g.Expect(err).To(HaveOccurred())
	g.Expect(stderr).To(ContainSubstring("controller.callback.jwksURL is required"))
}

func TestControllerRoleCarriesTheGeneratedRules(t *testing.T) {
	g := NewWithT(t)
	generated, err := os.ReadFile("../../config/rbac/role.yaml")
	g.Expect(err).NotTo(HaveOccurred())
	source := &unstructured.Unstructured{}
	g.Expect(yaml.Unmarshal(generated, &source.Object)).To(Succeed())
	want, found, err := unstructured.NestedSlice(source.Object, "rules")
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(found).To(BeTrue())
	g.Expect(want).NotTo(BeEmpty())

	role := find(render(t), "ClusterRole", "kslip-controller")
	g.Expect(role).NotTo(BeNil())
	got, _, err := unstructured.NestedSlice(role.Object, "rules")
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(got).To(Equal(want))

	// Every controller that sets blockOwnerDeletion=true via NewControllerRef
	// needs update permission on its own resource's /finalizers subresource.
	var finalizerResources []string
	for _, rawRule := range got {
		rule := rawRule.(map[string]any)
		resources, _, _ := unstructured.NestedStringSlice(rule, "resources")
		verbs, _, _ := unstructured.NestedStringSlice(rule, "verbs")
		if slices.Contains(verbs, "update") {
			for _, res := range resources {
				if strings.HasSuffix(res, "/finalizers") {
					finalizerResources = append(finalizerResources, res)
				}
			}
		}
	}
	g.Expect(finalizerResources).To(ContainElements(
		"agentclaims/finalizers",
		"agentsets/finalizers",
		"assignments/finalizers",
		"changes/finalizers",
		"workflowbacklogs/finalizers",
		"workflowdispatches/finalizers",
		"workflowruns/finalizers",
		"workflowschedules/finalizers",
	))
}

func TestServiceAccountTokenForKagent(t *testing.T) {
	g := NewWithT(t)
	deployment := find(render(t), "Deployment", "kslip-controller")
	g.Expect(deployment).NotTo(BeNil())

	volumes, _, err := unstructured.NestedSlice(deployment.Object, "spec", "template", "spec", "volumes")
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(volumes).To(HaveLen(2))
	g.Expect(volumes[0]).To(Equal(map[string]any{
		"name": "git-scratch", "emptyDir": map[string]any{"sizeLimit": "2Gi"},
	}))
	sources, _, err := unstructured.NestedSlice(volumes[1].(map[string]any), "projected", "sources")
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(sources).To(HaveLen(1))
	token := sources[0].(map[string]any)["serviceAccountToken"].(map[string]any)
	g.Expect(token["audience"]).To(Equal("kagent-invocation"), "kagent verifies tokens issued for this audience")
	g.Expect(token["path"]).To(Equal("token"))

	mounts := controllerContainer(g, render(t))["volumeMounts"].([]any)
	g.Expect(mounts).To(HaveLen(2))
	g.Expect(mounts[0].(map[string]any)["mountPath"]).To(Equal("/tmp"))
	g.Expect(mounts[1].(map[string]any)["mountPath"]).To(Equal("/var/run/secrets/kslip.dev/kagent"))
}

func TestKagentWithoutAuthentication(t *testing.T) {
	g := NewWithT(t)
	objects := render(t,
		"kagent.apiURL=http://kagent.example.svc.cluster.local:8083",
		"kagent.auth.serviceAccountToken=false",
		"kagent.auth.userID=kslip@example.com",
		"controller.sessionResyncPeriod=15s",
	)

	container := controllerContainer(g, objects)
	g.Expect(container["args"]).To(ContainElements(
		"--kagent-api-url=http://kagent.example.svc.cluster.local:8083",
		"--kagent-user-id=kslip@example.com",
		"--session-resync-period=15s",
	))
	g.Expect(container["args"]).NotTo(ContainElement(ContainSubstring("--kagent-token-file")))
	g.Expect(container["volumeMounts"]).To(ConsistOf(map[string]any{"name": "git-scratch", "mountPath": "/tmp"}))

	deployment := find(objects, "Deployment", "kslip-controller")
	volumes, found, err := unstructured.NestedSlice(deployment.Object, "spec", "template", "spec", "volumes")
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(found).To(BeTrue())
	g.Expect(volumes).To(ConsistOf(map[string]any{
		"name": "git-scratch", "emptyDir": map[string]any{"sizeLimit": "2Gi"},
	}))
}

func TestKagentEndpointIsRequired(t *testing.T) {
	g := NewWithT(t)
	_, stderr, err := helmTemplate("kagent.apiURL=")
	g.Expect(err).To(HaveOccurred())
	g.Expect(stderr).To(ContainSubstring("kagent.apiURL is required"))
}

func TestImageOverride(t *testing.T) {
	g := NewWithT(t)
	objects := render(t, "image.repository=registry.example.com/kslip", "image.tag=1.2.3")
	g.Expect(controllerContainer(g, objects)["image"]).To(Equal("registry.example.com/kslip:1.2.3"))
}

func TestMetricsDisabled(t *testing.T) {
	g := NewWithT(t)
	objects := render(t, "controller.metrics.enabled=false")

	g.Expect(controllerContainer(g, objects)["args"]).NotTo(ContainElement(ContainSubstring("--metrics-bind-address")))
	g.Expect(find(objects, "Service", "kslip-controller-metrics")).To(BeNil())
	g.Expect(find(objects, "ClusterRole", "kslip-metrics-auth")).To(BeNil())
	g.Expect(find(objects, "ClusterRoleBinding", "kslip-metrics-auth")).To(BeNil())
	g.Expect(find(objects, "ClusterRole", "kslip-metrics-reader")).To(BeNil())
}

func TestLeaderElectionDisabled(t *testing.T) {
	g := NewWithT(t)
	objects := render(t, "controller.leaderElection=false")

	g.Expect(controllerContainer(g, objects)["args"]).NotTo(ContainElement("--leader-elect"))
	g.Expect(find(objects, "Role", "kslip-leader-election")).To(BeNil())
	g.Expect(find(objects, "RoleBinding", "kslip-leader-election")).To(BeNil())
}

func TestExistingServiceAccount(t *testing.T) {
	g := NewWithT(t)
	objects := render(t, "serviceAccount.create=false", "serviceAccount.name=existing")

	g.Expect(find(objects, "ServiceAccount", "existing")).To(BeNil())
	deployment := find(objects, "Deployment", "kslip-controller")
	g.Expect(deployment).NotTo(BeNil())
	name, _, err := unstructured.NestedString(deployment.Object, "spec", "template", "spec", "serviceAccountName")
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(name).To(Equal("existing"))

	binding := find(objects, "RoleBinding", "kslip-leader-election")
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

func TestPodDisruptionBudget(t *testing.T) {
	g := NewWithT(t)
	g.Expect(find(render(t), "PodDisruptionBudget", "kslip-controller")).To(BeNil())

	objects := render(t, "controller.podDisruptionBudget.enabled=true")
	pdb := find(objects, "PodDisruptionBudget", "kslip-controller")
	g.Expect(pdb).NotTo(BeNil())
	minAvailable, found, err := unstructured.NestedInt64(pdb.Object, "spec", "minAvailable")
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(found).To(BeTrue())
	g.Expect(minAvailable).To(Equal(int64(1)))

	_, stderr, err := helmTemplate(
		"controller.podDisruptionBudget.enabled=true",
		"controller.podDisruptionBudget.minAvailable=1",
		"controller.podDisruptionBudget.maxUnavailable=1",
	)
	g.Expect(err).To(HaveOccurred())
	g.Expect(stderr).To(ContainSubstring("mutually exclusive"))
}

func TestServiceMonitor(t *testing.T) {
	g := NewWithT(t)
	g.Expect(find(render(t), "ServiceMonitor", "kslip-controller")).To(BeNil())

	disabled := render(t, "controller.metrics.enabled=false", "controller.metrics.serviceMonitor.enabled=true")
	g.Expect(find(disabled, "ServiceMonitor", "kslip-controller")).To(BeNil())

	objects := render(t,
		"controller.metrics.serviceMonitor.enabled=true",
		"controller.metrics.serviceMonitor.additionalLabels.release=prometheus",
		"controller.metrics.serviceMonitor.interval=30s",
		"controller.metrics.serviceMonitor.scrapeTimeout=10s",
		"controller.metrics.serviceMonitor.insecureSkipVerify=false",
	)
	sm := find(objects, "ServiceMonitor", "kslip-controller")
	g.Expect(sm).NotTo(BeNil())
	g.Expect(sm.GetAPIVersion()).To(Equal("monitoring.coreos.com/v1"))
	g.Expect(sm.GetLabels()).To(HaveKeyWithValue("release", "prometheus"))
	endpoints, found, err := unstructured.NestedSlice(sm.Object, "spec", "endpoints")
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(found).To(BeTrue())
	g.Expect(endpoints).To(HaveLen(1))
	ep := endpoints[0].(map[string]any)
	g.Expect(ep["port"]).To(Equal("https"))
	g.Expect(ep["scheme"]).To(Equal("https"))
	g.Expect(ep["interval"]).To(Equal("30s"))
	g.Expect(ep["scrapeTimeout"]).To(Equal("10s"))
	g.Expect(ep["tlsConfig"]).To(Equal(map[string]any{"insecureSkipVerify": false}))
}

func TestNetworkPolicy(t *testing.T) {
	g := NewWithT(t)
	g.Expect(find(render(t), "NetworkPolicy", "kslip-controller")).To(BeNil())

	objects := render(t,
		"controller.networkPolicy.enabled=true",
		"controller.callback.enabled=true",
		"controller.networkPolicy.metricsPeers[0].namespaceSelector.matchLabels.role=monitoring",
	)
	np := find(objects, "NetworkPolicy", "kslip-controller")
	g.Expect(np).NotTo(BeNil())
	ingress, found, err := unstructured.NestedSlice(np.Object, "spec", "ingress")
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(found).To(BeTrue())
	g.Expect(ingress).To(HaveLen(3))
}

func TestValuesSchemaRejectsInvalidValues(t *testing.T) {
	g := NewWithT(t)
	_, stderr, err := helmTemplate("image.pullPolicy=Bogus")
	g.Expect(err).To(HaveOccurred())
	g.Expect(stderr).To(ContainSubstring("values don't meet the specifications"))

	_, stderr, err = helmTemplate("controller.telemetry.otlpProtocol=thrift")
	g.Expect(err).To(HaveOccurred())
	g.Expect(stderr).To(ContainSubstring("values don't meet the specifications"))

	_, stderr, err = helmTemplate("controller.verifierJobTTLSeconds=-1")
	g.Expect(err).To(HaveOccurred())
	g.Expect(stderr).To(ContainSubstring("values don't meet the specifications"))
}

func TestTelemetryConfiguration(t *testing.T) {
	g := NewWithT(t)
	objects := render(t,
		`controller.telemetry.metricsExporter=prometheus\,otlp`,
		"controller.telemetry.otlpEndpoint=http://otel-collector.monitoring.svc:4317",
		"controller.telemetry.otlpProtocol=grpc",
		"controller.telemetry.metricExportInterval=30s",
	)
	g.Expect(controllerContainer(g, objects)["args"]).To(ContainElements(
		"--otel-metrics-exporter=prometheus,otlp",
		"--otel-exporter-otlp-endpoint=http://otel-collector.monitoring.svc:4317",
		"--otel-exporter-otlp-protocol=grpc",
		"--otel-metric-export-interval=30s",
	))
}

func TestQuickstartManifestsAreAcceptedByTheAPIServer(t *testing.T) {
	g := NewWithT(t)
	files, err := filepath.Glob("../../examples/quickstart/*.yaml")
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(files).NotTo(BeEmpty())

	for _, file := range files {
		data, err := os.ReadFile(file)
		g.Expect(err).NotTo(HaveOccurred(), file)
		decoder := yaml.NewYAMLOrJSONDecoder(bytes.NewReader(data), 4096)
		for {
			object := &unstructured.Unstructured{}
			err := decoder.Decode(object)
			if errors.Is(err, io.EOF) {
				break
			}
			g.Expect(err).NotTo(HaveOccurred(), file)
			if len(object.Object) == 0 {
				continue
			}
			if object.GetNamespace() == "" {
				object.SetNamespace(namespace)
			}
			g.Expect(kube.Create(context.Background(), object, client.DryRunAll)).To(Succeed(),
				"%s: %s %s", file, object.GetKind(), object.GetName())
		}
	}
}

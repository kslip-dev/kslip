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

package app

import (
	"context"
	"crypto/tls"
	"flag"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/a2aproject/a2a-go/v2/a2a"
	kagentv1alpha3 "github.com/kagent-dev/kagent/go/api/v1alpha3"
	. "github.com/onsi/gomega"
	coordinationv1 "k8s.io/api/coordination/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"

	kslipv1alpha1 "github.com/kslip-dev/kslip/api/v1alpha1"
	"github.com/kslip-dev/kslip/internal/kagent"
	"github.com/kslip-dev/kslip/internal/kagent/fake"
	"github.com/kslip-dev/kslip/internal/telemetry"
	"github.com/kslip-dev/kslip/internal/testenv"
	"github.com/kslip-dev/kslip/internal/workflow"
)

var cfg *rest.Config

func TestMain(m *testing.M) {
	ctrl.SetLogger(zap.New(zap.UseDevMode(true)))

	var stop func() error
	var err error
	cfg, stop, err = testenv.Start()
	if err != nil {
		fmt.Fprintf(os.Stderr, "%v\n", err)
		os.Exit(1)
	}
	code := m.Run()
	if err := stop(); err != nil {
		fmt.Fprintf(os.Stderr, "stop test control plane: %v\n", err)
		os.Exit(1)
	}
	os.Exit(code)
}

// freeAddress returns a loopback address no listener holds.
func freeAddress(t testing.TB) string {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("reserve address: %v", err)
	}
	address := listener.Addr().String()
	if err := listener.Close(); err != nil {
		t.Fatalf("release address: %v", err)
	}
	return address
}

// testOptions returns the default options, adjusted so several managers can
// run in one process and none reaches a kagent control plane.
func testOptions() Options {
	opts := NewOptions()
	opts.HealthProbeBindAddress = "0"
	opts.Kagent.APIURL = "http://127.0.0.1:1"
	opts.skipNameValidation = true
	return opts
}

// start runs a manager built from opts and returns a function that stops it
// and reports the error it exited with.
func start(t testing.TB, opts Options) (stop func() error) {
	t.Helper()
	return startWithConfig(t, cfg, opts)
}

func startWithConfig(t testing.TB, config *rest.Config, opts Options) (stop func() error) {
	t.Helper()
	mgr, err := NewManager(config, opts)
	if err != nil {
		t.Fatalf("create manager: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	exited := make(chan error, 1)
	go func() { exited <- mgr.Start(ctx) }()

	stopped := false
	stop = func() error {
		if stopped {
			return nil
		}
		stopped = true
		cancel()
		select {
		case err := <-exited:
			return err
		case <-time.After(30 * time.Second):
			return fmt.Errorf("manager did not stop")
		}
	}
	t.Cleanup(func() {
		if err := stop(); err != nil {
			t.Errorf("stop manager: %v", err)
		}
	})
	return stop
}

func status(g Gomega, httpClient *http.Client, url string) int {
	response, err := httpClient.Get(url)
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(response.Body.Close()).To(Succeed())
	return response.StatusCode
}

func TestManagerServesProbes(t *testing.T) {
	g := NewWithT(t)
	opts := testOptions()
	opts.HealthProbeBindAddress = freeAddress(t)
	start(t, opts)

	for _, path := range []string{"/healthz", "/readyz"} {
		g.Eventually(func(g Gomega) {
			g.Expect(status(g, http.DefaultClient, "http://"+opts.HealthProbeBindAddress+path)).To(Equal(http.StatusOK))
		}).WithTimeout(30 * time.Second).WithPolling(100 * time.Millisecond).Should(Succeed())
	}
}

func TestManagerAcceptsTaskNotifications(t *testing.T) {
	g := NewWithT(t)
	opts := testOptions()
	opts.CallbackBindAddress = freeAddress(t)
	opts.CallbackURL = "http://" + opts.CallbackBindAddress
	start(t, opts)

	g.Eventually(func(g Gomega) {
		body := strings.NewReader(`{"statusUpdate":{"taskId":"example-task"}}`)
		response, err := http.Post(opts.CallbackURL+"/a2a/callbacks/default/example-seat", "application/json", body)
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(response.Body.Close()).To(Succeed())
		g.Expect(response.StatusCode).To(Equal(http.StatusNoContent))
	}).WithTimeout(30 * time.Second).WithPolling(100 * time.Millisecond).Should(Succeed())
}

func TestNotificationStandbyAsksForRetry(t *testing.T) {
	g := NewWithT(t)
	elected := make(chan struct{})
	handler := activeHandler(elected, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	}))
	request := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/a2a/callbacks/default/example-seat", nil)
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, request)
	g.Expect(response.Code).To(Equal(http.StatusServiceUnavailable))

	close(elected)
	response = httptest.NewRecorder()
	handler.ServeHTTP(response, request)
	g.Expect(response.Code).To(Equal(http.StatusNoContent))
}

func TestAssignmentSelectorExcludesTerminalResults(t *testing.T) {
	g := NewWithT(t)
	ctx := t.Context()
	kube, err := client.New(cfg, client.Options{Scheme: NewScheme()})
	g.Expect(err).NotTo(HaveOccurred())
	claimName := "selector-seat"
	var queued string
	for _, phase := range []kslipv1alpha1.AssignmentPhase{
		"", kslipv1alpha1.AssignmentSucceeded, kslipv1alpha1.AssignmentFailed, kslipv1alpha1.AssignmentCanceled,
	} {
		work := &kslipv1alpha1.Assignment{
			Namespace: "default", GenerateName: "selector-work-",
			Spec: kslipv1alpha1.AssignmentSpec{ClaimName: claimName, Text: "Check dispatch selector."},
		}
		g.Expect(kube.Create(ctx, work)).To(Succeed())
		t.Cleanup(func() { _ = kube.Delete(context.Background(), work) })
		if phase == "" {
			queued = work.Name
			continue
		}
		work.Status.Phase = phase
		g.Expect(kube.Status().Update(ctx, work)).To(Succeed())
	}

	selector, err := fields.ParseSelector("spec.claimName=" + claimName +
		",status.phase!=Succeeded,status.phase!=Failed,status.phase!=Canceled")
	g.Expect(err).NotTo(HaveOccurred())
	listed := &kslipv1alpha1.AssignmentList{}
	g.Expect(kube.List(ctx, listed, client.InNamespace("default"), client.MatchingFieldsSelector{Selector: selector})).To(Succeed())
	g.Expect(listed.Items).To(ConsistOf(HaveField("Name", queued)))
}

func TestManagerDispatchesAssignmentAndRecordsItsOutcome(t *testing.T) {
	g := NewWithT(t)
	server, err := fake.Start()
	g.Expect(err).NotTo(HaveOccurred())
	t.Cleanup(server.Stop)
	ctx := t.Context()
	kube, err := client.New(cfg, client.Options{Scheme: NewScheme()})
	g.Expect(err).NotTo(HaveOccurred())
	agent := &kagentv1alpha3.Agent{}
	agent.Namespace, agent.GenerateName = "default", "assignment-agent-"
	agent.Spec.Template.Ref = &corev1.LocalObjectReference{Name: "builder"}
	agent.Spec.HarnessRef = corev1.LocalObjectReference{Name: "default"}
	g.Expect(kube.Create(ctx, agent)).To(Succeed())
	t.Cleanup(func() { _ = kube.Delete(context.Background(), agent) })
	server.SetAgent(client.ObjectKeyFromObject(agent), string(agent.UID), "rev-1")
	agent.Status.LatestSuccessfulRevision = "rev-1"
	g.Expect(kube.Status().Update(ctx, agent)).To(Succeed())

	opts := testOptions()
	opts.Kagent.APIURL = server.URL()
	opts.CallbackBindAddress = freeAddress(t)
	opts.CallbackURL = "http://" + opts.CallbackBindAddress
	start(t, opts)

	claim := &kslipv1alpha1.AgentClaim{}
	claim.Namespace, claim.GenerateName = agent.Namespace, "assignment-seat-"
	claim.Spec.AgentRef.Name = agent.Name
	g.Expect(kube.Create(ctx, claim)).To(Succeed())
	t.Cleanup(func() { _ = kube.Delete(context.Background(), claim) })

	assignment := &kslipv1alpha1.Assignment{
		Namespace: agent.Namespace, GenerateName: "test-task-",
		Spec: kslipv1alpha1.AssignmentSpec{ClaimName: claim.Name, Text: "Run the tests."},
	}
	g.Expect(kube.Create(ctx, assignment)).To(Succeed())
	t.Cleanup(func() { _ = kube.Delete(context.Background(), assignment) })
	key := client.ObjectKeyFromObject(assignment)
	g.Eventually(func(g Gomega) {
		g.Expect(kube.Get(ctx, key, assignment)).To(Succeed())
		g.Expect(assignment.Status.SessionID).NotTo(BeEmpty())
		g.Expect(assignment.Status.TaskID).NotTo(BeEmpty())
	}).WithTimeout(30 * time.Second).WithPolling(100 * time.Millisecond).Should(Succeed())
	sessionID, taskID := assignment.Status.SessionID, assignment.Status.TaskID
	server.Settle(taskID, a2a.TaskStateInputRequired, "Which suite?")
	g.Eventually(func(g Gomega) {
		g.Expect(kube.Get(ctx, key, assignment)).To(Succeed())
		g.Expect(assignment.Status.Phase).To(Equal(kslipv1alpha1.AssignmentInputRequired))
	}).WithTimeout(20 * time.Second).WithPolling(100 * time.Millisecond).Should(Succeed())

	server.SetAgent(client.ObjectKeyFromObject(agent), string(agent.UID), "rev-2")
	agent.Status.LatestSuccessfulRevision = "rev-2"
	g.Expect(kube.Status().Update(ctx, agent)).To(Succeed())
	claimKey := client.ObjectKeyFromObject(claim)
	g.Eventually(func(g Gomega) {
		g.Expect(kube.Get(ctx, claimKey, claim)).To(Succeed())
		current := meta.FindStatusCondition(claim.Status.Conditions, kslipv1alpha1.AgentClaimConditionRevisionCurrent)
		g.Expect(current).NotTo(BeNil())
		g.Expect(current.Reason).To(Equal(kslipv1alpha1.ReasonRebindWaitingForIdle))
		g.Expect(claim.Status.Session).NotTo(BeNil())
		g.Expect(claim.Status.Session.ID).To(Equal(sessionID))
	}).WithTimeout(20 * time.Second).WithPolling(100 * time.Millisecond).Should(Succeed())

	assignment.Spec.Reply = &kslipv1alpha1.AssignmentReply{ID: "unit-suite", Text: "Run the unit tests."}
	g.Expect(kube.Update(ctx, assignment)).To(Succeed())
	g.Eventually(func(g Gomega) {
		g.Expect(kube.Get(ctx, key, assignment)).To(Succeed())
		g.Expect(assignment.Status.Phase).To(Equal(kslipv1alpha1.AssignmentRunning))
		g.Expect(assignment.Status.SessionID).To(Equal(sessionID))
		g.Expect(assignment.Status.TaskID).To(Equal(taskID))
	}).WithTimeout(20 * time.Second).WithPolling(100 * time.Millisecond).Should(Succeed())
	server.Settle(taskID, a2a.TaskStateCompleted, "All tests pass.")
	g.Eventually(func(g Gomega) {
		g.Expect(kube.Get(ctx, key, assignment)).To(Succeed())
		g.Expect(assignment.Status.Phase).To(Equal(kslipv1alpha1.AssignmentSucceeded))
		g.Expect(assignment.Status.Text).To(Equal("All tests pass."))
	}).WithTimeout(20 * time.Second).WithPolling(100 * time.Millisecond).Should(Succeed())
	g.Eventually(func(g Gomega) {
		g.Expect(kube.Get(ctx, claimKey, claim)).To(Succeed())
		g.Expect(claim.Status.Session).NotTo(BeNil())
		g.Expect(claim.Status.Session.Revision).To(Equal("rev-2"))
		g.Expect(claim.Status.Session.ID).NotTo(Equal(sessionID))
	}).WithTimeout(20 * time.Second).WithPolling(100 * time.Millisecond).Should(Succeed())
}

func TestManagerRejectsUnauthenticatedMetricsRequests(t *testing.T) {
	g := NewWithT(t)
	opts := testOptions()
	opts.MetricsBindAddress = freeAddress(t)
	start(t, opts)

	// The endpoint presents a self-signed certificate.
	httpClient := &http.Client{Transport: &http.Transport{
		TLSClientConfig: &tls.Config{InsecureSkipVerify: true}, //nolint:gosec
	}}
	g.Eventually(func(g Gomega) {
		g.Expect(status(g, httpClient, "https://"+opts.MetricsBindAddress+"/metrics")).To(Equal(http.StatusUnauthorized))
	}).WithTimeout(30 * time.Second).WithPolling(100 * time.Millisecond).Should(Succeed())
}

func TestManagerServesMetricsWithoutAuthenticationWhenInsecure(t *testing.T) {
	g := NewWithT(t)
	opts := testOptions()
	opts.MetricsBindAddress = freeAddress(t)
	opts.MetricsSecure = false
	start(t, opts)

	g.Eventually(func(g Gomega) {
		resp, err := http.Get("http://" + opts.MetricsBindAddress + "/metrics")
		g.Expect(err).NotTo(HaveOccurred())
		defer func() { _ = resp.Body.Close() }()
		g.Expect(resp.StatusCode).To(Equal(http.StatusOK))
		body, err := io.ReadAll(resp.Body)
		g.Expect(err).NotTo(HaveOccurred())
		text := string(body)
		g.Expect(text).To(ContainSubstring("kslip_build_info"))
		g.Expect(text).To(ContainSubstring("kslip_agentclaims"))
		g.Expect(text).To(ContainSubstring("kslip_agentset_replicas"))
		g.Expect(text).To(ContainSubstring("kslip_workflow_runs"))
		g.Expect(text).To(ContainSubstring("kslip_workflow_backlogs"))
		g.Expect(text).To(ContainSubstring("kslip_workflow_schedules"))
		g.Expect(text).To(ContainSubstring("kslip_workflow_dispatches"))
	}).WithTimeout(30 * time.Second).WithPolling(100 * time.Millisecond).Should(Succeed())
}

func TestManagerHoldsAndReleasesLeaderLease(t *testing.T) {
	g := NewWithT(t)
	opts := testOptions()
	opts.LeaderElect = true
	opts.LeaderElectionNamespace = "default"
	stop := start(t, opts)

	kube, err := client.New(cfg, client.Options{Scheme: scheme.Scheme})
	g.Expect(err).NotTo(HaveOccurred())
	key := types.NamespacedName{Namespace: opts.LeaderElectionNamespace, Name: LeaderElectionID}
	holder := func(g Gomega) string {
		lease := &coordinationv1.Lease{}
		g.Expect(kube.Get(context.Background(), key, lease)).To(Succeed())
		if lease.Spec.HolderIdentity == nil {
			return ""
		}
		return *lease.Spec.HolderIdentity
	}

	g.Eventually(holder).WithTimeout(30 * time.Second).WithPolling(100 * time.Millisecond).ShouldNot(BeEmpty())
	g.Expect(stop()).To(Succeed())
	g.Eventually(holder).WithTimeout(30 * time.Second).WithPolling(100 * time.Millisecond).Should(BeEmpty())
}

func TestOptionsFlags(t *testing.T) {
	g := NewWithT(t)

	defaults := NewOptions()
	fs := flag.NewFlagSet("defaults", flag.ContinueOnError)
	defaults.AddFlags(fs)
	g.Expect(fs.Parse(nil)).To(Succeed())
	g.Expect(defaults).To(Equal(Options{
		MetricsBindAddress:     "0",
		MetricsSecure:          true,
		HealthProbeBindAddress: ":8081",
		SessionResyncPeriod:    time.Minute,
		CallbackBindAddress:    ":8080",
		VerifierPods: workflow.VerifierPodOptions{
			JobTTLSeconds: new(workflow.DefaultVerifierJobTTLSeconds),
		},
	}))

	parsed := NewOptions()
	fs = flag.NewFlagSet("parsed", flag.ContinueOnError)
	parsed.AddFlags(fs)
	g.Expect(fs.Parse([]string{
		"--metrics-bind-address=:8443",
		"--metrics-secure=false",
		"--metrics-cert-dir=/certs",
		"--health-probe-bind-address=:9000",
		"--leader-elect",
		"--leader-election-namespace=kslip-system",
		"--enable-http2",
		"--kagent-api-url=http://kagent-controller.kagent.svc.cluster.local:8083",
		"--kagent-token-file=/var/run/secrets/kslip.dev/kagent/token",
		"--kagent-user-id=kslip@example.com",
		"--session-resync-period=30s",
		"--callback-bind-address=:9090",
		"--callback-url=http://kslip-callback.kslip-system.svc:8080",
		"--callback-jwks-url=http://kagent-controller.kagent.svc:8083/.well-known/jwks.json",
		"--callback-issuer=kagent",
		"--verifier-job-ttl-seconds=600",
		"--otel-metrics-exporter=prometheus,otlp",
		"--otel-exporter-otlp-endpoint=http://otel-collector.monitoring.svc:4317",
		"--otel-exporter-otlp-protocol=grpc",
		"--otel-metric-export-interval=30s",
	})).To(Succeed())
	g.Expect(parsed).To(Equal(Options{
		MetricsBindAddress:      ":8443",
		MetricsSecure:           false,
		MetricsCertDir:          "/certs",
		HealthProbeBindAddress:  ":9000",
		LeaderElect:             true,
		LeaderElectionNamespace: "kslip-system",
		EnableHTTP2:             true,
		Kagent: kagent.Config{
			APIURL:    "http://kagent-controller.kagent.svc.cluster.local:8083",
			TokenFile: "/var/run/secrets/kslip.dev/kagent/token",
			UserID:    "kslip@example.com",
		},
		SessionResyncPeriod: 30 * time.Second,
		CallbackBindAddress: ":9090",
		CallbackURL:         "http://kslip-callback.kslip-system.svc:8080",
		CallbackKeysURL:     "http://kagent-controller.kagent.svc:8083/.well-known/jwks.json",
		CallbackIssuer:      "kagent",
		VerifierPods: workflow.VerifierPodOptions{
			JobTTLSeconds: new(int32(600)),
		},
		Telemetry: telemetry.Config{
			MetricsExporter: "prometheus,otlp",
			OTLPEndpoint:    "http://otel-collector.monitoring.svc:4317",
			OTLPProtocol:    "grpc",
			ExportInterval:  30 * time.Second,
		},
	}))

	zeroTTL := NewOptions()
	fs = flag.NewFlagSet("zero-ttl", flag.ContinueOnError)
	zeroTTL.AddFlags(fs)
	g.Expect(fs.Parse([]string{"--verifier-job-ttl-seconds=0"})).To(Succeed())
	g.Expect(zeroTTL.VerifierPods.JobTTLSeconds).To(HaveValue(Equal(int32(0))))
	g.Expect(zeroTTL.VerifierPods.Validate()).To(Succeed())

	negTTL := NewOptions()
	fs = flag.NewFlagSet("neg-ttl", flag.ContinueOnError)
	negTTL.AddFlags(fs)
	g.Expect(fs.Parse([]string{"--verifier-job-ttl-seconds=-10"})).To(Succeed())
	g.Expect(negTTL.VerifierPods.Validate()).To(HaveOccurred())
}

func TestManagerRequiresAKagentEndpoint(t *testing.T) {
	g := NewWithT(t)
	opts := testOptions()
	opts.Kagent.APIURL = ""
	_, err := NewManager(cfg, opts)
	g.Expect(err).To(MatchError(ContainSubstring("kagent API URL is required")))
}

func TestManagerRequiresAPositiveResyncPeriod(t *testing.T) {
	g := NewWithT(t)
	opts := testOptions()
	opts.SessionResyncPeriod = 0
	_, err := NewManager(cfg, opts)
	g.Expect(err).To(MatchError(ContainSubstring("session resync period must be positive")))
}

func TestOptionsValidateCallbacksAndVerifiers(t *testing.T) {
	for name, mutate := range map[string]func(*Options){
		"issuer without jwks": func(o *Options) { o.CallbackIssuer = "kagent" },
		"callback url with path": func(o *Options) {
			o.CallbackURL = "http://cb.local:8080/extra"
		},
		"callback url with query": func(o *Options) {
			o.CallbackURL = "http://cb.local:8080?x=1"
		},
		"callback url with creds": func(o *Options) {
			o.CallbackURL = "http://user:pass@cb.local:8080"
		},
		"callback url bad scheme": func(o *Options) {
			o.CallbackURL = "ftp://cb.local:8080"
		},
		"callback url without bind address": func(o *Options) {
			o.CallbackURL = "http://cb.local:8080"
			o.CallbackBindAddress = ""
		},
		"bad jwks url": func(o *Options) {
			o.CallbackKeysURL = "ftp://keys.local/jwks.json"
		},
	} {
		t.Run(name, func(t *testing.T) {
			opts := NewOptions()
			mutate(&opts)
			NewWithT(t).Expect(opts.validateCallbacks()).To(HaveOccurred())
		})
	}

	g := NewWithT(t)
	opts := testOptions()
	opts.Verifiers = "{not-json"
	_, err := NewManager(cfg, opts)
	g.Expect(err).To(HaveOccurred())
}

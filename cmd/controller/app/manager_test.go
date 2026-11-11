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

package app_test

import (
	"context"
	"crypto/tls"
	"flag"
	"fmt"
	"net"
	"net/http"
	"os"
	"testing"
	"time"

	. "github.com/onsi/gomega"
	coordinationv1 "k8s.io/api/coordination/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/envtest"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"

	"github.com/tflynn3/slipway/cmd/controller/app"
)

var cfg *rest.Config

func TestMain(m *testing.M) {
	ctrl.SetLogger(zap.New(zap.UseDevMode(true)))

	env := &envtest.Environment{}
	var err error
	cfg, err = env.Start()
	if err != nil {
		fmt.Fprintf(os.Stderr, "start test control plane (run through `make test`): %v\n", err)
		os.Exit(1)
	}
	code := m.Run()
	if err := env.Stop(); err != nil {
		fmt.Fprintf(os.Stderr, "stop test control plane: %v\n", err)
		os.Exit(1)
	}
	os.Exit(code)
}

// freeAddress returns a loopback address no listener holds.
func freeAddress(t *testing.T) string {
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

// start runs a manager built from opts and returns a function that stops it
// and reports the error it exited with.
func start(t *testing.T, opts app.Options) (stop func() error) {
	t.Helper()
	mgr, err := app.NewManager(cfg, opts)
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
	opts := app.NewOptions()
	opts.HealthProbeBindAddress = freeAddress(t)
	start(t, opts)

	for _, path := range []string{"/healthz", "/readyz"} {
		g.Eventually(func(g Gomega) {
			g.Expect(status(g, http.DefaultClient, "http://"+opts.HealthProbeBindAddress+path)).To(Equal(http.StatusOK))
		}).WithTimeout(30 * time.Second).WithPolling(100 * time.Millisecond).Should(Succeed())
	}
}

func TestManagerRejectsUnauthenticatedMetricsRequests(t *testing.T) {
	g := NewWithT(t)
	opts := app.NewOptions()
	opts.HealthProbeBindAddress = "0"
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
	opts := app.NewOptions()
	opts.HealthProbeBindAddress = "0"
	opts.MetricsBindAddress = freeAddress(t)
	opts.MetricsSecure = false
	start(t, opts)

	g.Eventually(func(g Gomega) {
		g.Expect(status(g, http.DefaultClient, "http://"+opts.MetricsBindAddress+"/metrics")).To(Equal(http.StatusOK))
	}).WithTimeout(30 * time.Second).WithPolling(100 * time.Millisecond).Should(Succeed())
}

func TestManagerHoldsAndReleasesLeaderLease(t *testing.T) {
	g := NewWithT(t)
	opts := app.NewOptions()
	opts.HealthProbeBindAddress = "0"
	opts.LeaderElect = true
	opts.LeaderElectionNamespace = "default"
	stop := start(t, opts)

	kube, err := client.New(cfg, client.Options{Scheme: scheme.Scheme})
	g.Expect(err).NotTo(HaveOccurred())
	key := types.NamespacedName{Namespace: opts.LeaderElectionNamespace, Name: app.LeaderElectionID}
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

	defaults := app.NewOptions()
	fs := flag.NewFlagSet("defaults", flag.ContinueOnError)
	defaults.AddFlags(fs)
	g.Expect(fs.Parse(nil)).To(Succeed())
	g.Expect(defaults).To(Equal(app.Options{
		MetricsBindAddress:     "0",
		MetricsSecure:          true,
		HealthProbeBindAddress: ":8081",
	}))

	parsed := app.NewOptions()
	fs = flag.NewFlagSet("parsed", flag.ContinueOnError)
	parsed.AddFlags(fs)
	g.Expect(fs.Parse([]string{
		"--metrics-bind-address=:8443",
		"--metrics-secure=false",
		"--metrics-cert-dir=/certs",
		"--health-probe-bind-address=:9000",
		"--leader-elect",
		"--leader-election-namespace=slipway-system",
		"--enable-http2",
	})).To(Succeed())
	g.Expect(parsed).To(Equal(app.Options{
		MetricsBindAddress:      ":8443",
		MetricsSecure:           false,
		MetricsCertDir:          "/certs",
		HealthProbeBindAddress:  ":9000",
		LeaderElect:             true,
		LeaderElectionNamespace: "slipway-system",
		EnableHTTP2:             true,
	}))
}

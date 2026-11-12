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

package controller_test

import (
	"context"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/go-logr/logr"
	kagentv1alpha3 "github.com/kagent-dev/kagent/go/api/v1alpha3"
	"k8s.io/apimachinery/pkg/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	slipwayv1alpha1 "github.com/tflynn3/slipway/api/v1alpha1"
	"github.com/tflynn3/slipway/internal/controller"
	"github.com/tflynn3/slipway/internal/kagent"
	"github.com/tflynn3/slipway/internal/kagent/fake"
	"github.com/tflynn3/slipway/internal/testenv"
)

const (
	// kagentToken is the bearer token the reconciler presents to kagent.
	kagentToken = "service-account-token"
	// kagentUser is the identity the reconciler presents to a kagent
	// installation without authentication.
	kagentUser = "slipway@example.com"
)

var (
	// kube reads and writes the test control plane directly.
	kube client.Client
	// kagentAPI is the kagent Session API the reconciler talks to.
	kagentAPI *fake.Server
)

func TestMain(m *testing.M) {
	os.Exit(run(m))
}

func run(m *testing.M) int {
	// Controller logs, which include the failures tests inject on purpose,
	// are shown only on a verbose run.
	flag.Parse()
	ctrl.SetLogger(logr.Discard())
	if testing.Verbose() {
		ctrl.SetLogger(zap.New(zap.UseDevMode(true)))
	}
	fail := func(step string, err error) int {
		fmt.Fprintf(os.Stderr, "%s: %v\n", step, err)
		return 1
	}

	cfg, stop, err := testenv.Start()
	if err != nil {
		return fail("start test control plane", err)
	}
	defer func() {
		if err := stop(); err != nil {
			fmt.Fprintf(os.Stderr, "stop test control plane: %v\n", err)
		}
	}()

	scheme := runtime.NewScheme()
	for _, add := range []func(*runtime.Scheme) error{
		clientgoscheme.AddToScheme, slipwayv1alpha1.AddToScheme, kagentv1alpha3.AddToScheme,
	} {
		if err := add(scheme); err != nil {
			return fail("build scheme", err)
		}
	}
	if kube, err = client.New(cfg, client.Options{Scheme: scheme}); err != nil {
		return fail("create client", err)
	}

	if kagentAPI, err = fake.Start(); err != nil {
		return fail("start kagent API", err)
	}
	defer kagentAPI.Stop()

	tokenFile := filepath.Join(os.TempDir(), fmt.Sprintf("slipway-kagent-token-%d", os.Getpid()))
	if err := os.WriteFile(tokenFile, []byte(kagentToken+"\n"), 0o600); err != nil {
		return fail("write kagent token", err)
	}
	defer func() { _ = os.Remove(tokenFile) }()
	sessions, err := kagent.NewClient(kagent.Config{APIURL: kagentAPI.URL(), TokenFile: tokenFile, UserID: kagentUser})
	if err != nil {
		return fail("create kagent client", err)
	}
	defer func() { _ = sessions.Close() }()

	mgr, err := ctrl.NewManager(cfg, ctrl.Options{
		Scheme:                 scheme,
		Metrics:                metricsserver.Options{BindAddress: "0"},
		HealthProbeBindAddress: "0",
	})
	if err != nil {
		return fail("create manager", err)
	}
	reconciler := &controller.AgentClaimReconciler{
		Client:            mgr.GetClient(),
		Sessions:          sessions,
		Recorder:          mgr.GetEventRecorder("slipway-controller"),
		ResyncPeriod:      100 * time.Millisecond,
		RetryInterval:     50 * time.Millisecond,
		IdleRetryInterval: 50 * time.Millisecond,
	}
	if err := reconciler.SetupWithManager(mgr); err != nil {
		return fail("register AgentClaim reconciler", err)
	}
	sets := &controller.AgentSetReconciler{Client: mgr.GetClient(), Recorder: mgr.GetEventRecorder("slipway-controller")}
	if err := sets.SetupWithManager(mgr); err != nil {
		return fail("register AgentSet reconciler", err)
	}
	leases := &controller.PathLeaseReconciler{Client: mgr.GetClient(), Recorder: mgr.GetEventRecorder("slipway-controller")}
	if err := leases.SetupWithManager(mgr); err != nil {
		return fail("register PathLease reconciler", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	exited := make(chan error, 1)
	go func() { exited <- mgr.Start(ctx) }()

	code := m.Run()

	cancel()
	if err := <-exited; err != nil {
		return fail("run manager", err)
	}
	return code
}

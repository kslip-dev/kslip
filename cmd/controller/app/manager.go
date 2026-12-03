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

// Package app assembles the kslip controller manager.
package app

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"time"

	kagentv1alpha3 "github.com/kagent-dev/kagent/go/api/v1alpha3"
	"k8s.io/apimachinery/pkg/runtime"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/config"
	"sigs.k8s.io/controller-runtime/pkg/healthz"
	"sigs.k8s.io/controller-runtime/pkg/manager"
	ctrlmetrics "sigs.k8s.io/controller-runtime/pkg/metrics"
	"sigs.k8s.io/controller-runtime/pkg/metrics/filters"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	kslipv1alpha1 "github.com/kslip-dev/kslip/api/v1alpha1"
	"github.com/kslip-dev/kslip/internal/backlog"
	"github.com/kslip-dev/kslip/internal/change"
	"github.com/kslip-dev/kslip/internal/controller"
	"github.com/kslip-dev/kslip/internal/dispatch"
	"github.com/kslip-dev/kslip/internal/gitlimit"
	"github.com/kslip-dev/kslip/internal/kagent"
	"github.com/kslip-dev/kslip/internal/schedule"
	"github.com/kslip-dev/kslip/internal/seat"
	"github.com/kslip-dev/kslip/internal/telemetry"
	"github.com/kslip-dev/kslip/internal/workflow"
)

// LeaderElectionID names the Lease replicas compete for.
const LeaderElectionID = "controller.kslip.dev"

const (
	defaultClientQPS   = 50
	defaultClientBurst = 100
)

// NewScheme returns a scheme holding every type the manager reads or writes.
func NewScheme() *runtime.Scheme {
	scheme := runtime.NewScheme()
	utilruntime.Must(clientgoscheme.AddToScheme(scheme))
	utilruntime.Must(kslipv1alpha1.AddToScheme(scheme))
	utilruntime.Must(kagentv1alpha3.AddToScheme(scheme))
	return scheme
}

// NewManager builds a controller manager for the cluster cfg points at, with
// every kslip reconciler registered. The caller starts it.
func NewManager(cfg *rest.Config, opts Options) (_ ctrl.Manager, resultErr error) {
	if opts.SessionResyncPeriod <= 0 {
		return nil, errors.New("session resync period must be positive")
	}
	if err := opts.validateCallbacks(); err != nil {
		return nil, err
	}
	if err := opts.VerifierPods.Validate(); err != nil {
		return nil, err
	}
	telCfg := opts.Telemetry
	telCfg.ServiceVersion = BuildInfo().Version
	telCfg.EnablePrometheus = opts.MetricsBindAddress != "" && opts.MetricsBindAddress != "0"
	if err := telCfg.Validate(); err != nil {
		return nil, fmt.Errorf("validate telemetry options: %w", err)
	}
	telProvider, err := telemetry.Init(context.Background(), telCfg, ctrlmetrics.Registry)
	if err != nil {
		return nil, fmt.Errorf("initialize telemetry: %w", err)
	}
	defer func() {
		if resultErr != nil {
			resultErr = errors.Join(resultErr, telProvider.Shutdown(context.Background()))
		}
	}()
	sessions, err := kagent.NewClient(opts.Kagent)
	if err != nil {
		return nil, err
	}
	defer func() {
		if resultErr != nil {
			resultErr = errors.Join(resultErr, sessions.Close())
		}
	}()
	gateway, err := kagent.NewGateway(opts.Kagent)
	if err != nil {
		return nil, fmt.Errorf("create kagent task gateway: %w", err)
	}
	defer func() {
		if resultErr != nil {
			resultErr = errors.Join(resultErr, gateway.Close())
		}
	}()

	var tlsOpts []func(*tls.Config)
	if !opts.EnableHTTP2 {
		// HTTP/1.1 only, which keeps the endpoint clear of the HTTP/2 Stream
		// Cancellation and Rapid Reset vulnerabilities (GHSA-qppj-fm5r-hxr3,
		// GHSA-4374-p667-p6c8).
		tlsOpts = append(tlsOpts, func(c *tls.Config) {
			c.NextProtos = []string{"http/1.1"}
		})
	}

	metricsOpts := metricsserver.Options{
		BindAddress:   opts.MetricsBindAddress,
		SecureServing: opts.MetricsSecure,
		CertDir:       opts.MetricsCertDir,
		TLSOpts:       tlsOpts,
	}
	if opts.MetricsSecure {
		metricsOpts.FilterProvider = filters.WithAuthenticationAndAuthorization
	}

	clientCfg := rest.CopyConfig(cfg)
	if clientCfg.QPS == 0 {
		clientCfg.QPS = defaultClientQPS
		if clientCfg.Burst == 0 {
			clientCfg.Burst = defaultClientBurst
		}
	}

	mgr, err := ctrl.NewManager(clientCfg, ctrl.Options{
		Scheme:                  NewScheme(),
		Metrics:                 metricsOpts,
		HealthProbeBindAddress:  opts.HealthProbeBindAddress,
		LeaderElection:          opts.LeaderElect,
		LeaderElectionID:        LeaderElectionID,
		LeaderElectionNamespace: opts.LeaderElectionNamespace,
		GracefulShutdownTimeout: new(30 * time.Second),
		// The process exits as soon as the manager stops, so the leader can
		// give up its Lease on shutdown and let a successor take over at once.
		LeaderElectionReleaseOnCancel: true,
		Controller: config.Controller{
			SkipNameValidation: new(opts.skipNameValidation),
		},
	})
	if err != nil {
		return nil, fmt.Errorf("create manager: %w", err)
	}
	claims := &controller.AgentClaimReconciler{
		Client:       mgr.GetClient(),
		Sessions:     sessions,
		Recorder:     mgr.GetEventRecorder("kslip-controller"),
		ResyncPeriod: opts.SessionResyncPeriod,
	}
	if err := claims.SetupWithManager(mgr); err != nil {
		return nil, fmt.Errorf("register AgentClaim reconciler: %w", err)
	}
	sets := &controller.AgentSetReconciler{
		Client:   mgr.GetClient(),
		Recorder: mgr.GetEventRecorder("kslip-controller"),
	}
	if err := sets.SetupWithManager(mgr); err != nil {
		return nil, fmt.Errorf("register AgentSet reconciler: %w", err)
	}
	leases := &controller.PathLeaseReconciler{
		Client:   mgr.GetClient(),
		Recorder: mgr.GetEventRecorder("kslip-controller"),
	}
	if err := leases.SetupWithManager(mgr); err != nil {
		return nil, fmt.Errorf("register PathLease reconciler: %w", err)
	}

	if err := mgr.AddHealthzCheck("healthz", healthz.Ping); err != nil {
		return nil, fmt.Errorf("add liveness check: %w", err)
	}
	if err := mgr.AddReadyzCheck("readyz", healthz.Ping); err != nil {
		return nil, fmt.Errorf("add readiness check: %w", err)
	}
	if err := addWorkControllers(mgr, opts, gateway); err != nil {
		return nil, err
	}
	if mp := telProvider.MeterProvider(); mp != nil {
		reg, err := telemetry.RegisterInventoryMetrics(mp, mgr.GetCache())
		if err != nil {
			return nil, fmt.Errorf("register inventory metrics: %w", err)
		}
		telProvider.TrackRegistration(reg)
	}
	return &controllerManager{Manager: mgr, sessions: sessions, gateway: gateway, telemetry: telProvider}, nil
}

type controllerManager struct {
	ctrl.Manager
	sessions  *kagent.Client
	gateway   *kagent.Gateway
	telemetry *telemetry.Provider
}

func (m *controllerManager) Start(ctx context.Context) error {
	// Keep connections available while the reconcilers drain.
	err := m.Manager.Start(ctx)
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	return errors.Join(err, m.telemetry.Shutdown(shutdownCtx), m.gateway.Close(), m.sessions.Close())
}

func addWorkControllers(mgr ctrl.Manager, opts Options, gateway *kagent.Gateway) error {
	var notices *seat.NoticeQueue
	if opts.CallbackURL != "" {
		notices = seat.NewNoticeQueue()
	}
	recorder := mgr.GetEventRecorder("kslip-controller")
	assignments := &seat.Reconciler{
		Client: mgr.GetClient(), APIReader: mgr.GetAPIReader(), Tasks: gateway, Recorder: recorder,
		CallbackBaseURL: opts.CallbackURL, Notices: notices,
	}
	if err := assignments.SetupWithManager(mgr); err != nil {
		return fmt.Errorf("register Assignment reconciler: %w", err)
	}
	gitLimiter := &gitlimit.Limiter{}
	changes := &change.Reconciler{
		Client: mgr.GetClient(), APIReader: mgr.GetAPIReader(), QueueCache: mgr.GetCache(), Recorder: recorder, GitLimiter: gitLimiter,
	}
	if err := changes.SetupWithManager(mgr); err != nil {
		return fmt.Errorf("register Change reconciler: %w", err)
	}
	var verifiers map[string]string
	if opts.Verifiers != "" {
		if err := json.Unmarshal([]byte(opts.Verifiers), &verifiers); err != nil {
			return fmt.Errorf("decode verifier registry: %w", err)
		}
	}
	if err := workflow.ValidateVerifiers(verifiers); err != nil {
		return err
	}
	workflows := &workflow.Reconciler{
		Client: mgr.GetClient(), APIReader: mgr.GetAPIReader(), Recorder: recorder, GitLimiter: gitLimiter, Verifiers: verifiers,
		VerifierPods: opts.VerifierPods,
	}
	if err := workflows.SetupWithManager(mgr); err != nil {
		return fmt.Errorf("register WorkflowRun reconciler: %w", err)
	}
	backlogs := &backlog.Reconciler{Client: mgr.GetClient(), APIReader: mgr.GetAPIReader()}
	if err := backlogs.SetupWithManager(mgr); err != nil {
		return fmt.Errorf("register WorkflowBacklog reconciler: %w", err)
	}
	schedules := &schedule.Reconciler{Client: mgr.GetClient(), APIReader: mgr.GetAPIReader(), Recorder: recorder}
	if err := schedules.SetupWithManager(mgr); err != nil {
		return fmt.Errorf("register WorkflowSchedule reconciler: %w", err)
	}
	dispatches := &dispatch.Reconciler{Client: mgr.GetClient(), APIReader: mgr.GetAPIReader(), Recorder: recorder}
	if err := dispatches.SetupWithManager(mgr); err != nil {
		return fmt.Errorf("register WorkflowDispatch reconciler: %w", err)
	}
	if notices != nil {
		return addNotifications(mgr, opts, notices)
	}
	return nil
}

func addNotifications(mgr ctrl.Manager, opts Options, notices *seat.NoticeQueue) error {
	receiver := &seat.Receiver{BaseURL: opts.CallbackURL, Notices: notices}
	if opts.CallbackKeysURL != "" {
		receiver.Verifier = &seat.Verifier{
			KeysURL: opts.CallbackKeysURL, Issuer: opts.CallbackIssuer, Client: &http.Client{Timeout: 10 * time.Second},
		}
	}
	server := &manager.Server{
		Name: "notifications", ShutdownTimeout: new(10 * time.Second),
		Server: &http.Server{
			Addr: opts.CallbackBindAddress, Handler: activeHandler(mgr.Elected(), receiver), ReadHeaderTimeout: 10 * time.Second,
			ReadTimeout: 30 * time.Second, WriteTimeout: 30 * time.Second, IdleTimeout: 2 * time.Minute,
		},
	}
	if err := mgr.Add(server); err != nil {
		return fmt.Errorf("register notification server: %w", err)
	}
	return nil
}

func activeHandler(elected <-chan struct{}, handler http.Handler) http.HandlerFunc {
	return func(w http.ResponseWriter, request *http.Request) {
		select {
		case <-elected:
			handler.ServeHTTP(w, request)
		default:
			http.Error(w, "notification receiver is on standby", http.StatusServiceUnavailable)
		}
	}
}

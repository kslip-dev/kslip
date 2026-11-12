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

// Package app assembles the Slipway controller manager.
package app

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"

	kagentv1alpha3 "github.com/kagent-dev/kagent/go/api/v1alpha3"
	"k8s.io/apimachinery/pkg/runtime"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/config"
	"sigs.k8s.io/controller-runtime/pkg/healthz"
	"sigs.k8s.io/controller-runtime/pkg/manager"
	"sigs.k8s.io/controller-runtime/pkg/metrics/filters"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	slipwayv1alpha1 "github.com/tflynn3/slipway/api/v1alpha1"
	"github.com/tflynn3/slipway/internal/controller"
	"github.com/tflynn3/slipway/internal/kagent"
)

// LeaderElectionID names the Lease replicas compete for.
const LeaderElectionID = "controller.slipway.dev"

// NewScheme returns a scheme holding every type the manager reads or writes.
func NewScheme() *runtime.Scheme {
	scheme := runtime.NewScheme()
	utilruntime.Must(clientgoscheme.AddToScheme(scheme))
	utilruntime.Must(slipwayv1alpha1.AddToScheme(scheme))
	utilruntime.Must(kagentv1alpha3.AddToScheme(scheme))
	return scheme
}

// NewManager builds a controller manager for the cluster cfg points at, with
// every Slipway reconciler registered. The caller starts it.
func NewManager(cfg *rest.Config, opts Options) (ctrl.Manager, error) {
	if opts.SessionResyncPeriod <= 0 {
		return nil, errors.New("session resync period must be positive")
	}
	sessions, err := kagent.NewClient(opts.Kagent)
	if err != nil {
		return nil, err
	}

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

	mgr, err := ctrl.NewManager(cfg, ctrl.Options{
		Scheme:                  NewScheme(),
		Metrics:                 metricsOpts,
		HealthProbeBindAddress:  opts.HealthProbeBindAddress,
		LeaderElection:          opts.LeaderElect,
		LeaderElectionID:        LeaderElectionID,
		LeaderElectionNamespace: opts.LeaderElectionNamespace,
		// The process exits as soon as the manager stops, so the leader can
		// give up its Lease on shutdown and let a successor take over at once.
		LeaderElectionReleaseOnCancel: true,
		Controller: config.Controller{
			SkipNameValidation: new(opts.skipNameValidation),
		},
	})
	if err != nil {
		return nil, errors.Join(fmt.Errorf("create manager: %w", err), sessions.Close())
	}
	// The kagent connection lives as long as the manager runs.
	closeSessions := manager.RunnableFunc(func(ctx context.Context) error {
		<-ctx.Done()
		return sessions.Close()
	})
	if err := mgr.Add(closeSessions); err != nil {
		return nil, errors.Join(fmt.Errorf("register kagent connection: %w", err), sessions.Close())
	}

	claims := &controller.AgentClaimReconciler{
		Client:       mgr.GetClient(),
		Sessions:     sessions,
		Recorder:     mgr.GetEventRecorder("slipway-controller"),
		ResyncPeriod: opts.SessionResyncPeriod,
	}
	if err := claims.SetupWithManager(mgr); err != nil {
		return nil, fmt.Errorf("register AgentClaim reconciler: %w", err)
	}
	sets := &controller.AgentSetReconciler{
		Client:   mgr.GetClient(),
		Recorder: mgr.GetEventRecorder("slipway-controller"),
	}
	if err := sets.SetupWithManager(mgr); err != nil {
		return nil, fmt.Errorf("register AgentSet reconciler: %w", err)
	}
	leases := &controller.PathLeaseReconciler{
		Client:   mgr.GetClient(),
		Recorder: mgr.GetEventRecorder("slipway-controller"),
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
	return mgr, nil
}

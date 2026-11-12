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

// Package app assembles the Slipway worker.
package app

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"time"

	"github.com/go-logr/logr"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/contrib/envconfig"
	temporallog "go.temporal.io/sdk/log"
	"go.temporal.io/sdk/worker"
	"k8s.io/apimachinery/pkg/runtime"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	ctrl "sigs.k8s.io/controller-runtime"
	kube "sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/healthz"
	"sigs.k8s.io/controller-runtime/pkg/manager"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	slipwayv1alpha1 "github.com/tflynn3/slipway/api/v1alpha1"
	"github.com/tflynn3/slipway/internal/change"
	"github.com/tflynn3/slipway/internal/kagent"
	"github.com/tflynn3/slipway/internal/seat"
)

const (
	// stopTimeout is how long a worker that stops waits for the activities it
	// runs. An activity that is cut short is run again by another worker.
	stopTimeout = 15 * time.Second
	// healthTimeout bounds the call that checks the connection to Temporal.
	healthTimeout = 5 * time.Second
	// keysTimeout bounds a fetch of kagent's signing keys.
	keysTimeout = 10 * time.Second
)

// NewScheme returns a scheme holding every type the worker reads.
func NewScheme() *runtime.Scheme {
	scheme := runtime.NewScheme()
	utilruntime.Must(clientgoscheme.AddToScheme(scheme))
	utilruntime.Must(slipwayv1alpha1.AddToScheme(scheme))
	return scheme
}

// New builds the worker for the cluster cfg points at: a manager that runs
// the Temporal worker and the receiver of kagent's notices. The caller starts
// it.
func New(cfg *rest.Config, opts Options) (ctrl.Manager, error) {
	if err := opts.validate(); err != nil {
		return nil, err
	}
	gateway, err := kagent.NewGateway(opts.Kagent)
	if err != nil {
		return nil, err
	}
	temporal, err := dial()
	if err != nil {
		return nil, errors.Join(err, gateway.Close())
	}
	listener, err := net.Listen("tcp", opts.CallbackBindAddress)
	if err != nil {
		temporal.Close()
		return nil, errors.Join(fmt.Errorf("listen for kagent's notices: %w", err), gateway.Close())
	}
	// The manager releases all three when it stops. Until it runs, a failure
	// does.
	release := func(err error) error {
		temporal.Close()
		return errors.Join(err, listener.Close(), gateway.Close())
	}

	mgr, err := ctrl.NewManager(cfg, ctrl.Options{
		Scheme:                 NewScheme(),
		Metrics:                metricsserver.Options{BindAddress: "0"},
		HealthProbeBindAddress: opts.HealthProbeBindAddress,
	})
	if err != nil {
		return nil, release(fmt.Errorf("create manager: %w", err))
	}
	direct, err := kube.New(cfg, kube.Options{
		Scheme: mgr.GetScheme(), Mapper: mgr.GetRESTMapper(), HTTPClient: mgr.GetHTTPClient(),
	})
	if err != nil {
		return nil, release(fmt.Errorf("create Change client: %w", err))
	}
	if err := mgr.AddHealthzCheck("healthz", healthz.Ping); err != nil {
		return nil, release(fmt.Errorf("add liveness check: %w", err))
	}
	connected := func(request *http.Request) error {
		ctx, cancel := context.WithTimeout(request.Context(), healthTimeout)
		defer cancel()
		_, err := temporal.CheckHealth(ctx, &client.CheckHealthRequest{})
		return err
	}
	if err := mgr.AddReadyzCheck("temporal", connected); err != nil {
		return nil, release(fmt.Errorf("add readiness check: %w", err))
	}

	fatal := make(chan error, 1)
	tasks := worker.New(temporal, seat.TaskQueue, worker.Options{
		WorkerStopTimeout: stopTimeout,
		OnFatalError: func(err error) {
			select {
			case fatal <- err:
			default:
			}
		},
	})
	seat.Register(tasks, &seat.Activities{
		// Claims are read from the API server, so that a seat is sent work in
		// the Session it is bound to at that moment.
		Claims:          mgr.GetAPIReader(),
		Tasks:           gateway,
		Workflows:       temporal,
		CallbackBaseURL: opts.CallbackURL,
	})
	change.Register(tasks, &change.Kubernetes{Client: direct})
	run := manager.RunnableFunc(func(ctx context.Context) error {
		defer func() {
			temporal.Close()
			_ = gateway.Close()
		}()
		if err := tasks.Start(); err != nil {
			return fmt.Errorf("start Temporal worker: %w", err)
		}
		defer tasks.Stop()
		select {
		case <-ctx.Done():
			return nil
		case err := <-fatal:
			return fmt.Errorf("run Temporal worker: %w", err)
		}
	})

	receiver := &seat.Receiver{Workflows: temporal, BaseURL: opts.CallbackURL}
	if opts.CallbackKeysURL != "" {
		receiver.Verifier = &seat.Verifier{
			KeysURL: opts.CallbackKeysURL,
			Issuer:  opts.CallbackIssuer,
			Client:  &http.Client{Timeout: keysTimeout},
		}
	}
	notices := &manager.Server{
		Name:     "notices",
		Listener: listener,
		Server: &http.Server{
			Handler:           receiver,
			ReadHeaderTimeout: 10 * time.Second,
			ReadTimeout:       30 * time.Second,
			WriteTimeout:      30 * time.Second,
			IdleTimeout:       2 * time.Minute,
		},
	}
	if err := errors.Join(mgr.Add(run), mgr.Add(notices)); err != nil {
		return nil, release(fmt.Errorf("register the worker with the manager: %w", err))
	}
	return mgr, nil
}

// validate reports the first setting the worker cannot run with.
func (o Options) validate() error {
	for name, value := range map[string]string{"callback URL": o.CallbackURL, "callback JWKS URL": o.CallbackKeysURL} {
		if value == "" {
			continue
		}
		parsed, err := url.Parse(value)
		if err != nil || parsed.Host == "" || (parsed.Scheme != "http" && parsed.Scheme != "https") {
			return fmt.Errorf("%s %q is not an http or https URL", name, value)
		}
	}
	if o.CallbackURL != "" {
		if parsed, _ := url.Parse(o.CallbackURL); parsed.Path != "" && parsed.Path != "/" {
			return fmt.Errorf("callback URL %q carries a path; give a scheme and authority", o.CallbackURL)
		}
	}
	return nil
}

// dial connects to the Temporal server named by Temporal's environment
// configuration.
func dial() (client.Client, error) {
	options, err := envconfig.LoadDefaultClientOptions()
	if err != nil {
		return nil, fmt.Errorf("read the Temporal connection from the environment: %w", err)
	}
	options.Logger = temporallog.NewStructuredLogger(slog.New(logr.ToSlogHandler(ctrl.Log.WithName("temporal"))))
	temporal, err := client.Dial(options)
	if err != nil {
		return nil, fmt.Errorf("connect to Temporal (TEMPORAL_ADDRESS names the server): %w", err)
	}
	return temporal, nil
}

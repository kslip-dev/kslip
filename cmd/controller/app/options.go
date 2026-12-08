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
	"errors"
	"flag"
	"fmt"
	"net/url"
	"strconv"
	"time"

	"github.com/kslip-dev/kslip/internal/kagent"
	"github.com/kslip-dev/kslip/internal/telemetry"
	"github.com/kslip-dev/kslip/internal/workflow"
)

// Options configures the controller manager.
type Options struct {
	// MetricsBindAddress is the address the metrics endpoint binds to.
	// "0" disables the endpoint.
	MetricsBindAddress string
	// MetricsSecure serves metrics over HTTPS and requires callers to be
	// authenticated and authorized by the Kubernetes API server.
	MetricsSecure bool
	// MetricsCertDir is a directory holding tls.crt and tls.key for the
	// metrics endpoint. When empty, a self-signed certificate is generated.
	MetricsCertDir string
	// HealthProbeBindAddress is the address the liveness and readiness
	// endpoints bind to.
	HealthProbeBindAddress string
	// LeaderElect makes replicas elect a single active manager.
	LeaderElect bool
	// LeaderElectionNamespace is the namespace holding the election Lease.
	// When empty, the namespace the manager runs in is used.
	LeaderElectionNamespace string
	// EnableHTTP2 allows HTTP/2 on the metrics endpoint.
	EnableHTTP2 bool

	// Kagent locates the kagent control plane and identifies kslip to it.
	Kagent kagent.Config
	// SessionResyncPeriod is how often the Session of each AgentClaim is read
	// again.
	SessionResyncPeriod time.Duration

	// CallbackBindAddress is the listener for kagent task notifications.
	CallbackBindAddress string
	// CallbackURL is the scheme and authority kagent uses for the listener.
	// When empty, task state is read on a timer.
	CallbackURL string
	// CallbackKeysURL locates the signing keys for notifications.
	CallbackKeysURL string
	// CallbackIssuer is the expected issuer of signed notifications.
	CallbackIssuer string
	// Verifiers is a JSON map of registered verifier names to immutable images.
	Verifiers string
	// VerifierPods configures verifier isolation and source delivery.
	VerifierPods workflow.VerifierPodOptions
	// Telemetry configures OpenTelemetry metrics export and Prometheus bridging.
	Telemetry telemetry.Config

	// skipNameValidation lets one process build several managers, which tests
	// do and the binary does not.
	skipNameValidation bool
}

// NewOptions returns Options holding the default value of every setting.
func NewOptions() Options {
	return Options{
		MetricsBindAddress:     "0",
		MetricsSecure:          true,
		HealthProbeBindAddress: ":8081",
		SessionResyncPeriod:    time.Minute,
		CallbackBindAddress:    ":8080",
		VerifierPods: workflow.VerifierPodOptions{
			JobTTLSeconds: new(workflow.DefaultVerifierJobTTLSeconds),
		},
	}
}

// AddFlags registers a flag for every option, using the current field values
// as defaults.
func (o *Options) AddFlags(fs *flag.FlagSet) {
	fs.StringVar(&o.MetricsBindAddress, "metrics-bind-address", o.MetricsBindAddress,
		"The address the metrics endpoint binds to. Use :8443 for HTTPS or :8080 for HTTP. 0 disables the endpoint.")
	fs.BoolVar(&o.MetricsSecure, "metrics-secure", o.MetricsSecure,
		"Serve metrics over HTTPS and require callers to be authenticated and authorized by the Kubernetes API server.")
	fs.StringVar(&o.MetricsCertDir, "metrics-cert-dir", o.MetricsCertDir,
		"Directory holding tls.crt and tls.key for the metrics endpoint. A self-signed certificate is generated when empty.")
	fs.StringVar(&o.HealthProbeBindAddress, "health-probe-bind-address", o.HealthProbeBindAddress,
		"The address the liveness and readiness endpoints bind to.")
	fs.BoolVar(&o.LeaderElect, "leader-elect", o.LeaderElect,
		"Elect a single active manager across replicas.")
	fs.StringVar(&o.LeaderElectionNamespace, "leader-election-namespace", o.LeaderElectionNamespace,
		"Namespace holding the leader election Lease. Defaults to the namespace the manager runs in.")
	fs.BoolVar(&o.EnableHTTP2, "enable-http2", o.EnableHTTP2,
		"Allow HTTP/2 on the metrics endpoint.")
	o.Kagent.AddFlags(fs)
	fs.DurationVar(&o.SessionResyncPeriod, "session-resync-period", o.SessionResyncPeriod,
		"How often the Session of each AgentClaim is read again.")
	fs.StringVar(&o.CallbackBindAddress, "callback-bind-address", o.CallbackBindAddress,
		"The address the receiver of kagent task notifications binds to.")
	fs.StringVar(&o.CallbackURL, "callback-url", o.CallbackURL,
		"The scheme and authority at which kagent reaches the notification receiver.")
	fs.StringVar(&o.CallbackKeysURL, "callback-jwks-url", o.CallbackKeysURL,
		"The URL where kagent publishes the keys it signs notifications with.")
	fs.StringVar(&o.CallbackIssuer, "callback-issuer", o.CallbackIssuer,
		"The issuer a signed notification names. When empty, any issuer is accepted.")
	fs.StringVar(&o.Verifiers, "verifiers", o.Verifiers,
		"JSON map of operator-registered verifier names to images pinned by SHA-256 digest.")
	fs.StringVar(&o.VerifierPods.RuntimeClassName, "verifier-runtime-class", o.VerifierPods.RuntimeClassName,
		"RuntimeClass for verifier Pods.")
	fs.StringVar(&o.VerifierPods.SourceURL, "verifier-source-url", o.VerifierPods.SourceURL,
		"HTTPS origin serving run-bound Git inputs.")
	fs.StringVar(&o.VerifierPods.SourceImage, "verifier-source-image", o.VerifierPods.SourceImage,
		"Digest-pinned source init container.")
	fs.StringVar(&o.VerifierPods.SourceAccount, "verifier-source-account", o.VerifierPods.SourceAccount,
		"ServiceAccount for source delivery.")
	fs.StringVar(&o.VerifierPods.SourceCA, "verifier-source-ca", o.VerifierPods.SourceCA,
		"ConfigMap containing the source service ca.crt.")
	fs.Var(&int32PtrFlag{target: &o.VerifierPods.JobTTLSeconds}, "verifier-job-ttl-seconds",
		"Seconds after a finished verifier Job is eligible for automatic deletion. Must be zero or greater.")
	o.Telemetry.AddFlags(fs)
}

type int32PtrFlag struct {
	target **int32
}

func (f *int32PtrFlag) String() string {
	if f == nil || f.target == nil || *f.target == nil {
		return strconv.FormatInt(int64(workflow.DefaultVerifierJobTTLSeconds), 10)
	}
	return strconv.FormatInt(int64(**f.target), 10)
}

func (f *int32PtrFlag) Set(value string) error {
	parsed, err := strconv.ParseInt(value, 10, 32)
	if err != nil {
		return err
	}
	*f.target = new(int32(parsed))
	return nil
}

func (o Options) validateCallbacks() error {
	if o.CallbackIssuer != "" && o.CallbackKeysURL == "" {
		return errors.New("callback-issuer requires callback-jwks-url")
	}
	if o.CallbackURL != "" {
		base, err := callbackURL(o.CallbackURL)
		if err != nil || (base.Path != "" && base.Path != "/") {
			return errors.New("callback-url requires an HTTP or HTTPS scheme and authority")
		}
		if o.CallbackBindAddress == "" {
			return errors.New("callback-url requires a callback-bind-address")
		}
	}
	if o.CallbackKeysURL != "" {
		if _, err := callbackURL(o.CallbackKeysURL); err != nil {
			return fmt.Errorf("callback-jwks-url requires an HTTP or HTTPS URL: %w", err)
		}
	}
	return nil
}

func callbackURL(value string) (*url.URL, error) {
	parsed, err := url.Parse(value)
	if err != nil || (parsed.Scheme != "http" && parsed.Scheme != "https") || parsed.Hostname() == "" ||
		parsed.User != nil || parsed.RawQuery != "" || parsed.ForceQuery || parsed.Fragment != "" {
		return nil, errors.New("expected an HTTP or HTTPS URL without credentials, query or fragment")
	}
	return parsed, nil
}

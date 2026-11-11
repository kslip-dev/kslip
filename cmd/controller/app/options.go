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

package app

import (
	"flag"
	"time"

	"github.com/tflynn3/slipway/internal/kagent"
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

	// Kagent locates the kagent control plane and identifies Slipway to it.
	Kagent kagent.Config
	// SessionResyncPeriod is how often the Session of each AgentClaim is read
	// again.
	SessionResyncPeriod time.Duration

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
	fs.StringVar(&o.Kagent.APIURL, "kagent-api-url", o.Kagent.APIURL,
		"The kagent API endpoint, as a scheme and authority: http://kagent-controller.kagent.svc.cluster.local:8083. Required.")
	fs.StringVar(&o.Kagent.TokenFile, "kagent-token-file", o.Kagent.TokenFile,
		"File holding the bearer token sent to kagent: a ServiceAccount token issued for the kagent-invocation audience.")
	fs.StringVar(&o.Kagent.UserID, "kagent-user-id", o.Kagent.UserID,
		"Identity sent to a kagent installation that runs without authentication.")
	fs.DurationVar(&o.SessionResyncPeriod, "session-resync-period", o.SessionResyncPeriod,
		"How often the Session of each AgentClaim is read again.")
}

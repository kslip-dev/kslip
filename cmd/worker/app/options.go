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

	"github.com/tflynn3/slipway/internal/kagent"
)

// Options configures the worker. The connection to Temporal is not among
// them: the worker reads it from Temporal's environment configuration, the
// TEMPORAL_ADDRESS and TEMPORAL_NAMESPACE variables and their companions.
type Options struct {
	// Kagent locates the kagent control plane and identifies Slipway to it.
	Kagent kagent.Config

	// CallbackBindAddress is the address the receiver of kagent's notices
	// binds to.
	CallbackBindAddress string
	// CallbackURL is the URL at which kagent reaches the receiver, as a
	// scheme and authority. When it is empty kagent is asked for no notices,
	// and the worker learns that a task settled by reading it on a timer.
	CallbackURL string
	// CallbackKeysURL is where kagent publishes the keys it signs notices
	// with. When it is empty the receiver accepts unsigned notices.
	CallbackKeysURL string
	// CallbackIssuer is the issuer a signed notice names. When it is empty
	// the receiver accepts any.
	CallbackIssuer string

	// HealthProbeBindAddress is the address the liveness and readiness
	// endpoints bind to.
	HealthProbeBindAddress string
}

// NewOptions returns Options holding the default value of every setting.
func NewOptions() Options {
	return Options{
		CallbackBindAddress:    ":8080",
		HealthProbeBindAddress: ":8081",
	}
}

// AddFlags registers a flag for every option, using the current field values
// as defaults.
func (o *Options) AddFlags(fs *flag.FlagSet) {
	o.Kagent.AddFlags(fs)
	fs.StringVar(&o.CallbackBindAddress, "callback-bind-address", o.CallbackBindAddress,
		"The address the receiver of kagent's notices binds to.")
	fs.StringVar(&o.CallbackURL, "callback-url", o.CallbackURL,
		"The URL at which kagent reaches the receiver, as a scheme and authority: http://slipway-worker.slipway-system.svc.cluster.local:8080. "+
			"When empty, kagent is asked for no notices and tasks are read on a timer.")
	fs.StringVar(&o.CallbackKeysURL, "callback-jwks-url", o.CallbackKeysURL,
		"Where kagent publishes the keys it signs notices with: http://kagent-controller.kagent.svc.cluster.local:8083/.well-known/jwks.json. "+
			"When empty, unsigned notices are accepted.")
	fs.StringVar(&o.CallbackIssuer, "callback-issuer", o.CallbackIssuer,
		"The issuer a signed notice names. When empty, any issuer is accepted.")
	fs.StringVar(&o.HealthProbeBindAddress, "health-probe-bind-address", o.HealthProbeBindAddress,
		"The address the liveness and readiness endpoints bind to.")
}

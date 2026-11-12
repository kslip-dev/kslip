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

// Command slipway-worker runs the Slipway worker: the Temporal worker that
// sends work to seats, and the receiver of kagent's notices.
package main

import (
	"flag"
	"os"

	// Load every Kubernetes client auth plugin so the worker can reach any cluster.
	_ "k8s.io/client-go/plugin/pkg/client/auth"

	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"

	"github.com/tflynn3/slipway/cmd/worker/app"
)

func main() {
	opts := app.NewOptions()
	opts.AddFlags(flag.CommandLine)
	zapOpts := zap.Options{}
	zapOpts.BindFlags(flag.CommandLine)
	flag.Parse()

	ctrl.SetLogger(zap.New(zap.UseFlagOptions(&zapOpts)))
	log := ctrl.Log.WithName("setup")

	worker, err := app.New(ctrl.GetConfigOrDie(), opts)
	if err != nil {
		log.Error(err, "Failed to create worker")
		os.Exit(1)
	}

	log.Info("Starting worker")
	if err := worker.Start(ctrl.SetupSignalHandler()); err != nil {
		log.Error(err, "Failed to run worker")
		os.Exit(1)
	}
}

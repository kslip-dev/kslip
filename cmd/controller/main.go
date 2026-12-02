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

// Command kslip-controller runs the kslip controller manager.
package main

import (
	"flag"
	"fmt"
	"os"

	// Load every Kubernetes client auth plugin so the manager can reach any cluster.
	_ "k8s.io/client-go/plugin/pkg/client/auth"

	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"

	"github.com/kslip-dev/kslip/cmd/controller/app"
)

func main() {
	var showVersion bool
	flag.BoolVar(&showVersion, "version", false, "Print version information and exit.")
	opts := app.NewOptions()
	opts.AddFlags(flag.CommandLine)
	zapOpts := zap.Options{}
	zapOpts.BindFlags(flag.CommandLine)
	flag.Parse()

	if showVersion {
		fmt.Println(app.BuildInfo())
		return
	}

	ctrl.SetLogger(zap.New(zap.UseFlagOptions(&zapOpts)))
	log := ctrl.Log.WithName("setup")

	mgr, err := app.NewManager(ctrl.GetConfigOrDie(), opts)
	if err != nil {
		log.Error(err, "Failed to create manager")
		os.Exit(1)
	}

	info := app.BuildInfo()
	log.Info("Starting manager", "version", info.Version, "commit", info.Commit)
	if err := mgr.Start(ctrl.SetupSignalHandler()); err != nil {
		log.Error(err, "Failed to run manager")
		os.Exit(1)
	}
}

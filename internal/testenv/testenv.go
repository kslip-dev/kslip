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

// Package testenv starts what integration tests run against: a Kubernetes API
// server and etcd with the Slipway CRDs and the kagent CRDs installed, and a
// Temporal development server.
package testenv

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"

	"go.temporal.io/sdk/testsuite"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/envtest"
)

const (
	// kagentCRDsEnv names the directory holding the kagent CRDs, which
	// `make test` generates from the kagent version in go.mod.
	kagentCRDsEnv = "KAGENT_CRDS"
	// temporalCLIEnv names the Temporal CLI, which `make test` installs.
	temporalCLIEnv = "TEMPORAL_CLI"
)

// Root returns the root directory of the repository.
func Root() string {
	_, file, _, _ := runtime.Caller(0)
	return filepath.Join(filepath.Dir(file), "..", "..")
}

// Start runs the control plane and returns a client configuration for it and
// a function that stops it.
func Start() (*rest.Config, func() error, error) {
	kagentCRDs := os.Getenv(kagentCRDsEnv)
	if kagentCRDs == "" {
		return nil, nil, errors.New(kagentCRDsEnv + " is not set; run tests through `make test`")
	}
	env := &envtest.Environment{
		CRDDirectoryPaths: []string{
			filepath.Join(Root(), "config", "crd", "bases"),
			kagentCRDs,
		},
		ErrorIfCRDPathMissing: true,
	}
	cfg, err := env.Start()
	if err != nil {
		return nil, nil, fmt.Errorf("start test control plane (run tests through `make test`): %w", err)
	}
	return cfg, env.Stop, nil
}

// StartTemporal runs a Temporal development server, which keeps its state in
// memory, and returns its address and a function that stops it. Workflows
// run in its namespace "default".
func StartTemporal(ctx context.Context) (string, func() error, error) {
	cli := os.Getenv(temporalCLIEnv)
	if cli == "" {
		return "", nil, errors.New(temporalCLIEnv + " is not set; run tests through `make test`")
	}
	server, err := testsuite.StartDevServer(ctx, testsuite.DevServerOptions{
		ExistingPath: cli,
		LogLevel:     "error",
		Stdout:       io.Discard,
		Stderr:       os.Stderr,
	})
	if err != nil {
		return "", nil, fmt.Errorf("start Temporal development server (run tests through `make test`): %w", err)
	}
	return server.FrontendHostPort(), server.Stop, nil
}

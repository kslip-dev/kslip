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

// Package testenv starts the local control plane that integration tests run
// against: a Kubernetes API server and etcd with the Slipway CRDs and the
// kagent CRDs installed.
package testenv

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"

	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/envtest"
)

// kagentCRDsEnv names the directory holding the kagent CRDs, which
// `make test` generates from the kagent version in go.mod.
const kagentCRDsEnv = "KAGENT_CRDS"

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

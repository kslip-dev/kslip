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
	"fmt"
	"runtime"
	"runtime/debug"

	"github.com/prometheus/client_golang/prometheus"
	"sigs.k8s.io/controller-runtime/pkg/metrics"
)

// Build metadata injected at link time via -ldflags.
var (
	Version   = "dev"
	Commit    = "unknown"
	BuildDate = "unknown"
)

// Info describes the controller manager build.
type Info struct {
	Version   string
	Commit    string
	BuildDate string
	GoVersion string
}

// String formats Info as a single line suitable for --version output.
func (i Info) String() string {
	return fmt.Sprintf("kslip-controller %s (commit %s, built %s, %s)", i.Version, i.Commit, i.BuildDate, i.GoVersion)
}

// BuildInfo returns the controller build metadata, falling back to Go's
// embedded VCS settings when link-time values were not supplied.
func BuildInfo() Info {
	info := Info{
		Version:   Version,
		Commit:    Commit,
		BuildDate: BuildDate,
		GoVersion: runtime.Version(),
	}
	if bi, ok := debug.ReadBuildInfo(); ok {
		for _, setting := range bi.Settings {
			switch setting.Key {
			case "vcs.revision":
				if info.Commit == "unknown" && setting.Value != "" {
					info.Commit = setting.Value
				}
			case "vcs.time":
				if info.BuildDate == "unknown" && setting.Value != "" {
					info.BuildDate = setting.Value
				}
			}
		}
	}
	return info
}

var buildInfoMetric = prometheus.NewGaugeVec(prometheus.GaugeOpts{
	Name: "kslip_build_info",
	Help: "Build metadata of the kslip controller manager.",
}, []string{"version", "commit", "go_version"})

func init() {
	info := BuildInfo()
	buildInfoMetric.WithLabelValues(info.Version, info.Commit, info.GoVersion).Set(1)
	metrics.Registry.MustRegister(buildInfoMetric)
}

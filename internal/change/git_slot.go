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

package change

import (
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"sigs.k8s.io/controller-runtime/pkg/metrics"
)

// GitOperation names a controller operation that needs the shared Git slot.
type GitOperation string

const (
	GitChangeMerge      GitOperation = "change_merge"
	GitChangeReadback   GitOperation = "change_readback"
	GitWorkflowLand     GitOperation = "workflow_land"
	GitWorkflowReadback GitOperation = "workflow_readback"
)

var (
	gitSlotAttempts = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "slipway_git_slot_attempts_total",
		Help: "Attempts to acquire the shared Git slot, with acquired or busy results.",
	}, []string{"operation", "result"})
	gitSlotHoldDuration = prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "slipway_git_slot_hold_duration_seconds",
		Help:    "Time each operation holds the shared Git slot.",
		Buckets: []float64{0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60, 120},
	}, []string{"operation"})
)

func init() {
	metrics.Registry.MustRegister(gitSlotAttempts, gitSlotHoldDuration)
}

// TryAcquireGitSlot returns the release function for an acquired slot.
// A busy slot returns nil so the reconciler can keep processing other work.
func TryAcquireGitSlot(slot *sync.Mutex, operation GitOperation) func() {
	if !slot.TryLock() {
		gitSlotAttempts.WithLabelValues(string(operation), "busy").Inc()
		return nil
	}
	acquiredAt := time.Now()
	gitSlotAttempts.WithLabelValues(string(operation), "acquired").Inc()
	return func() {
		held := time.Since(acquiredAt)
		slot.Unlock()
		gitSlotHoldDuration.WithLabelValues(string(operation)).Observe(held.Seconds())
	}
}

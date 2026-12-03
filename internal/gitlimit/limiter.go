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

// Package gitlimit bounds concurrent Git operations across repositories.
package gitlimit

import (
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"sigs.k8s.io/controller-runtime/pkg/metrics"
)

// Operation names a controller operation that uses Git.
type Operation string

const (
	ChangeMerge      Operation = "change_merge"
	ChangeReadback   Operation = "change_readback"
	WorkflowLand     Operation = "workflow_land"
	WorkflowReadback Operation = "workflow_readback"
	ReadBranchTip    Operation = "read_branch_tip"
)

var (
	gitSlotAttempts = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "kslip_git_slot_attempts_total",
		Help: "Attempts to acquire a Git slot, with acquired or busy results.",
	}, []string{"operation", "result"})
	gitSlotHoldDuration = prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "kslip_git_slot_hold_duration_seconds",
		Help:    "Time each operation holds a Git slot.",
		Buckets: []float64{0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60, 120},
	}, []string{"operation"})
)

func init() {
	metrics.Registry.MustRegister(gitSlotAttempts, gitSlotHoldDuration)
}

const maxActiveRepositories = 2

// Limiter allows one Git operation per repository and bounds the number of
// active repositories. A zero Limiter is ready to use.
type Limiter struct {
	mu     sync.Mutex
	active map[string]struct{}
}

// TryAcquire returns a release function or nil if the repository or all
// slots are busy. repository is the canonical repository key.
func (l *Limiter) TryAcquire(repository string, operation Operation) func() {
	l.mu.Lock()
	_, active := l.active[repository]
	if active || len(l.active) >= maxActiveRepositories {
		l.mu.Unlock()
		gitSlotAttempts.WithLabelValues(string(operation), "busy").Inc()
		return nil
	}
	if l.active == nil {
		l.active = make(map[string]struct{}, maxActiveRepositories)
	}
	l.active[repository] = struct{}{}
	l.mu.Unlock()

	acquiredAt := time.Now()
	gitSlotAttempts.WithLabelValues(string(operation), "acquired").Inc()
	var once sync.Once
	return func() {
		once.Do(func() {
			held := time.Since(acquiredAt)
			l.mu.Lock()
			delete(l.active, repository)
			l.mu.Unlock()
			gitSlotHoldDuration.WithLabelValues(string(operation)).Observe(held.Seconds())
		})
	}
}

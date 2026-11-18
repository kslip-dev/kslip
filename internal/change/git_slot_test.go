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
	"context"
	"fmt"
	"net/http"
	"slices"
	"sync"
	"testing"
	"time"

	"sigs.k8s.io/controller-runtime/pkg/metrics"

	"github.com/tflynn3/slipway/internal/gitlimit"
)

func TestGitSlotMetrics(t *testing.T) {
	const operation gitlimit.Operation = "test"
	before := readGitSlotMetrics(t, operation)
	var limiter gitlimit.Limiter
	release := limiter.TryAcquire("example.org/repo", operation)
	if release == nil {
		t.Fatal("free slot was busy")
	}
	if second := limiter.TryAcquire("example.org/repo", operation); second != nil {
		t.Fatal("held slot was acquired")
	}
	release()
	after := readGitSlotMetrics(t, operation)
	if after.acquired-before.acquired != 1 || after.busy-before.busy != 1 || after.holds-before.holds != 1 {
		t.Fatalf("expected one acquired attempt, busy attempt, and hold. Before: %+v. After: %+v", before, after)
	}
}

func TestGitSlotsIsolateASlowRemote(t *testing.T) {
	slow := newGitFixture(t)
	fast := newGitFixture(t)
	slowCandidate := slow.commit("task", slow.initial)
	fastCandidate := fast.commit("task", fast.initial)
	fastInput := fast.input(nil)
	resume, started := make(chan struct{}), make(chan struct{})
	unblock := sync.OnceFunc(func() { close(resume) })
	defer unblock()
	signal := sync.OnceFunc(func() { close(started) })
	slowInput := slow.input(func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			signal()
			select {
			case <-resume:
				next.ServeHTTP(w, r)
			case <-r.Context().Done():
			}
		})
	})
	slowKey, err := RepositoryKey(slowInput.Repository)
	if err != nil {
		t.Fatal(err)
	}
	fastKey, err := RepositoryKey(fastInput.Repository)
	if err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	var limiter gitlimit.Limiter
	merger := GitMerger{CheckLease: acceptLease}
	releaseSlow := limiter.TryAcquire(slowKey, gitlimit.WorkflowLand)
	if releaseSlow == nil {
		t.Fatal("slow repository could not start")
	}
	finished := make(chan error, 1)
	go func() {
		defer releaseSlow()
		result, err := merger.Merge(ctx, slowInput)
		if err == nil && result.Commit != slowCandidate {
			err = fmt.Errorf("slow repository landed %q, want %q", result.Commit, slowCandidate)
		}
		finished <- err
	}()
	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal("slow remote did not receive a request")
	}

	alias, err := RepositoryKey(slowInput.Repository + "/")
	if err != nil {
		t.Fatal(err)
	}
	if release := limiter.TryAcquire(alias, gitlimit.ChangeReadback); release != nil {
		release()
		t.Fatal("same repository acquired a second slot")
	}
	releaseFast := limiter.TryAcquire(fastKey, gitlimit.ChangeMerge)
	if releaseFast == nil {
		t.Fatal("slow repository blocked the fast remote")
	}
	defer releaseFast()
	if release := limiter.TryAcquire("example.org/third", gitlimit.WorkflowLand); release != nil {
		release()
		t.Fatal("a third repository exceeded the global cap")
	}
	result, err := merger.Merge(ctx, fastInput)
	if err != nil || result.Commit != fastCandidate {
		t.Fatalf("fast repository result while the slow remote was blocked: %+v, %v", result, err)
	}
	unblock()
	select {
	case err := <-finished:
		if err != nil {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal("slow repository did not finish")
	}
}

type gitSlotCounts struct {
	acquired, busy float64
	holds          uint64
}

func readGitSlotMetrics(t *testing.T, operation gitlimit.Operation) gitSlotCounts {
	t.Helper()
	families, err := metrics.Registry.Gather()
	if err != nil {
		t.Fatal(err)
	}
	var counts gitSlotCounts
	for _, family := range families {
		for _, metric := range family.GetMetric() {
			var kind, result string
			for _, label := range metric.GetLabel() {
				switch label.GetName() {
				case "operation":
					kind = label.GetValue()
				case "result":
					result = label.GetValue()
				}
			}
			if kind != string(operation) {
				continue
			}
			switch family.GetName() {
			case "slipway_git_slot_attempts_total":
				switch result {
				case "busy":
					counts.busy = metric.GetCounter().GetValue()
				case "acquired":
					counts.acquired = metric.GetCounter().GetValue()
				}
			case "slipway_git_slot_hold_duration_seconds":
				counts.holds = metric.GetHistogram().GetSampleCount()
			}
		}
	}
	return counts
}

// BenchmarkGitSlot measures slot wait with real merges on independent repositories.
// The benchmark retries quickly so repeated runs fit in a development session.
func BenchmarkGitSlot(b *testing.B) {
	const (
		repositories  = 4
		steadySpacing = 150 * time.Millisecond
		retryInterval = 10 * time.Millisecond
	)
	for _, workload := range []struct {
		name    string
		spacing time.Duration
	}{
		{name: "Steady", spacing: steadySpacing},
		{name: "Burst"},
	} {
		b.Run(workload.name, func(b *testing.B) {
			fixtures := make([]*gitFixture, repositories)
			inputs := make([]MergeInput, repositories)
			for i := range fixtures {
				fixture := newGitFixture(b)
				input := fixture.input(nil)
				input.Commit = fixture.commit(input.TaskBranch, fixture.initial)
				fixtures[i], inputs[i] = fixture, input
			}

			var limiter gitlimit.Limiter
			var waits []time.Duration
			var busyAttempts int
			merger := &GitMerger{CheckLease: acceptLease}
			results := make(chan gitSlotSample, repositories)
			for b.Loop() {
				b.StopTimer()
				for _, fixture := range fixtures {
					fixture.git(fixture.bare, "update-ref", "refs/heads/main", fixture.initial)
				}
				b.StartTimer()

				start := time.Now()
				for i, input := range inputs {
					key, err := RepositoryKey(input.Repository)
					if err != nil {
						b.Fatal(err)
					}
					arrival := start.Add(time.Duration(i) * workload.spacing)
					go func() {
						time.Sleep(time.Until(arrival))
						var sample gitSlotSample
						release := limiter.TryAcquire(key, gitlimit.ChangeMerge)
						for release == nil {
							sample.busy++
							time.Sleep(retryInterval)
							release = limiter.TryAcquire(key, gitlimit.ChangeMerge)
						}
						sample.wait = time.Since(arrival)
						result, err := merger.Merge(b.Context(), input)
						release()
						sample.err = err
						if err == nil && (result.Commit != input.Commit || !result.PushStarted) {
							sample.err = fmt.Errorf("expected a push of %s, got %+v", input.Commit, result)
						}
						results <- sample
					}()
				}
				for range inputs {
					sample := <-results
					if sample.err != nil {
						b.Error(sample.err)
					}
					waits = append(waits, sample.wait)
					busyAttempts += sample.busy
				}
				if b.Failed() {
					b.FailNow()
				}
			}
			slices.Sort(waits)
			p95 := waits[(len(waits)*95+99)/100-1]
			b.ReportMetric(float64(p95)/float64(time.Millisecond), "p95-wait-ms/merge")
			b.ReportMetric(float64(busyAttempts)/float64(len(waits)), "busy-attempts/merge")
		})
	}
}

type gitSlotSample struct {
	wait time.Duration
	busy int
	err  error
}

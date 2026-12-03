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

package gitlimit

import (
	"sync"
	"testing"
)

func TestLimiterPerRepositoryAndGlobalCap(t *testing.T) {
	var l Limiter

	r1 := l.TryAcquire("github.com/acme/repo-1", ChangeMerge)
	if r1 == nil {
		t.Fatal("expected first repository slot")
	}
	if l.TryAcquire("github.com/acme/repo-1", ChangeReadback) != nil {
		t.Fatal("expected duplicate acquisition for same repository to be busy")
	}

	r2 := l.TryAcquire("github.com/acme/repo-2", WorkflowLand)
	if r2 == nil {
		t.Fatal("expected second repository slot")
	}
	if l.TryAcquire("github.com/acme/repo-3", ReadBranchTip) != nil {
		t.Fatal("expected third repository acquisition to be busy at global cap")
	}

	r1()
	r3 := l.TryAcquire("github.com/acme/repo-3", ReadBranchTip)
	if r3 == nil {
		t.Fatal("expected slot after releasing repo-1")
	}
	r2()
	r3()
}

func TestLimiterReleaseIsIdempotent(t *testing.T) {
	var l Limiter

	first := l.TryAcquire("github.com/acme/repo", WorkflowLand)
	if first == nil {
		t.Fatal("expected first acquisition")
	}
	first()

	second := l.TryAcquire("github.com/acme/repo", WorkflowLand)
	if second == nil {
		t.Fatal("expected second acquisition")
	}
	// A stale double-release from the first holder must not evict the second holder.
	first()
	if l.TryAcquire("github.com/acme/repo", WorkflowReadback) != nil {
		t.Fatal("double-release evicted an active holder")
	}
	second()
	third := l.TryAcquire("github.com/acme/repo", WorkflowLand)
	if third == nil {
		t.Fatal("expected slot after second holder released")
	}
	third()
}

func TestLimiterConcurrentAccess(t *testing.T) {
	var l Limiter
	var wg sync.WaitGroup
	repos := []string{"repo-a", "repo-b", "repo-c", "repo-d"}
	for _, repo := range repos {
		for range 8 {
			wg.Add(1)
			go func(r string) {
				defer wg.Done()
				for range 50 {
					if rel := l.TryAcquire(r, ChangeMerge); rel != nil {
						rel()
						rel()
					}
				}
			}(repo)
		}
	}
	wg.Wait()
}

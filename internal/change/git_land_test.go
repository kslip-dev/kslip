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
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	. "github.com/onsi/gomega"

	v1 "github.com/tflynn3/slipway/api/v1alpha1"
)

func TestGitLandChecksRawPathsAndBothEndsOfRename(t *testing.T) {
	g := NewWithT(t)
	f := newGitFixture(t)
	f.git(f.bare, "config", "uploadpack.allowFilter", "true")
	in := f.input(nil)
	oldPath := "old λ"
	newPath := " 新\tline\nbreak"
	g.Expect(os.WriteFile(filepath.Join(f.work, oldPath), []byte("content\n"), 0600)).To(Succeed())
	f.git(f.work, "add", "--", oldPath)
	f.git(f.work, "commit", "-m", "Add file")
	f.git(f.work, "push", f.bare, "HEAD:refs/heads/main")
	first := f.base()
	f.git(f.work, "switch", "--create", "task")
	f.git(f.work, "mv", "--", oldPath, newPath)
	f.git(f.work, "commit", "-m", "Rename file")
	f.git(f.work, "push", f.bare, "HEAD:refs/heads/task")
	in.Commit = f.git(f.work, "rev-parse", "HEAD")

	a := GitMerger{CheckLease: acceptLease}
	for _, covered := range []string{oldPath, newPath} {
		result, err := a.Land(t.Context(), in, []v1.PathPattern{v1.PathPattern(covered)})
		g.Expect(err).To(MatchError(ErrOutsideLease))
		g.Expect(result.PushStarted).To(BeFalse())
		g.Expect(f.base()).To(Equal(first))
	}
	result, err := a.Land(t.Context(), in, []v1.PathPattern{v1.PathPattern(oldPath), v1.PathPattern(newPath)})
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(result).To(Equal(MergeResult{Commit: in.Commit, PushStarted: true}))
	g.Expect(f.base()).To(Equal(in.Commit))
}

func TestGitLandAllowsATargetThatIsAlreadyAnAncestor(t *testing.T) {
	g := NewWithT(t)
	f := newGitFixture(t)
	in := f.input(nil)
	middle := f.commit("middle", f.initial)
	in.Commit = f.commit("task", middle)
	f.git(f.bare, "update-ref", "refs/heads/main", middle)

	a := GitMerger{CheckLease: acceptLease}
	result, err := a.Land(t.Context(), in, []v1.PathPattern{"unmodified/**"})
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(result).To(Equal(MergeResult{Commit: in.Commit, PushStarted: true}))
	g.Expect(f.base()).To(Equal(in.Commit))

	result, err = a.Land(t.Context(), in, []v1.PathPattern{"unmodified/**"})
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(result).To(Equal(MergeResult{Commit: in.Commit, AlreadyLanded: true}))
}

func TestGitLandRejectsDivergenceAndChangedCandidate(t *testing.T) {
	g := NewWithT(t)
	f := newGitFixture(t)
	in := f.input(nil)
	in.Commit = f.commit("task", f.initial)
	advance := f.commit("advance", f.initial)
	f.git(f.bare, "update-ref", "refs/heads/main", advance)
	a := GitMerger{CheckLease: acceptLease}

	result, err := a.Land(t.Context(), in, []v1.PathPattern{"**"})
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(result).To(Equal(MergeResult{BaseCommit: advance, Moved: true}))

	f.git(f.bare, "update-ref", "refs/heads/task", advance)
	result, err = a.Land(t.Context(), in, []v1.PathPattern{"**"})
	g.Expect(err).To(MatchError(ErrCandidateChanged))
	g.Expect(result.PushStarted).To(BeFalse())
	g.Expect(f.base()).To(Equal(advance))
}

func TestGitLandComparesTheExactTargetTip(t *testing.T) {
	g := NewWithT(t)
	f := newGitFixture(t)
	in := f.input(nil)
	middle := f.commit("middle", f.initial)
	in.Commit = f.commit("task", middle)
	a := GitMerger{CheckLease: func(context.Context, LeaseKey) error {
		f.git(f.bare, "update-ref", "refs/heads/main", middle)
		return nil
	}}

	result, err := a.Land(t.Context(), in, []v1.PathPattern{"**"})
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(result).To(Equal(MergeResult{BaseCommit: middle, Moved: true, PushStarted: true}))
	g.Expect(f.base()).To(Equal(middle))
}

func TestGitLandReportsMissingTarget(t *testing.T) {
	g := NewWithT(t)
	f := newGitFixture(t)
	in := f.input(nil)
	in.Commit = f.commit("task", f.initial)
	f.git(f.bare, "update-ref", "-d", "refs/heads/main")
	a := GitMerger{CheckLease: func(context.Context, LeaseKey) error {
		t.Fatal("missing target should stop landing before push")
		return nil
	}}
	result, err := a.Land(t.Context(), in, []v1.PathPattern{"**"})
	g.Expect(err).To(MatchError(ErrTargetMissing))
	g.Expect(result.PushStarted).To(BeFalse())
}

func TestGitLandResolvesLostResponseByExactCommit(t *testing.T) {
	g := NewWithT(t)
	f := newGitFixture(t)
	in := f.input(func(backend http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/git-receive-pack") {
				backend.ServeHTTP(httptest.NewRecorder(), r)
				http.Error(w, "response lost", http.StatusBadGateway)
				return
			}
			backend.ServeHTTP(w, r)
		})
	})
	in.Commit = f.commit("task", f.initial)
	var recorded string
	a := GitMerger{
		CheckLease: func(context.Context, LeaseKey) error {
			g.Expect(recorded).To(Equal(in.Commit))
			return nil
		},
		PrepareLandPush: func(_ context.Context, target, commit string, _ time.Time) error {
			g.Expect(target).To(Equal(f.initial))
			recorded = commit
			return nil
		},
	}
	result, err := a.Land(t.Context(), in, []v1.PathPattern{"**"})
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(result).To(Equal(MergeResult{Commit: in.Commit, PushStarted: true}))
	f.git(f.bare, "update-ref", "-d", "refs/heads/task")
	in.TaskBranch = ""
	target, landed, err := a.ReadLanding(t.Context(), in)
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(target).To(Equal(in.Commit))
	g.Expect(landed).To(BeTrue())
	f.git(f.bare, "update-ref", "-d", "refs/heads/main")
	target, landed, err = a.ReadLanding(t.Context(), in)
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(target).To(BeEmpty())
	g.Expect(landed).To(BeFalse())
}

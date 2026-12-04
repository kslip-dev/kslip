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

package change

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	. "github.com/onsi/gomega"

	v1 "github.com/kslip-dev/kslip/api/v1alpha1"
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

func TestGitLandDisjointAutoRebaseAndOverlapRejection(t *testing.T) {
	g := NewWithT(t)
	f := newGitFixture(t)
	f.git(f.bare, "config", "uploadpack.allowFilter", "true")

	// Seed base commit with go.mod, pkg/a/a.go, and docs/readme.md.
	g.Expect(os.MkdirAll(filepath.Join(f.work, "pkg/a"), 0750)).To(Succeed())
	g.Expect(os.MkdirAll(filepath.Join(f.work, "docs"), 0750)).To(Succeed())
	g.Expect(os.WriteFile(filepath.Join(f.work, "go.mod"), []byte("module example.com/app\n"), 0600)).To(Succeed())
	g.Expect(os.WriteFile(filepath.Join(f.work, "pkg/a/a.go"), []byte("package a\n"), 0600)).To(Succeed())
	g.Expect(os.WriteFile(filepath.Join(f.work, "docs/readme.md"), []byte("initial\n"), 0600)).To(Succeed())
	f.git(f.work, "add", "-A")
	f.git(f.work, "commit", "-m", "Seed base")
	f.git(f.work, "push", f.bare, "HEAD:refs/heads/main")
	baseSHA := f.base()

	// Candidate branch builds on baseSHA modifying ONLY pkg/a/feature.go.
	f.git(f.work, "switch", "--create", "task", baseSHA)
	g.Expect(os.WriteFile(filepath.Join(f.work, "pkg/a/feature.go"), []byte("package a\nfunc F() int { return 42 }\n"), 0600)).To(Succeed())
	f.git(f.work, "add", "pkg/a/feature.go")
	f.git(f.work, "commit", "-m", "Add feature F")
	f.git(f.work, "push", f.bare, "HEAD:refs/heads/task")
	candSHA := f.git(f.work, "rev-parse", "HEAD")

	// Sibling advances main on a strictly disjoint path (docs/readme.md).
	f.git(f.work, "switch", "main")
	g.Expect(os.WriteFile(filepath.Join(f.work, "docs/readme.md"), []byte("updated by sibling\n"), 0600)).To(Succeed())
	f.git(f.work, "add", "docs/readme.md")
	f.git(f.work, "commit", "-m", "Sibling doc update")
	f.git(f.work, "push", f.bare, "HEAD:refs/heads/main")
	disjointTip := f.base()

	a := GitMerger{CheckLease: acceptLease}
	writes := []v1.PathPattern{"pkg/a/**"}
	protected := []v1.PathPattern{"go.mod", "pkg/a/**"}

	// Default (AllowDisjointRebase=false) rejects target drift.
	in := f.input(nil)
	in.ExpectedBase = baseSHA
	in.Commit = candSHA
	in.ProtectedPaths = protected
	result, err := a.Land(t.Context(), in, writes)
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(result.Moved).To(BeTrue())
	g.Expect(result.BaseCommit).To(Equal(disjointTip))

	// With AllowDisjointRebase=true, disjoint sibling commit is preserved and candidate replays cleanly onto main.
	in.AllowDisjointRebase = true
	result, err = a.Land(t.Context(), in, writes)
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(result.Moved).To(BeFalse())
	g.Expect(result.PushStarted).To(BeTrue())
	g.Expect(result.Commit).NotTo(Equal(candSHA))
	g.Expect(f.base()).To(Equal(result.Commit))
	g.Expect(f.git(f.bare, "show", result.Commit+":docs/readme.md")).To(Equal("updated by sibling"))
	g.Expect(f.git(f.bare, "show", result.Commit+":pkg/a/feature.go")).To(ContainSubstring("return 42"))
	g.Expect(f.git(f.bare, "show", "-s", "--format=%s", result.Commit)).To(Equal("Add feature F"))

	// When main drifts on a declared read path (go.mod), disjoint rebase MUST refuse and return Moved=true.
	f.git(f.work, "switch", "--force-create", "overlap-main", baseSHA)
	g.Expect(os.WriteFile(filepath.Join(f.work, "go.mod"), []byte("module example.com/app\ngo 1.27\n"), 0600)).To(Succeed())
	f.git(f.work, "add", "go.mod")
	f.git(f.work, "commit", "-m", "Update go.mod")
	overlapTip := f.git(f.work, "rev-parse", "HEAD")
	f.git(f.work, "push", "--force", f.bare, "HEAD:refs/heads/main")

	result, err = a.Land(t.Context(), in, writes)
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(result.Moved).To(BeTrue())
	g.Expect(result.BaseCommit).To(Equal(overlapTip))
	g.Expect(result.ConflictingPaths).To(Equal([]string{"go.mod"}))
	g.Expect(result.ConflictingPathsTruncated).To(BeFalse())
	g.Expect(f.base()).To(Equal(overlapTip))
}

func TestGitLandOutsideLeaseCollectsAllUnleasedPathsAndBoundsAt64(t *testing.T) {
	g := NewWithT(t)
	f := newGitFixture(t)
	in := f.input(nil)

	// Candidate modifies 1 leased path and 3 unleased paths in one commit.
	f.git(f.work, "switch", "--create", "task", f.initial)
	g.Expect(os.MkdirAll(filepath.Join(f.work, "pkg/ok"), 0750)).To(Succeed())
	g.Expect(os.MkdirAll(filepath.Join(f.work, "api"), 0750)).To(Succeed())
	g.Expect(os.WriteFile(filepath.Join(f.work, "pkg/ok/f.go"), []byte("package ok\n"), 0600)).To(Succeed())
	g.Expect(os.WriteFile(filepath.Join(f.work, "api/a.go"), []byte("package api\n"), 0600)).To(Succeed())
	g.Expect(os.WriteFile(filepath.Join(f.work, "api/b.go"), []byte("package api\n"), 0600)).To(Succeed())
	g.Expect(os.WriteFile(filepath.Join(f.work, "go.sum"), []byte("sum\n"), 0600)).To(Succeed())
	f.git(f.work, "add", "-A")
	f.git(f.work, "commit", "-m", "Touch leased and unleased paths")
	f.git(f.work, "push", f.bare, "HEAD:refs/heads/task")
	in.Commit = f.git(f.work, "rev-parse", "HEAD")

	a := GitMerger{CheckLease: acceptLease}
	_, err := a.Land(t.Context(), in, []v1.PathPattern{"pkg/ok/**"})
	g.Expect(err).To(MatchError(ErrOutsideLease))
	outErr, ok := errors.AsType[*OutsideLeaseError](err)
	g.Expect(ok).To(BeTrue())
	g.Expect(outErr.Truncated).To(BeFalse())
	g.Expect(outErr.Paths).To(Equal([]string{"api/a.go", "api/b.go", "go.sum"}))
	g.Expect(err.Error()).To(ContainSubstring("(3)"))

	// Exceeding maxReportedPaths (64) truncates cleanly to 64 entries and sets Truncated=true.
	g.Expect(os.MkdirAll(filepath.Join(f.work, "extra"), 0750)).To(Succeed())
	for i := range maxReportedPaths + 6 {
		name := filepath.Join(f.work, "extra", fmt.Sprintf("file-%03d.txt", i))
		g.Expect(os.WriteFile(name, []byte("x\n"), 0600)).To(Succeed())
	}
	f.git(f.work, "add", "-A")
	f.git(f.work, "commit", "-m", "Touch more than 64 unleased paths")
	f.git(f.work, "push", "--force", f.bare, "HEAD:refs/heads/task")
	in.Commit = f.git(f.work, "rev-parse", "HEAD")

	_, err = a.Land(t.Context(), in, []v1.PathPattern{"pkg/ok/**"})
	g.Expect(err).To(MatchError(ErrOutsideLease))
	outErr, ok = errors.AsType[*OutsideLeaseError](err)
	g.Expect(ok).To(BeTrue())
	g.Expect(outErr.Paths).To(HaveLen(maxReportedPaths))
	g.Expect(outErr.Truncated).To(BeTrue())
	g.Expect(err.Error()).To(ContainSubstring("64+"))
}

func TestGitLandExpectedBaseIdempotencyAndEdgeCases(t *testing.T) {
	g := NewWithT(t)
	f := newGitFixture(t)
	f.git(f.bare, "config", "uploadpack.allowFilter", "true")

	baseSHA := f.initial
	candSHA := f.commit("task", baseSHA)
	a := GitMerger{CheckLease: acceptLease}
	writes := []v1.PathPattern{"**"}

	// Invalid ExpectedBase is rejected before invoking Git.
	bad := f.input(nil)
	bad.ExpectedBase = "--flag-injection"
	bad.Commit = candSHA
	_, err := a.Land(t.Context(), bad, writes)
	g.Expect(err).To(HaveOccurred())
	g.Expect(err.Error()).To(ContainSubstring("full SHA"))

	// First land succeeds; repeating with the original ExpectedBase reports AlreadyLanded.
	in := f.input(nil)
	in.ExpectedBase = baseSHA
	in.Commit = candSHA
	first, err := a.Land(t.Context(), in, writes)
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(first.Commit).To(Equal(candSHA))
	g.Expect(first.AlreadyLanded).To(BeFalse())

	repeat, err := a.Land(t.Context(), in, writes)
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(repeat.Moved).To(BeFalse())
	g.Expect(repeat.AlreadyLanded).To(BeTrue())
	g.Expect(repeat.Commit).To(Equal(candSHA))

	// Unreachable ExpectedBase with AllowDisjointRebase returns Moved=true rather than exit 128 error.
	f.git(f.work, "switch", "--force-create", "task2", candSHA)
	g.Expect(os.WriteFile(filepath.Join(f.work, "next.txt"), []byte("next\n"), 0600)).To(Succeed())
	f.git(f.work, "add", "next.txt")
	f.git(f.work, "commit", "-m", "Next commit")
	f.git(f.work, "push", f.bare, "HEAD:refs/heads/task2")
	cand2 := f.git(f.work, "rev-parse", "HEAD")

	missing := f.input(nil)
	missing.TaskBranch = "task2"
	missing.Commit = cand2
	missing.ExpectedBase = strings.Repeat("f", 40)
	missing.AllowDisjointRebase = true
	res, err := a.Land(t.Context(), missing, writes)
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(res.Moved).To(BeTrue())

	// Suffix-colliding tag must not confuse ReadBranchTipWithAuth.
	f.git(f.bare, "update-ref", "refs/tags/refs/heads/main", baseSHA)
	tip, err := ReadBranchTipWithAuth(t.Context(), in.Repository, "main", "")
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(tip).To(Equal(candSHA))
}

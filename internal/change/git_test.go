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
	"errors"
	"net/http"
	"net/http/cgi"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	. "github.com/onsi/gomega"

	v1 "github.com/tflynn3/slipway/api/v1alpha1"
)

func TestRepositoryKey(t *testing.T) {
	g := NewWithT(t)
	for repository, want := range map[string]string{
		"https://Git.Example.org.:8443/Team/Project.git/": "git.example.org:8443/Team/Project",
		"https://Git.Example.org.:443/Team/Project.git/":  "git.example.org/Team/Project",
		"http://git.example.org:80/Team/Project":          "git.example.org/Team/Project",
		"https://GitHub.COM/Team/Project.GIT/":            "github.com/team/project",
		"https://github.com/team/project":                 "github.com/team/project",
	} {
		key, err := RepositoryKey(repository)
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(key).To(Equal(want))
	}
	for _, bad := range []string{
		"git@example.org:team/project.git",
		"https://user:secret@git.example.org/team/project.git",
		"https://git.example.org/team/../project",
		"https://git.example.org/team%2fproject",
		"https://git.example.org/team/project?token=secret",
		"https://git.example.org/team/project#main",
		"https://git.example.org",
		"https://git.example.org:0/team/project",
		"https://git.example.org:65536/team/project",
		"https://[git.example.org:8443]/team/project",
	} {
		_, err := RepositoryKey(bad)
		g.Expect(err).To(HaveOccurred())
		g.Expect(err.Error()).NotTo(ContainSubstring("secret"))
	}

}

func TestValidateBranch(t *testing.T) {
	g := NewWithT(t)
	for _, branch := range []string{"main", "team/release-1.2", "slipway/work-7"} {
		g.Expect(ValidateBranch(branch)).To(Succeed())
	}
	for _, branch := range []string{"", "HEAD", "--force", "main:other", "bad/../main", "main~1", "a.lock", "a//b", "@{-1}"} {
		g.Expect(ValidateBranch(branch)).To(HaveOccurred())
	}
}

func TestGitMergeFastForwardsAndCanBeRetried(t *testing.T) {
	g := NewWithT(t)
	f := newGitFixture(t)
	in := f.input(nil)
	head := f.commit("task", f.initial)
	a := GitMerger{CheckLease: acceptLease}

	result, err := a.Merge(t.Context(), in)
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(result).To(Equal(MergeResult{Commit: head, PushStarted: true}))
	g.Expect(f.base()).To(Equal(head))

	// A later merge may advance the base again before the merge retries.
	f.commit("later", head)
	later := f.git(f.bare, "rev-parse", "refs/heads/later")
	f.git(f.bare, "update-ref", "refs/heads/main", later)
	a.CheckLease = func(context.Context, LeaseKey) error { return errors.New("lease expired") }
	result, err = a.Merge(t.Context(), in)
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(result).To(Equal(MergeResult{Commit: head}))
	g.Expect(f.base()).To(Equal(later))
}

func TestGitMergeRejectsPathsOutsideDeclaredWrites(t *testing.T) {
	g := NewWithT(t)
	f := newGitFixture(t)
	f.git(f.work, "switch", "--create", "task", f.initial)
	g.Expect(os.MkdirAll(filepath.Join(f.work, "internal", "billing"), 0o755)).To(Succeed())
	g.Expect(os.WriteFile(filepath.Join(f.work, "internal", "billing", "invoice.go"), []byte("package billing\n"), 0o600)).To(Succeed())
	f.git(f.work, "add", "internal/billing/invoice.go")
	f.git(f.work, "commit", "-m", "outside lease")
	f.git(f.work, "push", f.bare, "HEAD:refs/heads/task")

	in := f.input(nil)
	in.Writes = []v1.PathPattern{"internal/cart/**"}
	a := GitMerger{CheckLease: acceptLease}

	_, err := a.Merge(t.Context(), in)
	g.Expect(err).To(MatchError(ErrOutsideLease))
	g.Expect(f.base()).To(Equal(f.initial))
}

func TestGitMergeRequestsRebaseForDivergedBranches(t *testing.T) {
	g := NewWithT(t)
	f := newGitFixture(t)
	in := f.input(nil)
	f.commit("task", f.initial)
	later := f.commit("later", f.initial)
	f.git(f.bare, "update-ref", "refs/heads/main", later)
	a := GitMerger{CheckLease: acceptLease}

	result, err := a.Merge(t.Context(), in)
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(result).To(Equal(MergeResult{BaseCommit: later, Moved: true}))
	g.Expect(f.base()).To(Equal(later))
}

func TestGitMergeChecksExpectedBaseAtPush(t *testing.T) {
	g := NewWithT(t)
	f := newGitFixture(t)
	in := f.input(nil)
	newBase := f.commit("middle", f.initial)
	f.git(f.bare, "update-ref", "refs/heads/main", newBase)
	f.commit("task", newBase)
	a := GitMerger{CheckLease: func(context.Context, LeaseKey) error {
		// Rewind after the worker has fetched the base. A push that checks
		// only for fast-forward ancestry could still accept this update.
		f.git(f.bare, "update-ref", "refs/heads/main", f.initial)
		return nil
	}}

	result, err := a.Merge(t.Context(), in)
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(result).To(Equal(MergeResult{BaseCommit: f.initial, Moved: true, PushStarted: true}))
	g.Expect(f.base()).To(Equal(f.initial))
}

func TestGitMergeRecognizesPushWithLostResponse(t *testing.T) {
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
	head := f.commit("task", f.initial)
	a := GitMerger{CheckLease: acceptLease}

	result, err := a.Merge(t.Context(), in)
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(result).To(Equal(MergeResult{Commit: head, PushStarted: true}))
	g.Expect(f.base()).To(Equal(head))
}

func TestGitMergeChecksALostPushResponseAfterCancellation(t *testing.T) {
	g := NewWithT(t)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	f := newGitFixture(t)
	in := f.input(func(backend http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/git-receive-pack") {
				backend.ServeHTTP(httptest.NewRecorder(), r)
				cancel()
				http.Error(w, "response lost", http.StatusBadGateway)
				return
			}
			backend.ServeHTTP(w, r)
		})
	})
	head := f.commit("task", f.initial)
	a := GitMerger{CheckLease: acceptLease}

	result, err := a.Merge(ctx, in)
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(result).To(Equal(MergeResult{Commit: head, PushStarted: true}))
	g.Expect(f.base()).To(Equal(head))
}

func TestGitMergeChecksLeaseBeforePublishing(t *testing.T) {
	g := NewWithT(t)
	f := newGitFixture(t)
	in := f.input(nil)
	f.commit("task", f.initial)
	lost := errors.New("lease expired")
	a := GitMerger{CheckLease: func(context.Context, LeaseKey) error { return lost }}

	result, err := a.Merge(t.Context(), in)
	g.Expect(err).To(MatchError(lost))
	g.Expect(result.PushStarted).To(BeFalse())
	g.Expect(f.base()).To(Equal(f.initial))
}

func TestGitMergeDoesNotPushWhenCanceledDuringLeaseCheck(t *testing.T) {
	g := NewWithT(t)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	f := newGitFixture(t)
	in := f.input(nil)
	f.commit("task", f.initial)
	a := GitMerger{CheckLease: func(context.Context, LeaseKey) error {
		cancel()
		return nil
	}}

	result, err := a.Merge(ctx, in)
	g.Expect(errors.Is(err, context.Canceled)).To(BeTrue())
	g.Expect(result.PushStarted).To(BeFalse())
	g.Expect(f.base()).To(Equal(f.initial))
}

func TestGitMergeFetchesWithoutHistoricalBlobs(t *testing.T) {
	g := NewWithT(t)
	f := newGitFixture(t)
	f.git(f.bare, "config", "uploadpack.allowFilter", "true")
	in := f.input(nil)
	f.git(f.work, "switch", "--create", "task")
	g.Expect(os.WriteFile(filepath.Join(f.work, "result.txt"), []byte("changed\n"), 0600)).To(Succeed())
	f.git(f.work, "add", "result.txt")
	f.git(f.work, "commit", "-m", "Add result")
	f.git(f.work, "push", f.bare, "HEAD:refs/heads/task")
	head := f.git(f.work, "rev-parse", "HEAD")
	blob := f.git(f.work, "rev-parse", "HEAD:result.txt")
	merger := GitMerger{CheckLease: acceptLease}

	scratch := gitRepository{dir: t.TempDir(), repository: in.Repository}
	g.Expect(scratch.initialize(t.Context(), in.Repository)).To(Succeed())
	g.Expect(scratch.fetch(t.Context(), "+refs/heads/task:"+taskRef)).To(Succeed())
	objects, err := scratch.run(t.Context(), "rev-list", "--objects", "--missing=print", taskRef)
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(objects).To(ContainSubstring("?" + blob))
	result, err := merger.Merge(t.Context(), in)
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(result).To(Equal(MergeResult{Commit: head, PushStarted: true}))
	g.Expect(f.git(f.bare, "show", "main:result.txt")).To(Equal("changed"))

	// Readback can find a landed commit after the base has advanced.
	in.Commit = f.initial
	landed, err := merger.Landed(t.Context(), in)
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(landed).To(BeTrue())

	// A commit absent from the fetched base resolves without an error.
	in.Commit = strings.Repeat("b", 40)
	landed, err = merger.Landed(t.Context(), in)
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(landed).To(BeFalse())
}

func TestGitMergeReportsAttemptForUnconfirmedPush(t *testing.T) {
	g := NewWithT(t)
	f := newGitFixture(t)
	var blockReadback atomic.Bool
	in := f.input(func(backend http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if blockReadback.Load() || strings.HasSuffix(r.URL.Path, "/git-receive-pack") {
				blockReadback.Store(true)
				http.Error(w, "connection lost", http.StatusBadGateway)
				return
			}
			backend.ServeHTTP(w, r)
		})
	})
	head := f.commit("task", f.initial)
	merger := GitMerger{
		CheckLease: acceptLease,
		PreparePush: func(_ context.Context, commit string, deadline time.Time) error {
			g.Expect(commit).To(Equal(head))
			g.Expect(time.Until(deadline)).To(BeNumerically("<=", pushTimeout))
			return nil
		},
	}
	result, err := merger.Merge(t.Context(), in)
	g.Expect(err).To(MatchError(ContainSubstring("recheck base branch")))
	g.Expect(result.PushStarted).To(BeTrue())
	g.Expect(f.base()).To(Equal(f.initial))
}

func acceptLease(context.Context, LeaseKey) error { return nil }

type gitFixture struct {
	t       testing.TB
	root    string
	work    string
	bare    string
	initial string
}

func newGitFixture(t testing.TB) *gitFixture {
	t.Helper()
	root := t.TempDir()
	f := &gitFixture{t: t, root: root, work: filepath.Join(root, "work"), bare: filepath.Join(root, "repo.git")}
	f.git(root, "init", "--initial-branch=main", f.work)
	f.git(root, "init", "--bare", "--initial-branch=main", f.bare)
	f.git(f.work, "config", "user.name", "Slipway Test")
	f.git(f.work, "config", "user.email", "slipway@example.com")
	f.git(f.bare, "config", "http.receivepack", "true")
	f.git(f.work, "commit", "--allow-empty", "-m", "Initial commit")
	f.git(f.work, "push", f.bare, "HEAD:refs/heads/main")
	f.initial = f.base()
	return f
}

func (f *gitFixture) git(dir string, args ...string) string {
	f.t.Helper()
	cmd := exec.CommandContext(f.t.Context(), "git", args...)
	cmd.Dir = dir
	output, err := cmd.CombinedOutput()
	if err != nil {
		f.t.Fatalf("git %v: %v\n%s", args, err, output)
	}
	return strings.TrimSpace(string(output))
}

func (f *gitFixture) base() string { return f.git(f.bare, "rev-parse", "refs/heads/main") }

func (f *gitFixture) commit(branch, parent string) string {
	f.t.Helper()
	f.git(f.work, "switch", "--create", branch, parent)
	f.git(f.work, "commit", "--allow-empty", "-m", branch)
	f.git(f.work, "push", f.bare, "HEAD:refs/heads/"+branch)
	return f.git(f.work, "rev-parse", "HEAD")
}

func (f *gitFixture) input(wrap func(http.Handler) http.Handler) MergeInput {
	f.t.Helper()
	git, err := exec.LookPath("git")
	if err != nil {
		f.t.Fatal(err)
	}
	var handler http.Handler = &cgi.Handler{
		Path: git,
		Args: []string{"http-backend"},
		Env:  []string{"GIT_PROJECT_ROOT=" + f.root, "GIT_HTTP_EXPORT_ALL=1"},
	}
	if wrap != nil {
		handler = wrap(handler)
	}
	server := httptest.NewServer(handler)
	f.t.Cleanup(server.Close)
	return MergeInput{Repository: server.URL + "/repo.git", BaseBranch: "main", TaskBranch: "task"}
}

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
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	. "github.com/onsi/gomega"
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
	legacy, err := repositoryKey("https://GitHub.COM:8443/Team/Project.git/", true)
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(legacy).To(Equal("github.com/Team/Project"))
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
	a := GitActivities{CheckLease: acceptLease}

	result, err := a.Merge(t.Context(), in)
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(result).To(Equal(MergeResult{Commit: head}))
	g.Expect(f.base()).To(Equal(head))

	// A later merge may advance the base again before this activity retries.
	f.commit("later", head)
	later := f.git(f.bare, "rev-parse", "refs/heads/later")
	f.git(f.bare, "update-ref", "refs/heads/main", later)
	a.CheckLease = func(context.Context, LeaseKey) error { return errors.New("lease expired") }
	result, err = a.Merge(t.Context(), in)
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(result).To(Equal(MergeResult{Commit: head}))
	g.Expect(f.base()).To(Equal(later))
}

func TestGitMergeRequestsRebaseForDivergedBranches(t *testing.T) {
	g := NewWithT(t)
	f := newGitFixture(t)
	in := f.input(nil)
	f.commit("task", f.initial)
	later := f.commit("later", f.initial)
	f.git(f.bare, "update-ref", "refs/heads/main", later)
	a := GitActivities{CheckLease: acceptLease}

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
	a := GitActivities{CheckLease: func(context.Context, LeaseKey) error {
		// Rewind after the worker has fetched the base. A push that checks
		// only for fast-forward ancestry could still accept this update.
		f.git(f.bare, "update-ref", "refs/heads/main", f.initial)
		return nil
	}}

	result, err := a.Merge(t.Context(), in)
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(result).To(Equal(MergeResult{BaseCommit: f.initial, Moved: true}))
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
	a := GitActivities{CheckLease: acceptLease}

	result, err := a.Merge(t.Context(), in)
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(result).To(Equal(MergeResult{Commit: head}))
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
	a := GitActivities{CheckLease: acceptLease}

	result, err := a.Merge(ctx, in)
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(result).To(Equal(MergeResult{Commit: head}))
	g.Expect(f.base()).To(Equal(head))
}

func TestGitMergeChecksLeaseBeforePublishing(t *testing.T) {
	g := NewWithT(t)
	f := newGitFixture(t)
	in := f.input(nil)
	f.commit("task", f.initial)
	lost := errors.New("lease expired")
	a := GitActivities{CheckLease: func(context.Context, LeaseKey) error { return lost }}

	_, err := a.Merge(t.Context(), in)
	g.Expect(err).To(MatchError(lost))
	g.Expect(f.base()).To(Equal(f.initial))
}

func TestGitMergeDoesNotPushWhenCanceledDuringLeaseCheck(t *testing.T) {
	g := NewWithT(t)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	f := newGitFixture(t)
	in := f.input(nil)
	f.commit("task", f.initial)
	a := GitActivities{CheckLease: func(context.Context, LeaseKey) error {
		cancel()
		return nil
	}}

	_, err := a.Merge(ctx, in)
	g.Expect(errors.Is(err, context.Canceled)).To(BeTrue())
	g.Expect(f.base()).To(Equal(f.initial))
}

func acceptLease(context.Context, LeaseKey) error { return nil }

type gitFixture struct {
	t       *testing.T
	root    string
	work    string
	bare    string
	initial string
}

func newGitFixture(t *testing.T) *gitFixture {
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

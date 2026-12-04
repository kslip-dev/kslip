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
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"net/url"
	"os"
	"os/exec"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"time"

	v1 "github.com/kslip-dev/kslip/api/v1alpha1"
)

const (
	baseRef     = "refs/kslip/base"
	taskRef     = "refs/kslip/task"
	gitRemote   = "kslip-source"
	pushTimeout = 10 * time.Second
	// PushSettleTime allows a remote to apply a push after the local process exits.
	PushSettleTime = 10 * time.Second
)

// ErrCandidateChanged reports that the candidate branch no longer points at
// the commit the caller selected.
var ErrCandidateChanged = errors.New("task branch changed during a merge attempt")

// ErrCandidateUnchanged reports that the candidate is the recorded base itself.
var ErrCandidateUnchanged = errors.New("candidate contains no commit ahead of the verified base")

// ErrTargetMissing reports that the requested landing target branch does not exist.
var ErrTargetMissing = errors.New("target branch does not exist")

var leaseRepositoryPattern = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]*(:[0-9]{1,5})?(/[A-Za-z0-9._-]+)+$`)

// RepositoryKey returns the repository identity used to compare PathLeases.
// The identity preserves nondefault ports and case-sensitive paths.
func RepositoryKey(repository string) (string, error) {
	remote, err := url.Parse(repository)
	if err != nil || remote.User != nil || remote.RawPath != "" || strings.ContainsAny(repository, "?#") ||
		(remote.Scheme != "http" && remote.Scheme != "https") {
		return "", errors.New("repository must be an HTTP or HTTPS Git URL with no credentials, query, or fragment")
	}
	host := strings.ToLower(strings.TrimSuffix(remote.Hostname(), "."))
	path := strings.TrimSuffix(remote.Path, "/")
	if host == "github.com" {
		path = strings.ToLower(path)
	}
	path = strings.TrimSuffix(path, ".git")
	portSuffix := ""
	if port := remote.Port(); port != "" {
		number, err := strconv.ParseUint(port, 10, 16)
		if err != nil || number == 0 {
			return "", errors.New("repository has an invalid port")
		}
		defaultPort := uint64(443)
		if remote.Scheme == "http" {
			defaultPort = 80
		}
		if number != defaultPort {
			portSuffix = ":" + strconv.FormatUint(number, 10)
		}
	}
	key := host + portSuffix + path
	if host == "" || strings.Contains(host, ":") || len(key) > 253 || !leaseRepositoryPattern.MatchString(key) {
		return "", errors.New("repository host and path must form a PathLease repository name")
	}
	for segment := range strings.SplitSeq(path, "/") {
		if segment == "." || segment == ".." {
			return "", errors.New("repository path contains a relative segment")
		}
	}
	return key, nil
}

// ValidateBranch checks a branch name before it is used to form a Git ref.
func ValidateBranch(branch string) error {
	invalid := fmt.Errorf("%q is not a valid Git branch name", branch)
	if branch == "" || branch == "HEAD" || branch == "@" || strings.HasPrefix(branch, "-") ||
		strings.HasSuffix(branch, ".") || strings.Contains(branch, "..") || strings.Contains(branch, "@{") ||
		strings.ContainsAny(branch, " ~^:?*[\\") || strings.ContainsFunc(branch, func(r rune) bool { return r < ' ' || r == 127 }) {
		return invalid
	}
	for part := range strings.SplitSeq(branch, "/") {
		if part == "" || strings.HasPrefix(part, ".") || strings.HasSuffix(part, ".lock") {
			return invalid
		}
	}
	return nil
}

// MergeInput identifies the branches and the lease authorizing the merge.
type MergeInput struct {
	Repository string
	BaseBranch string
	TaskBranch string
	// ExpectedBase is the exact base covered by independent verification.
	ExpectedBase string
	Lease        LeaseKey
	// Commit, when set, is the only task tip this attempt may publish.
	Commit string
	// Writes, when non-empty, restricts the net tree difference to paths
	// matching at least one pattern.
	Writes []v1.PathPattern
	// ProtectedPaths holds reads union writes for disjoint-rebase checks.
	ProtectedPaths []v1.PathPattern
	// AllowDisjointRebase replays the candidate onto the live target when all
	// target changes since ExpectedBase lie outside ProtectedPaths.
	AllowDisjointRebase bool
	// AuthHeader, when non-empty, supplies an HTTP extraHeader for this
	// repository and isolates the subprocess from process-wide Git config.
	AuthHeader string
}

// MergeResult reports the task commit merged into the base, or the current
// base commit when the builder needs to rebase.
type MergeResult struct {
	Commit     string
	BaseCommit string
	Moved      bool
	// AlreadyLanded reports a successful land without a push.
	AlreadyLanded bool
	// PushStarted reports whether a local push process started, even on error.
	PushStarted bool
	// ConflictingPaths lists up to 64 protected paths modified by the target
	// branch since ExpectedBase when disjoint rebase refuses to replay.
	ConflictingPaths []string
	// ConflictingPathsTruncated reports that more than 64 protected paths collided.
	ConflictingPathsTruncated bool
}

// GitMerger merges task branches using the controller's Git credentials.
type GitMerger struct {
	CheckLease func(context.Context, LeaseKey) error
	// PreparePush records the Git intent and push deadline before updating the base.
	PreparePush func(context.Context, string, time.Time) error
	// PrepareLandPush also records the exact live target used to authorize a land.
	PrepareLandPush func(ctx context.Context, target, commit string, deadline time.Time) error
}

// Merge updates the base only when it still points to the commit checked for
// fast-forward ancestry. When in.Writes is set, the net tree difference must
// stay within those patterns. Repeating a successful merge leaves the ref alone.
func (a *GitMerger) Merge(ctx context.Context, in MergeInput) (MergeResult, error) {
	return a.merge(ctx, in, in.Writes)
}

// Land fast-forwards the live base to the exact selected commit after checking
// the net tree changes against the authorized write paths.
func (a *GitMerger) Land(ctx context.Context, in MergeInput, writes []v1.PathPattern) (MergeResult, error) {
	if !ValidCommit(in.Commit) {
		return MergeResult{}, errors.New("landing needs an exact candidate commit")
	}
	if err := ValidateLeasePaths(nil, writes); err != nil {
		return MergeResult{}, err
	}
	result, err := a.merge(ctx, in, writes)
	result.AlreadyLanded = err == nil && result.Commit != "" && !result.PushStarted
	return result, err
}

func (a *GitMerger) merge(ctx context.Context, in MergeInput, writes []v1.PathPattern) (result MergeResult, resultErr error) {
	if err := validateMergeInput(in); err != nil {
		return MergeResult{}, err
	}
	if a.CheckLease == nil {
		return MergeResult{}, errors.New("merge requires a lease check")
	}
	dir, err := os.MkdirTemp("", "kslip-merge-")
	if err != nil {
		return MergeResult{}, fmt.Errorf("create Git scratch directory: %w", err)
	}
	defer func() { resultErr = errors.Join(resultErr, os.RemoveAll(dir)) }()
	repo := gitRepository{dir: dir, repository: in.Repository, authHeader: in.AuthHeader}
	if err := repo.initialize(ctx, in.Repository); err != nil {
		return MergeResult{}, err
	}

	base := "refs/heads/" + in.BaseBranch
	task := "refs/heads/" + in.TaskBranch
	if err := repo.fetch(ctx, "+"+base+":"+baseRef, "+"+task+":"+taskRef); err != nil {
		if len(writes) > 0 {
			if repo.refMissing(ctx, base) {
				return MergeResult{}, ErrTargetMissing
			}
			if repo.refMissing(ctx, task) {
				return MergeResult{}, ErrCandidateChanged
			}
		}
		return MergeResult{}, fmt.Errorf("fetch base and task branches: %w", err)
	}
	baseCommit, err := repo.revision(ctx, baseRef)
	if err != nil {
		return MergeResult{}, err
	}
	taskCommit, err := repo.revision(ctx, taskRef)
	if err != nil {
		return MergeResult{}, err
	}
	if in.Commit != "" && taskCommit != in.Commit {
		return MergeResult{}, ErrCandidateChanged
	}
	if in.ExpectedBase != "" {
		if taskCommit == in.ExpectedBase {
			return MergeResult{}, ErrCandidateUnchanged
		}
		landed, err := repo.ancestor(ctx, taskCommit, baseCommit)
		if err != nil {
			return MergeResult{}, err
		}
		if landed {
			// A previous push can land before a retry or lease failure.
			return MergeResult{Commit: taskCommit}, nil
		}
		if baseCommit != in.ExpectedBase {
			if !in.AllowDisjointRebase || len(writes) == 0 {
				return MergeResult{BaseCommit: baseCommit, Moved: true}, nil
			}
			rebased, ok, conflicts, truncated, rebaseErr := repo.rebaseDisjoint(
				ctx, in.ExpectedBase, baseCommit, taskCommit, writes, in.ProtectedPaths,
			)
			if rebaseErr != nil {
				return MergeResult{}, rebaseErr
			}
			if !ok {
				return MergeResult{
					BaseCommit:                baseCommit,
					Moved:                     true,
					ConflictingPaths:          conflicts,
					ConflictingPathsTruncated: truncated,
				}, nil
			}
			return a.push(ctx, repo, in, base, baseCommit, rebased, true)
		}
	} else {
		landed, err := repo.ancestor(ctx, taskCommit, baseCommit)
		if err != nil {
			return MergeResult{}, err
		}
		if landed {
			// A previous push can land before a retry or lease failure.
			return MergeResult{Commit: taskCommit}, nil
		}
	}
	forward, err := repo.ancestor(ctx, baseCommit, taskCommit)
	if err != nil {
		return MergeResult{}, err
	}
	if !forward {
		return MergeResult{BaseCommit: baseCommit, Moved: true}, nil
	}
	if len(writes) > 0 {
		if err := repo.checkChangedPaths(ctx, baseCommit, taskCommit, writes); err != nil {
			return MergeResult{}, err
		}
	}
	return a.push(ctx, repo, in, base, baseCommit, taskCommit, len(writes) > 0)
}

func (a *GitMerger) push(
	ctx context.Context, repo gitRepository, in MergeInput, base, baseCommit, taskCommit string, land bool,
) (MergeResult, error) {
	if err := ctx.Err(); err != nil {
		return MergeResult{}, err
	}
	pushDeadline := time.Now().Add(pushTimeout)
	if deadline, ok := ctx.Deadline(); ok && deadline.Before(pushDeadline) {
		pushDeadline = deadline
	}
	if land && a.PrepareLandPush != nil {
		if err := a.PrepareLandPush(ctx, baseCommit, taskCommit, pushDeadline); err != nil {
			return MergeResult{}, err
		}
	} else if a.PreparePush != nil {
		if err := a.PreparePush(ctx, taskCommit, pushDeadline); err != nil {
			return MergeResult{}, err
		}
	}
	if err := a.CheckLease(ctx, in.Lease); err != nil {
		return MergeResult{}, err
	}
	if err := ctx.Err(); err != nil {
		return MergeResult{}, err
	}

	// The exact expected ref makes the ancestry check and update safe even
	// when a concurrent writer rewinds or deletes the base branch.
	// Let the push and its readback finish after cancellation. Keep the
	// operation deadline so waiting for the outcome stays bounded.
	deadline, ok := ctx.Deadline()
	if !ok {
		deadline = time.Now().Add(2 * pushTimeout)
	}
	finishCtx, finish := context.WithDeadline(context.WithoutCancel(ctx), deadline)
	defer finish()
	pushCtx, cancelPush := context.WithDeadline(finishCtx, pushDeadline)
	_, started, pushErr := repo.runProcess(pushCtx, "push", "--no-verify", "--recurse-submodules=no",
		"--force-with-lease="+base+":"+baseCommit, "--", in.Repository, taskCommit+":"+base)
	cancelPush()
	if pushErr == nil {
		return MergeResult{Commit: taskCommit, PushStarted: true}, nil
	}
	if !started {
		return MergeResult{}, fmt.Errorf("start push: %w", pushErr)
	}
	result, resultErr := repo.checkPush(finishCtx, base, baseCommit, taskCommit, pushErr)
	result.PushStarted = true
	return result, resultErr
}

// ReadBranchTip reads a branch's exact remote revision.
func ReadBranchTip(ctx context.Context, repository, branch string) (string, error) {
	return ReadBranchTipWithAuth(ctx, repository, branch, "")
}

// ReadBranchTipWithAuth reads a branch's exact remote revision using an
// optional HTTP Authorization header.
func ReadBranchTipWithAuth(ctx context.Context, repository, branch, authHeader string) (commit string, resultErr error) {
	if _, err := RepositoryKey(repository); err != nil {
		return "", err
	}
	if err := ValidateBranch(branch); err != nil {
		return "", err
	}
	dir, err := os.MkdirTemp("", "kslip-ls-remote-")
	if err != nil {
		return "", fmt.Errorf("create Git scratch directory: %w", err)
	}
	defer func() { resultErr = errors.Join(resultErr, os.RemoveAll(dir)) }()
	ref := "refs/heads/" + branch
	repo := gitRepository{dir: dir, repository: repository, authHeader: authHeader}
	output, err := repo.run(ctx, "ls-remote", "--exit-code", "--refs", "--", repository, ref)
	if exit, ok := errors.AsType[*exec.ExitError](err); ok && exit.ExitCode() == 2 {
		return "", ErrTargetMissing
	}
	if err != nil {
		return "", fmt.Errorf("read Git branch tip: %w", err)
	}
	commit, found := exactRemoteRefCommit(output, ref)
	if !found {
		return "", ErrTargetMissing
	}
	if !ValidCommit(commit) {
		return "", errors.New("unexpected Git branch tip")
	}
	return commit, nil
}

func exactRemoteRefCommit(output, ref string) (string, bool) {
	for line := range strings.SplitSeq(output, "\n") {
		commit, gotRef, found := strings.Cut(strings.TrimSpace(line), "\t")
		if found && gotRef == ref {
			return commit, true
		}
	}
	return "", false
}

// Landed tests whether the exact recorded task commit is in the base branch.
func (a *GitMerger) Landed(ctx context.Context, in MergeInput) (bool, error) {
	_, landed, err := a.readLanding(ctx, in, false)
	return landed, err
}

// ReadLanding returns the current target tip and whether it contains the recorded
// commit. An empty tip with no error means the target branch is absent.
func (a *GitMerger) ReadLanding(ctx context.Context, in MergeInput) (target string, landed bool, err error) {
	return a.readLanding(ctx, in, true)
}

func (a *GitMerger) readLanding(ctx context.Context, in MergeInput, allowMissing bool) (target string, landed bool, resultErr error) {
	if err := validateReadback(in, allowMissing); err != nil {
		return "", false, err
	}
	if !ValidCommit(in.Commit) {
		return "", false, errors.New("invalid merge commit")
	}
	dir, err := os.MkdirTemp("", "kslip-merge-")
	if err != nil {
		return "", false, fmt.Errorf("create Git scratch directory: %w", err)
	}
	defer func() { resultErr = errors.Join(resultErr, os.RemoveAll(dir)) }()
	repo := gitRepository{dir: dir, repository: in.Repository, authHeader: in.AuthHeader}
	if err := repo.initialize(ctx, in.Repository); err != nil {
		return "", false, err
	}
	ref := "refs/heads/" + in.BaseBranch
	if err := repo.fetch(ctx, "+"+ref+":"+baseRef); err != nil {
		if allowMissing && repo.refMissing(ctx, ref) {
			return "", false, nil
		}
		return "", false, fmt.Errorf("fetch base branch: %w", err)
	}
	target, err = repo.revision(ctx, baseRef)
	if err != nil {
		return "", false, err
	}
	landed, err = repo.hasAncestor(ctx, baseRef, in.Commit)
	if err != nil {
		return "", false, fmt.Errorf("check whether recorded commit landed: %w", err)
	}
	return target, landed, nil
}

func validateReadback(in MergeInput, targetOnly bool) error {
	if !targetOnly {
		return validateMergeInput(in)
	}
	_, repositoryErr := RepositoryKey(in.Repository)
	return errors.Join(repositoryErr, ValidateBranch(in.BaseBranch))
}

var commitPattern = regexp.MustCompile(`^([0-9a-f]{40}|[0-9a-f]{64})$`)

// ValidCommit reports whether a string is a full hexadecimal Git object ID.
func ValidCommit(commit string) bool {
	return commitPattern.MatchString(commit)
}

func validateMergeInput(in MergeInput) error {
	if _, err := RepositoryKey(in.Repository); err != nil {
		return err
	}
	if err := errors.Join(ValidateBranch(in.BaseBranch), ValidateBranch(in.TaskBranch)); err != nil {
		return err
	}
	if in.BaseBranch == in.TaskBranch {
		return errors.New("base branch and task branch must be distinct")
	}
	if in.ExpectedBase != "" && !ValidCommit(in.ExpectedBase) {
		return errors.New("expected base commit must be a full SHA")
	}
	return nil
}

type gitRepository struct {
	dir        string
	repository string
	authHeader string
}

func (repo gitRepository) initialize(ctx context.Context, repository string) error {
	if _, err := repo.run(ctx, "init", "--bare", "--template="); err != nil {
		return fmt.Errorf("initialize Git scratch repository: %w", err)
	}
	// A named promisor remote lets push fetch any blobs it needs on demand.
	if _, err := repo.run(ctx, "config", "--local", "remote."+gitRemote+".url", repository); err != nil {
		return fmt.Errorf("configure Git scratch remote: %w", err)
	}
	return nil
}

func (repo gitRepository) run(ctx context.Context, args ...string) (string, error) {
	output, _, err := repo.runProcess(ctx, args...)
	return output, err
}

func (repo gitRepository) runProcess(ctx context.Context, args ...string) (string, bool, error) {
	cmd := repo.command(ctx, args...)
	// Git or a remote may include credential material in diagnostic output.
	// Command errors retain the exit status without returning that output.
	output, err := cmd.Output()
	return strings.TrimSpace(string(output)), cmd.Process != nil, err
}

func (repo gitRepository) command(ctx context.Context, args ...string) *exec.Cmd {
	// Bound Git's pack caches and parallelism, including on remotes that
	// cannot filter a fetch. These settings apply to child Git processes too.
	commandArgs := slices.Concat([]string{
		"-C", repo.dir, "-c", "http.followRedirects=false", "-c", "pack.threads=1",
		"-c", "core.deltaBaseCacheLimit=8m", "-c", "core.packedGitWindowSize=16m", "-c", "core.packedGitLimit=64m",
		"-c", "pack.windowMemory=16m", "-c", "pack.deltaCacheSize=8m",
	}, args)
	cmd := exec.CommandContext(ctx, "git", commandArgs...)
	cmd.Env = gitEnvironment(repo.repository, repo.authHeader)
	// Git starts a transport helper as a child. Stop the helper as well when
	// an operation is canceled or a push reaches its deadline.
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	cmd.Cancel = func() error {
		err := syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)
		if errors.Is(err, syscall.ESRCH) {
			return os.ErrProcessDone
		}
		return err
	}
	cmd.WaitDelay = 5 * time.Second
	return cmd
}

func gitEnvironment(repository, authHeader string) []string {
	// Keep Git configuration and credentials while isolating Git's repository
	// state from the environment in which the controller was started. When a
	// per-resource credential header is supplied, strip process-wide
	// GIT_CONFIG_* variables so the subprocess uses only that credential.
	env := slices.DeleteFunc(os.Environ(), func(variable string) bool {
		key, _, _ := strings.Cut(variable, "=")
		switch key {
		case "GIT_ALTERNATE_OBJECT_DIRECTORIES", "GIT_COMMON_DIR", "GIT_DIR", "GIT_GRAFT_FILE",
			"GIT_INDEX_FILE", "GIT_NAMESPACE", "GIT_OBJECT_DIRECTORY", "GIT_QUARANTINE_PATH",
			"GIT_REPLACE_REF_BASE", "GIT_SHALLOW_FILE", "GIT_WORK_TREE":
			return true
		}
		if authHeader != "" && (key == "GIT_CONFIG" || key == "GIT_CONFIG_COUNT" ||
			strings.HasPrefix(key, "GIT_CONFIG_KEY_") || strings.HasPrefix(key, "GIT_CONFIG_VALUE_") ||
			key == "GIT_CONFIG_PARAMETERS" || key == "GIT_CONFIG_GLOBAL" ||
			key == "GIT_CONFIG_SYSTEM" || key == "GIT_CONFIG_NOSYSTEM" ||
			key == "GIT_ASKPASS" || key == "SSH_ASKPASS") {
			return true
		}
		return false
	})
	env = append(env, "GIT_TERMINAL_PROMPT=0", "GIT_ALLOW_PROTOCOL=http:https", "GIT_NO_REPLACE_OBJECTS=1")
	if authHeader != "" {
		env = append(env,
			"GIT_CONFIG_GLOBAL=/dev/null",
			"GIT_CONFIG_NOSYSTEM=1",
			"GIT_CONFIG_COUNT=1",
			"GIT_CONFIG_KEY_0=http."+repository+".extraHeader",
			"GIT_CONFIG_VALUE_0="+authHeader,
		)
	}
	return env
}

func (repo gitRepository) fetch(ctx context.Context, refspecs ...string) error {
	// Ancestry needs commits, but no file contents. Older servers that lack
	// filtering send their normal pack in response to this fetch.
	_, err := repo.run(ctx, append([]string{
		"fetch", "--filter=blob:none", "--no-auto-maintenance", "--no-tags", "--no-recurse-submodules", "--", gitRemote,
	}, refspecs...)...)
	return err
}

func (repo gitRepository) refMissing(ctx context.Context, ref string) bool {
	output, err := repo.run(ctx, "ls-remote", "--exit-code", "--refs", "--", gitRemote, ref)
	if err != nil {
		exit, ok := errors.AsType[*exec.ExitError](err)
		return ok && exit.ExitCode() == 2
	}
	_, found := exactRemoteRefCommit(output, ref)
	return !found
}

func (repo gitRepository) revision(ctx context.Context, ref string) (string, error) {
	commit, err := repo.run(ctx, "rev-parse", "--verify", ref+"^{commit}")
	if err != nil {
		return "", fmt.Errorf("resolve fetched Git ref %s: %w", ref, err)
	}
	return commit, nil
}

func (repo gitRepository) ancestor(ctx context.Context, earlier, later string) (bool, error) {
	_, err := repo.run(ctx, "merge-base", "--is-ancestor", earlier, later)
	if err == nil {
		return true, nil
	}
	if exit, ok := errors.AsType[*exec.ExitError](err); ok && exit.ExitCode() == 1 {
		return false, nil
	}
	return false, fmt.Errorf("check Git commit ancestry: %w", err)
}

// hasAncestor walks the fetched branch, so a commit absent from the fetch
// never becomes a missing revision or triggers a lazy object fetch.
func (repo gitRepository) hasAncestor(ctx context.Context, branch, commit string) (bool, error) {
	cmd := repo.command(ctx, "rev-list", branch, "--")
	output, err := cmd.StdoutPipe()
	if err != nil {
		return false, err
	}
	if err := cmd.Start(); err != nil {
		return false, err
	}
	var found bool
	want := []byte(commit)
	commits := bufio.NewScanner(output)
	for commits.Scan() {
		found = found || bytes.Equal(commits.Bytes(), want)
	}
	scanErr := commits.Err()
	if scanErr != nil {
		scanErr = errors.Join(scanErr, output.Close())
	}
	if err := errors.Join(scanErr, cmd.Wait()); err != nil {
		return false, err
	}
	return found, nil
}

// checkPush distinguishes a failed push from a lost response and a racing
// writer. The task commit comes from the original fetch, even if its branch
// has since moved.
func (repo gitRepository) checkPush(ctx context.Context, ref, oldBase, taskCommit string, pushErr error) (MergeResult, error) {
	if err := repo.fetch(ctx, "+"+ref+":"+baseRef); err != nil {
		return MergeResult{}, errors.Join(fmt.Errorf("push fast-forward: %w", pushErr), fmt.Errorf("recheck base branch: %w", err))
	}
	base, err := repo.revision(ctx, baseRef)
	if err != nil {
		return MergeResult{}, err
	}
	landed, err := repo.ancestor(ctx, taskCommit, base)
	if err != nil {
		return MergeResult{}, err
	}
	if landed {
		return MergeResult{Commit: taskCommit}, nil
	}
	if base != oldBase {
		return MergeResult{BaseCommit: base, Moved: true}, nil
	}
	return MergeResult{}, fmt.Errorf("push fast-forward: %w", pushErr)
}

// rebaseDisjoint replays taskCommit (built on expectedBase) onto liveBase in
// memory when liveBase fast-forwarded strictly on paths outside protected and
// taskCommit modifies only paths covered by writes.
func (repo gitRepository) rebaseDisjoint(
	ctx context.Context, expectedBase, liveBase, taskCommit string,
	writes, protected []v1.PathPattern,
) (string, bool, []string, bool, error) {
	if taskCommit == expectedBase {
		return "", false, nil, false, ErrCandidateUnchanged
	}
	targetForward, err := repo.hasAncestor(ctx, liveBase, expectedBase)
	if err != nil || !targetForward {
		return "", false, nil, false, err
	}
	candidateForward, err := repo.hasAncestor(ctx, taskCommit, expectedBase)
	if err != nil || !candidateForward {
		return "", false, nil, false, err
	}
	alreadyOnLiveBase, err := repo.hasAncestor(ctx, taskCommit, liveBase)
	if err != nil || alreadyOnLiveBase {
		return "", false, nil, false, err
	}
	if err := repo.checkChangedPaths(ctx, expectedBase, taskCommit, writes); err != nil {
		return "", false, nil, false, err
	}
	checkPatterns := protected
	if len(checkPatterns) == 0 {
		checkPatterns = writes
	}
	conflicts, truncated, err := repo.checkDisjointPaths(ctx, expectedBase, liveBase, checkPatterns)
	if err != nil || len(conflicts) > 0 {
		return "", false, conflicts, truncated, err
	}
	treeOut, err := repo.run(ctx, "merge-tree", "--write-tree", "--merge-base="+expectedBase, liveBase, taskCommit)
	if err != nil {
		if exit, ok := errors.AsType[*exec.ExitError](err); ok && exit.ExitCode() == 1 {
			// Real merge conflict: fall back to TargetAdvanced.
			return "", false, nil, false, nil
		}
		return "", false, nil, false, fmt.Errorf("merge-tree disjoint rebase: %w", err)
	}
	treeOID, _, _ := strings.Cut(treeOut, "\n")
	treeOID = strings.TrimSpace(treeOID)
	if !ValidCommit(treeOID) {
		return "", false, nil, false, fmt.Errorf("merge-tree produced invalid tree OID %q", treeOID)
	}
	rebased, err := repo.createRebasedCommit(ctx, liveBase, taskCommit, treeOID)
	if err != nil {
		return "", false, nil, false, err
	}
	if err := repo.checkChangedPaths(ctx, liveBase, rebased, writes); err != nil {
		return "", false, nil, false, err
	}
	return rebased, true, nil, false, nil
}

func (repo gitRepository) createRebasedCommit(ctx context.Context, parent, sourceCommit, treeOID string) (string, error) {
	metaCmd := repo.command(ctx, "show", "-s", "--format=%an%x00%ae%x00%aI%x00%cn%x00%ce%x00%cI%x00%B", sourceCommit)
	rawMeta, err := metaCmd.Output()
	if err != nil {
		return "", fmt.Errorf("read candidate commit metadata: %w", err)
	}
	parts := bytes.SplitN(rawMeta, []byte{0}, 7)
	if len(parts) != 7 {
		return "", errors.New("unexpected candidate commit metadata format")
	}
	commitCmd := repo.command(ctx, "commit-tree", treeOID, "-p", parent)
	commitCmd.Stdin = bytes.NewReader(parts[6])
	commitCmd.Env = append(commitCmd.Env,
		"GIT_AUTHOR_NAME="+string(parts[0]),
		"GIT_AUTHOR_EMAIL="+string(parts[1]),
		"GIT_AUTHOR_DATE="+string(parts[2]),
		"GIT_COMMITTER_NAME="+string(parts[3]),
		"GIT_COMMITTER_EMAIL="+string(parts[4]),
		"GIT_COMMITTER_DATE="+string(parts[5]),
	)
	out, err := commitCmd.Output()
	if err != nil {
		return "", fmt.Errorf("create rebased commit: %w", err)
	}
	sha := strings.TrimSpace(string(out))
	if !ValidCommit(sha) {
		return "", fmt.Errorf("commit-tree returned invalid commit %q", sha)
	}
	return sha, nil
}

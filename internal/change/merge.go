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
	"slices"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	v1 "github.com/kslip-dev/kslip/api/v1alpha1"
	"github.com/kslip-dev/kslip/internal/gitlimit"
)

var errGitBusy = errors.New("another operation is using Git")

func (run changeRun) mergeInput(ctx context.Context, task *v1.ChangeTaskStatus) (MergeInput, error) {
	authHeader, err := ResolveGitCredentials(ctx, run.reader(), run.change.Namespace, run.change.Spec.GitCredentialsSecretRef)
	if err != nil {
		return MergeInput{}, err
	}
	return MergeInput{
		Repository: run.change.Spec.Repository, BaseBranch: run.change.Spec.BaseBranch,
		TaskBranch: task.Branch, Lease: run.leaseKey(task), Commit: task.MergeCommit,
		Writes: task.Plan.Writes, AuthHeader: authHeader,
	}, nil
}

func (run changeRun) merge(ctx context.Context, task *v1.ChangeTaskStatus, rebaseBudget int32) (bool, error) {
	if task.RetryAfter != nil && run.now.Before(task.RetryAfter.Time) {
		return false, nil
	}
	if task.MergeUntil != nil && run.now.Before(task.MergeUntil.Time) {
		return false, nil
	}
	operation := gitlimit.ChangeMerge
	if task.MergeCommit != "" {
		operation = gitlimit.ChangeReadback
	}
	release := run.gitLimiter().TryAcquire(run.repository, operation)
	if release == nil {
		return false, errGitBusy
	}
	defer release()

	if task.MergeCommit != "" {
		landed, err := run.mergeLanded(ctx, task)
		if err != nil {
			return run.retryMerge(task, err)
		}
		if landed {
			task.Commit = task.MergeCommit
			task.Phase = v1.ChangeTaskSucceeded
		}
		task.MergeCommit = ""
		task.MergeUntil = nil
		task.RetryAfter = nil
		run.change.Status.Message = ""
		return true, nil
	}
	if err := run.checkActive(ctx); err != nil {
		return false, err
	}
	mergeCtx, cancel := context.WithTimeout(ctx, mergeLimit)
	defer cancel()
	merger := GitMerger{
		CheckLease: run.checkMergeLease,
		PreparePush: func(ctx context.Context, commit string, deadline time.Time) error {
			task.MergeCommit = commit
			// A server can finish applying a push after the client disconnects.
			// Persist a short wait beyond the push deadline for recovery.
			task.MergeUntil = new(metav1.NewMicroTime(deadline.Add(PushSettleTime)))
			// The client replaces the object with the server response. Keep
			// the task pointer live for the outcome of this push.
			intent := run.change.DeepCopy()
			if err := run.Status().Update(ctx, intent); err != nil {
				return err
			}
			intent.Status.DeepCopyInto(run.stored)
			run.change.ResourceVersion = intent.ResourceVersion
			return nil
		},
	}
	input, err := run.mergeInput(ctx, task)
	if err != nil {
		if errors.Is(err, ErrInvalidCredentials) {
			run.stop("InvalidCredentials", err.Error())
			return true, nil
		}
		return false, err
	}
	result, err := merger.Merge(mergeCtx, input)
	if err != nil && result.PushStarted {
		// A failed HTTP response can come back before the remote updates its
		// ref. Let it settle before treating an absent commit as final.
		task.MergeUntil = new(metav1.NewMicroTime(time.Now().Add(PushSettleTime)))
	} else {
		task.MergeCommit = ""
		task.MergeUntil = nil
	}
	if err != nil {
		return run.retryMerge(task, err)
	}
	task.RetryAfter = nil
	run.change.Status.Message = ""
	if !result.Moved {
		task.Commit = result.Commit
		task.Phase = v1.ChangeTaskSucceeded
		return true, nil
	}
	if task.Rebases >= rebaseBudget {
		run.stop("RebaseLimit", fmt.Sprintf("%s still needs a rebase after %d attempts", task.Lease, rebaseBudget))
		return true, nil
	}
	task.Rebases++
	task.AssignmentUID = ""
	task.RebaseBase = result.BaseCommit
	task.Phase = v1.ChangeTaskRebasing
	return true, nil
}

func (run changeRun) checkMergeLease(ctx context.Context, key LeaseKey) error {
	if err := run.checkActive(ctx); err != nil {
		return err
	}
	if err := run.kube.VerifyMergeLease(ctx, key); err != nil {
		return err
	}
	return run.checkActive(ctx)
}

func (run changeRun) retryMerge(task *v1.ChangeTaskStatus, err error) (bool, error) {
	if errors.Is(err, errChangeStopped) || errors.Is(err, ErrLeaseUnavailable) {
		return false, err
	}
	if errors.Is(err, ErrInvalidCredentials) {
		run.stop("InvalidCredentials", err.Error())
		return true, nil
	}
	if errors.Is(err, ErrTargetMissing) {
		run.stop("TargetMissing", fmt.Sprintf("merge %s: %v", task.Branch, err))
		return true, nil
	}
	if errors.Is(err, ErrCandidateChanged) {
		run.stop("BranchMissing", fmt.Sprintf("merge %s: %v", task.Branch, err))
		return true, nil
	}
	if errors.Is(err, ErrOutsideLease) {
		if outErr, ok := errors.AsType[*OutsideLeaseError](err); ok {
			task.OutsidePaths = slices.Clone(outErr.Paths)
		}
		run.stop("OutsideLease", fmt.Sprintf("merge %s: %v", task.Branch, err))
		return true, nil
	}
	task.RetryAfter = new(metav1.NewTime(time.Now().Add(5 * time.Second)))
	run.change.Status.Message = fmt.Sprintf("merge %s: %v", task.Branch, err)
	return true, nil
}

func (run changeRun) mergeLanded(ctx context.Context, task *v1.ChangeTaskStatus) (bool, error) {
	input, err := run.mergeInput(ctx, task)
	if err != nil {
		return false, err
	}
	readCtx, cancel := context.WithTimeout(ctx, mergeLimit)
	defer cancel()
	return (&GitMerger{}).Landed(readCtx, input)
}

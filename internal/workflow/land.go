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

package workflow

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	v1 "github.com/kslip-dev/kslip/api/v1alpha1"
	"github.com/kslip-dev/kslip/internal/change"
	"github.com/kslip-dev/kslip/internal/gitlimit"
)

const gitLimit = 2 * time.Minute
const waitingForLease = "WaitingForLease"

func (s runState) advanceLand(ctx context.Context, spec v1.WorkflowStep, step *v1.WorkflowStepStatus) (bool, error) {
	if step.Phase == v1.WorkflowStepPending {
		step.Phase = v1.WorkflowStepDispatching
		return true, nil
	}
	kube, key := s.lease(step)
	if step.LandedCommit != "" {
		if s.run.Spec.RepositoryLease == nil {
			if err := kube.ReleaseLease(ctx, key); err != nil {
				return false, err
			}
		}
		step.Phase = v1.WorkflowStepSucceeded
		return true, nil
	}
	if step.Push != nil {
		return s.recoverPush(ctx, spec, step)
	}
	land, err := landingWithLease(spec.Land, s.run.Spec.RepositoryLease)
	if err != nil {
		return s.fail(step, "InvalidInputs", err), nil
	}
	spec.Land = land
	inputs, err := resolveLand(spec, s.stored.Steps)
	if err != nil {
		return s.fail(step, "InvalidInputs", err), nil
	}
	if land.Verification != "" && !s.verified(land.Verification, inputs) {
		return s.fail(step, "VerificationMismatch", errors.New("verification does not cover the selected candidate and base")), nil
	}
	if s.run.Spec.RepositoryLease == nil && step.LeaseUID == "" {
		return s.acquireLease(ctx, kube, key, step, inputs)
	}
	status, err := kube.RenewLease(ctx, key)
	if errors.Is(err, change.ErrLeaseUnavailable) || apierrors.IsNotFound(err) {
		return s.fail(step, "LeaseLost", err), nil
	}
	if err != nil {
		return false, err
	}
	if !status.MergeReady {
		step.Reason = waitingForLease
		return false, nil
	}
	return s.land(ctx, spec, step, key, inputs)
}

func (s runState) acquireLease(
	ctx context.Context, kube change.Kubernetes, key change.LeaseKey, step *v1.WorkflowStepStatus, inputs *landInputs,
) (bool, error) {
	if err := s.checkActive(ctx); err != nil {
		return false, err
	}
	err := kube.AcquireLease(ctx, change.LeaseRequest{
		Key:         key,
		Repository:  inputs.repositoryKey,
		Reads:       inputs.reads,
		Writes:      inputs.writes,
		Labels:      change.LeaseOwnerLabels("WorkflowRun", s.run.Name),
		Annotations: map[string]string{leaseRunAnnotation: s.run.Name},
	})
	if errors.Is(err, change.ErrLeaseUnavailable) {
		return s.fail(step, "LeaseLost", err), nil
	}
	if err != nil {
		return false, err
	}
	step.LeaseUID, err = kube.LeaseUID(ctx, key)
	if errors.Is(err, change.ErrLeaseUnavailable) {
		return s.fail(step, "LeaseLost", err), nil
	}
	if err != nil {
		return false, err
	}
	step.Phase = v1.WorkflowStepRunning
	step.Reason = waitingForLease
	return true, nil
}

func (s runState) land(
	ctx context.Context, spec v1.WorkflowStep, step *v1.WorkflowStepStatus, key change.LeaseKey, inputs *landInputs,
) (bool, error) {
	release := s.gitLimiter().TryAcquire(inputs.repositoryKey, gitlimit.WorkflowLand)
	if release == nil {
		return false, nil
	}
	defer release()

	if err := s.checkActive(ctx); err != nil {
		return false, err
	}
	kube, _ := s.lease(step)
	merger := change.GitMerger{
		CheckLease: func(ctx context.Context, key change.LeaseKey) error {
			if err := kube.VerifyMergeLease(ctx, key); err != nil {
				return err
			}
			return s.checkActive(ctx)
		},
		PrepareLandPush: func(ctx context.Context, target, commit string, deadline time.Time) error {
			step.Push = &v1.WorkflowPushIntent{Target: target, Commit: commit, ReadAfter: metav1.NewMicroTime(deadline.Add(change.PushSettleTime))}
			return s.save(ctx)
		},
	}
	authHeader, err := change.ResolveGitCredentials(ctx, s.reader(), s.run.Namespace, spec.Land.GitCredentialsSecretRef)
	if errors.Is(err, change.ErrInvalidCredentials) {
		return s.fail(step, "InvalidCredentials", err), nil
	}
	if err != nil {
		return false, err
	}
	attempt, cancel := context.WithTimeout(ctx, gitLimit)
	defer cancel()
	input := change.MergeInput{
		Repository: spec.Land.Repository, BaseBranch: spec.Land.TargetBranch, TaskBranch: inputs.candidateBranch,
		Commit: inputs.commit, Lease: key, ExpectedBase: s.run.Status.BaseCommit,
		ProtectedPaths:      slices.Concat(inputs.reads, inputs.writes),
		AllowDisjointRebase: spec.Land.AllowDisjointRebase,
		AuthHeader:          authHeader,
	}
	result, err := merger.Land(attempt, input, inputs.writes)
	if result.PushStarted && result.Moved {
		// An HTTP failure can appear before the remote settles. Keep the
		// intent and lease until the target can be checked again.
		step.Reason = "ConfirmingPush"
		return true, nil
	}
	if !result.PushStarted || err == nil {
		step.Push = nil
	}
	return s.landingResult(step, result, err)
}

func (s runState) landingResult(step *v1.WorkflowStepStatus, result change.MergeResult, err error) (bool, error) {
	switch {
	case errors.Is(err, errRunStopping):
		return false, err
	case errors.Is(err, change.ErrLeaseUnavailable):
		return s.fail(step, "LeaseLost", err), nil
	case errors.Is(err, change.ErrCandidateChanged):
		return s.fail(step, "CandidateChanged", err), nil
	case errors.Is(err, change.ErrCandidateUnchanged):
		return s.fail(step, "CandidateUnchanged", err), nil
	case errors.Is(err, change.ErrTargetMissing):
		return s.targetMissing(step), nil
	case errors.Is(err, change.ErrOutsideLease):
		if outErr, ok := errors.AsType[*change.OutsideLeaseError](err); ok {
			step.OutsidePaths = slices.Clone(outErr.Paths)
		}
		return s.fail(step, "OutsideLease", err), nil
	case err != nil:
		step.Reason = "GitRetry"
		step.Message = message(err.Error())
		return false, nil
	case result.Moved:
		return s.targetAdvanced(step, result), nil
	default:
		step.LandedCommit = result.Commit
		step.Reason = "Landed"
		if result.AlreadyLanded {
			step.Reason = "AlreadyLanded"
		}
		step.Message = ""
		return true, nil
	}
}

func (s runState) targetAdvanced(step *v1.WorkflowStepStatus, result change.MergeResult) bool {
	if len(result.ConflictingPaths) > 0 {
		step.ConflictingPaths = slices.Clone(result.ConflictingPaths)
		return s.fail(step, "TargetAdvanced", fmt.Errorf(
			"target advanced to %s and modified protected paths: %s",
			result.BaseCommit, change.FormatPathSample(result.ConflictingPaths, result.ConflictingPathsTruncated),
		))
	}
	if result.BaseCommit != "" {
		return s.fail(step, "TargetAdvanced", fmt.Errorf(
			"the target advanced to %s and cannot be fast-forwarded to the candidate at the observed revision",
			result.BaseCommit,
		))
	}
	return s.fail(step, "TargetAdvanced", errors.New("the target cannot be fast-forwarded to the candidate at the observed revision"))
}

func (s runState) targetMissing(step *v1.WorkflowStepStatus) bool {
	return s.fail(step, "TargetMissing", change.ErrTargetMissing)
}

func (s runState) recoverPush(ctx context.Context, spec v1.WorkflowStep, step *v1.WorkflowStepStatus) (bool, error) {
	kube, key := s.lease(step)
	_, err := kube.RenewLease(ctx, key)
	if err != nil && !errors.Is(err, change.ErrLeaseUnavailable) && !apierrors.IsNotFound(err) {
		return false, err
	}
	if time.Now().Before(step.Push.ReadAfter.Time) {
		return false, nil
	}
	repository, err := change.RepositoryKey(spec.Land.Repository)
	if err != nil {
		return false, err
	}
	release := s.gitLimiter().TryAcquire(repository, gitlimit.WorkflowReadback)
	if release == nil {
		return false, nil
	}
	defer release()
	credRef := spec.Land.GitCredentialsSecretRef
	if s.run.Spec.RepositoryLease != nil {
		credRef = s.run.Spec.RepositoryLease.GitCredentialsSecretRef
	}
	authHeader, err := change.ResolveGitCredentials(ctx, s.reader(), s.run.Namespace, credRef)
	if errors.Is(err, change.ErrInvalidCredentials) {
		step.Push = nil
		if s.run.Status.Phase == v1.WorkflowRunStopping {
			return true, nil
		}
		return s.fail(step, "InvalidCredentials", err), nil
	}
	if err != nil {
		return false, fmt.Errorf("confirm Git push: %w", err)
	}
	input := change.MergeInput{
		Repository: spec.Land.Repository, BaseBranch: spec.Land.TargetBranch,
		Commit: step.Push.Commit, AuthHeader: authHeader,
	}
	// The readback identifies the target by the saved commit. It does not
	// depend on the candidate branch still being present.
	readback, cancel := context.WithTimeout(ctx, gitLimit)
	defer cancel()
	target, landed, err := (&change.GitMerger{}).ReadLanding(readback, input)
	if err != nil {
		return false, fmt.Errorf("confirm Git push: %w", err)
	}
	candidate := step.Push.Commit
	step.Push = nil
	switch {
	case landed:
		step.LandedCommit = candidate
		step.Reason = "Landed"
		step.Message = ""
	case s.run.Status.Phase == v1.WorkflowRunStopping:
		// Cleanup only confirms prior pushes.
	case target == "":
		s.targetMissing(step)
	default:
		// Land checks the latest target's ancestry and net changed paths
		// before retrying with the same candidate commit.
		step.Reason = "GitRetry"
		step.Message = ""
	}
	return true, nil
}

func (s runState) stopLanding(ctx context.Context, spec v1.WorkflowStep, step *v1.WorkflowStepStatus) (bool, error) {
	if spec.Land == nil || step.Phase == v1.WorkflowStepPending || step.Phase == v1.WorkflowStepSucceeded {
		return false, nil
	}
	if step.Push != nil {
		// Save readback before releasing a lease that waited on an unknown push.
		_, err := s.recoverPush(ctx, spec, step)
		return true, err
	}
	if s.run.Spec.RepositoryLease == nil {
		kube, key := s.lease(step)
		if err := kube.ReleaseLease(ctx, key); err != nil {
			return false, err
		}
	}
	if step.LandedCommit != "" {
		step.Phase = v1.WorkflowStepSucceeded
	}
	return false, nil
}

func (s runState) lease(step *v1.WorkflowStepStatus) (change.Kubernetes, change.LeaseKey) {
	if s.run.Spec.RepositoryLease != nil {
		return s.repositoryLease()
	}
	key := s.childKey("lease", step.Name)
	// The holder includes the run UID. Explicit ownership and cleanup keep
	// foreground deletion from removing a lease during push readback.
	return change.Kubernetes{Client: &change.ReadClient{Client: s.Client, Reader: s.reader()}}, change.LeaseKey{
		Namespace: key.Namespace,
		Name:      key.Name,
		Holder:    change.FormatLeaseHolder("WorkflowRun", s.run.Name, s.run.UID, step.Name),
		UID:       step.LeaseUID,
	}
}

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
	"regexp"

	v1 "github.com/kslip-dev/kslip/api/v1alpha1"
	"github.com/kslip-dev/kslip/internal/change"
	"github.com/kslip-dev/kslip/internal/gitlimit"
)

var scopeKeyPattern = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]*(:[0-9]{1,5})?(/[A-Za-z0-9._-]+)+$`)

func validateScopeLease(lease *v1.WorkflowScopeLease) error {
	if lease == nil {
		return nil
	}
	if len(lease.Scope) == 0 || len(lease.Scope) > 253 || !scopeKeyPattern.MatchString(lease.Scope) {
		return errors.New("lease scope must be a domain/path key without a scheme")
	}
	if lease.Mode != "" && lease.Mode != v1.PathLeaseOrdered && lease.Mode != v1.PathLeaseExclusive {
		return errors.New("lease mode must be Ordered or Exclusive")
	}
	return change.ValidateLeasePaths(lease.Reads, lease.Writes)
}

func validateRepositoryLease(lease *v1.WorkflowRepositoryLease) error {
	if lease == nil {
		return nil
	}
	if _, err := change.RepositoryKey(lease.Repository); err != nil {
		return fmt.Errorf("repositoryLease: %w", err)
	}
	if err := change.ValidateBranch(lease.TargetBranch); err != nil {
		return fmt.Errorf("repositoryLease targetBranch: %w", err)
	}
	if lease.Mode != "" && lease.Mode != v1.PathLeaseOrdered && lease.Mode != v1.PathLeaseExclusive {
		return errors.New("repositoryLease mode must be Ordered or Exclusive")
	}
	if lease.BaseCommit != "" && !change.ValidCommit(lease.BaseCommit) {
		return errors.New("repositoryLease baseCommit must be a full SHA")
	}
	if err := change.ValidateGitCredentialsRef(lease.GitCredentialsSecretRef); err != nil {
		return fmt.Errorf("repositoryLease: %w", err)
	}
	return change.ValidateLeasePaths(lease.Reads, lease.Writes)
}

func landingWithLease(land *v1.WorkflowLandStep, lease *v1.WorkflowRepositoryLease) (*v1.WorkflowLandStep, error) {
	if lease == nil {
		if land.Verification != "" {
			return nil, errors.New("verified landing requires a repositoryLease")
		}
		return land, nil
	}
	if lease.Repository != land.Repository || lease.TargetBranch != land.TargetBranch {
		return nil, errors.New("landing repository and target must match repositoryLease")
	}
	if land.Reads != nil || land.Writes != nil || land.ReadsFrom != nil || land.WritesFrom != nil {
		return nil, errors.New("declare paths on repositoryLease when it is set")
	}
	if land.GitCredentialsSecretRef != nil {
		return nil, errors.New("declare gitCredentialsSecretRef on repositoryLease when it is set")
	}
	effective := *land
	effective.Reads, effective.Writes = lease.Reads, lease.Writes
	effective.GitCredentialsSecretRef = lease.GitCredentialsSecretRef
	return &effective, nil
}

func (s runState) repositoryLease() (change.Kubernetes, change.LeaseKey) {
	name := s.run.RepositoryLeaseName()
	return change.Kubernetes{Client: &change.ReadClient{Client: s.Client, Reader: s.reader()}}, change.LeaseKey{
		Namespace: s.run.Namespace,
		Name:      name,
		Holder:    change.FormatLeaseHolder("WorkflowRun", s.run.Name, s.run.UID, "repo"),
		UID:       s.run.Status.RepositoryLeaseUID,
	}
}

func (s runState) reserveRepository(ctx context.Context) (bool, error) {
	lease := s.run.Spec.RepositoryLease
	kube, key := s.repositoryLease()
	repository, err := change.RepositoryKey(lease.Repository)
	if err != nil {
		return false, err
	}
	if key.UID == "" {
		err := kube.AcquireLease(ctx, change.LeaseRequest{
			Key:         key,
			Repository:  repository,
			Mode:        lease.Mode,
			Reads:       lease.Reads,
			Writes:      lease.Writes,
			Labels:      change.LeaseOwnerLabels("WorkflowRun", s.run.Name),
			Annotations: map[string]string{leaseRunAnnotation: s.run.Name},
		})
		if err == nil {
			s.run.Status.RepositoryLeaseUID, err = kube.LeaseUID(ctx, key)
		}
		return false, s.repositoryError(err)
	}
	status, err := kube.RenewLease(ctx, key)
	if err != nil {
		return false, s.repositoryError(err)
	}
	if !status.Held {
		s.run.Status.Reason = waitingForLease
		return false, nil
	}
	if s.run.Status.Reason == waitingForLease {
		s.run.Status.Reason = ""
	}
	if s.run.Status.BaseCommit == "" {
		return s.captureBase(ctx, repository, lease)
	}
	return true, nil
}

func (s runState) captureBase(ctx context.Context, repository string, lease *v1.WorkflowRepositoryLease) (bool, error) {
	release := s.gitLimiter().TryAcquire(repository, gitlimit.ReadBranchTip)
	if release == nil {
		return false, nil
	}
	defer release()
	authHeader, err := change.ResolveGitCredentials(ctx, s.reader(), s.run.Namespace, lease.GitCredentialsSecretRef)
	if errors.Is(err, change.ErrInvalidCredentials) {
		s.stop("InvalidCredentials", err.Error())
		return false, nil
	}
	if err != nil {
		return false, err
	}
	ctx, cancel := context.WithTimeout(ctx, gitLimit)
	defer cancel()
	base, err := change.ReadBranchTipWithAuth(ctx, lease.Repository, lease.TargetBranch, authHeader)
	if errors.Is(err, change.ErrTargetMissing) {
		s.stop("TargetMissing", err.Error())
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if lease.BaseCommit != "" && base != lease.BaseCommit {
		s.stop("TargetAdvanced", "the target no longer matches the requested base commit")
		return false, nil
	}
	s.run.Status.BaseCommit = base
	s.run.Status.Reason = ""
	// Persist the base before any child sees it.
	return false, nil
}

func (s runState) repositoryError(err error) error {
	if errors.Is(err, change.ErrLeaseUnavailable) {
		s.stop("LeaseLost", err.Error())
		return nil
	}
	return err
}

func (s runState) scopeLease() (change.Kubernetes, change.LeaseKey) {
	name := s.run.ScopeLeaseName()
	return change.Kubernetes{Client: &change.ReadClient{Client: s.Client, Reader: s.reader()}}, change.LeaseKey{
		Namespace: s.run.Namespace,
		Name:      name,
		Holder:    change.FormatLeaseHolder("WorkflowRun", s.run.Name, s.run.UID, "scope"),
		UID:       s.run.Status.LeaseUID,
	}
}

func (s runState) reserveScope(ctx context.Context) (bool, error) {
	lease := s.run.Spec.Lease
	kube, key := s.scopeLease()
	mode := lease.Mode
	if mode == "" {
		mode = v1.PathLeaseExclusive
	}
	if key.UID == "" {
		err := kube.AcquireLease(ctx, change.LeaseRequest{
			Key:         key,
			Repository:  lease.Scope,
			Mode:        mode,
			Reads:       lease.Reads,
			Writes:      lease.Writes,
			Labels:      change.LeaseOwnerLabels("WorkflowRun", s.run.Name),
			Annotations: map[string]string{leaseRunAnnotation: s.run.Name},
		})
		if err == nil {
			s.run.Status.LeaseUID, err = kube.LeaseUID(ctx, key)
		}
		return false, s.repositoryError(err)
	}
	status, err := kube.RenewLease(ctx, key)
	if err != nil {
		return false, s.repositoryError(err)
	}
	if !status.Held {
		s.run.Status.Reason = waitingForLease
		return false, nil
	}
	if s.run.Status.Reason == waitingForLease {
		s.run.Status.Reason = ""
	}
	return true, nil
}

func (s runState) releaseRepository(ctx context.Context) error {
	if s.run.Status.Deadline == nil {
		return nil
	}
	if s.run.Spec.RepositoryLease != nil {
		kube, key := s.repositoryLease()
		if err := kube.ReleaseLease(ctx, key); err != nil {
			return err
		}
	}
	if s.run.Spec.Lease != nil {
		kube, key := s.scopeLease()
		if err := kube.ReleaseLease(ctx, key); err != nil {
			return err
		}
	}
	return nil
}

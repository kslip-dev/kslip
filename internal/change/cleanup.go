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
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1 "github.com/kslip-dev/kslip/api/v1alpha1"
	"github.com/kslip-dev/kslip/internal/gitlimit"
)

// cleanUp stops active assignments, resolves attempted pushes and only then
// releases the associated leases. The resources retain terminal outcomes.
func (run changeRun) cleanUp(ctx context.Context) (ctrl.Result, error) {
	change := run.change
	pending, cleanupErr := run.stopAssignment(ctx, run.planName())
	tasks := change.Status.Tasks
	stopPending := make([]bool, len(tasks))
	for i := range tasks {
		waiting, err := run.stopAssignment(ctx, assignmentName(&tasks[i]))
		stopPending[i] = waiting || err != nil
		cleanupErr = errors.Join(cleanupErr, err)
	}
	// Request all stops before starting a potentially slow Git readback.
	verifiedMerge := false
	for i := range tasks {
		waiting, err := run.cleanUpTask(ctx, &tasks[i], stopPending[i], &verifiedMerge)
		pending = pending || waiting
		cleanupErr = errors.Join(cleanupErr, err)
	}
	if cleanupErr != nil {
		return ctrl.Result{}, cleanupErr
	}
	if pending {
		return ctrl.Result{RequeueAfter: 5 * time.Second}, nil
	}

	switch {
	case allTasksMerged(change.Status.Tasks):
		change.Status.Phase = v1.ChangeSucceeded
		change.Status.Reason = "Merged"
		change.Status.Message = "all task commits are on the base branch"
	case change.Status.Reason == "Canceled":
		change.Status.Phase = v1.ChangeCanceled
	default:
		change.Status.Phase = v1.ChangeFailed
	}
	return ctrl.Result{RequeueAfter: time.Millisecond}, nil
}

func (run changeRun) cleanUpTask(ctx context.Context, task *v1.ChangeTaskStatus, stopPending bool, verifiedMerge *bool) (bool, error) {
	if stopPending {
		return true, run.renewDuringCleanup(ctx, task)
	}
	if task.MergeCommit != "" && task.Commit == "" {
		if *verifiedMerge || task.MergeUntil != nil && run.now.Before(task.MergeUntil.Time) {
			return true, run.renewDuringCleanup(ctx, task)
		}
		repository, err := RepositoryKey(run.change.Spec.Repository)
		if err != nil {
			return true, err
		}
		release := run.gitLimiter().TryAcquire(repository, gitlimit.ChangeReadback)
		if release == nil {
			return true, run.renewDuringCleanup(ctx, task)
		}
		defer release()
		*verifiedMerge = true
		landed, err := run.mergeLanded(ctx, task)
		if err != nil {
			if errors.Is(err, ErrInvalidCredentials) {
				task.MergeCommit = ""
				task.MergeUntil = nil
				if run.change.Status.Message == "" {
					run.change.Status.Message = err.Error()
				}
				return true, nil
			}
			return true, errors.Join(err, run.renewDuringCleanup(ctx, task))
		}
		if landed {
			task.Commit = task.MergeCommit
			task.Phase = v1.ChangeTaskSucceeded
		}
		task.MergeCommit = ""
		task.MergeUntil = nil
		// Persist the readback result before releasing the lease.
		return true, nil
	}
	if !task.LeaseReleased {
		if err := run.releaseTaskLease(ctx, task); err != nil {
			return false, err
		}
		task.LeaseReleased = true
	}
	return false, nil
}

func (run changeRun) renewDuringCleanup(ctx context.Context, task *v1.ChangeTaskStatus) error {
	if task.LeaseReleased || task.LeaseUID == "" {
		return nil
	}
	_, err := run.kube.RenewLease(ctx, run.leaseKey(task))
	if errors.Is(err, ErrLeaseUnavailable) {
		return nil
	}
	return err
}

func (run changeRun) releaseTaskLease(ctx context.Context, task *v1.ChangeTaskStatus) error {
	key := run.leaseKey(task)
	lease, err := run.kube.ownedLease(ctx, key)
	switch {
	case apierrors.IsNotFound(err), errors.Is(err, ErrLeaseUnavailable):
		return nil
	case err != nil:
		return err
	}
	if lease.Annotations[changeUIDAnnotation] != string(run.change.UID) {
		return nil
	}
	return client.IgnoreNotFound(run.Delete(ctx, lease, client.Preconditions{UID: &lease.UID, ResourceVersion: &lease.ResourceVersion}))
}

func (run changeRun) stopAssignment(ctx context.Context, name string) (bool, error) {
	if run.change.Spec.KeepSeatWork {
		return false, nil
	}
	assignment, err := run.findAssignment(ctx, name)
	switch {
	case apierrors.IsNotFound(err):
		return false, nil
	case err != nil:
		return false, err
	case assignment.Status.Phase.Terminal():
		return false, nil
	case assignment.Spec.Cancel || assignment.DeletionTimestamp != nil:
		if assignment.Status.Reason == "StopUnconfirmed" {
			run.change.Status.Message = fmt.Sprintf("cannot stop Assignment %s: %s", name, assignment.Status.Message)
		}
		return true, nil
	}
	assignment.Spec.Cancel = true
	return true, run.Update(ctx, assignment)
}

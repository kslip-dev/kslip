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
	"fmt"
	"slices"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1 "github.com/tflynn3/slipway/api/v1alpha1"
)

func allTasksMerged(tasks []v1.ChangeTaskStatus) bool {
	return len(tasks) > 0 && !slices.ContainsFunc(tasks, func(task v1.ChangeTaskStatus) bool { return task.Commit == "" })
}

func (run changeRun) build(ctx context.Context) (ctrl.Result, error) {
	tasks := run.change.Status.Tasks
	builders := len(run.change.Status.BuilderSeats)
	first := slices.IndexFunc(tasks, func(task v1.ChangeTaskStatus) bool {
		return task.Phase != v1.ChangeTaskSucceeded || !task.LeaseReleased
	})
	if first == -1 {
		run.change.Status.Phase = v1.ChangeSucceeded
		run.change.Status.Reason = "Merged"
		run.change.Status.Message = "all task commits are on the base branch"
		return ctrl.Result{}, nil
	}
	start := first - first%builders
	end := min(start+builders, len(tasks))
	next := run.wait(renewInterval)
	leases := make([]LeaseStatus, end-first)
	for i := first; i < end; i++ {
		task := &tasks[i]
		if task.Phase == v1.ChangeTaskPending || task.Phase == v1.ChangeTaskSucceeded {
			continue
		}
		status, err := run.kube.RenewLease(ctx, run.leaseKey(task))
		if errors.Is(err, ErrLeaseUnavailable) {
			return run.stop("LeaseLost", err.Error()), nil
		}
		if err != nil {
			return ctrl.Result{}, err
		}
		leases[i-first] = status
	}
	for i := first; i < end; i++ {
		task := &tasks[i]
		if task.RetryAfter != nil && run.now.Before(task.RetryAfter.Time) {
			next.RequeueAfter = min(next.RequeueAfter, task.RetryAfter.Sub(run.now))
		}
		if task.MergeUntil != nil && run.now.Before(task.MergeUntil.Time) {
			next.RequeueAfter = min(next.RequeueAfter, task.MergeUntil.Sub(run.now))
		}
		updated, err := run.advanceTask(ctx, task, leases[i-first], int32(externalRebases+end-start-1))
		if errors.Is(err, errGitBusy) {
			next.RequeueAfter = min(next.RequeueAfter, retryAfterGitBusy)
			continue
		}
		if err != nil {
			return ctrl.Result{}, err
		}
		if run.change.Status.Phase == v1.ChangeStopping || updated {
			return ctrl.Result{RequeueAfter: time.Millisecond}, nil
		}
	}
	return next, nil
}

var (
	errAssignmentLost = errors.New("assignment lost")
	errChangeStopped  = errors.New("change is stopping")
)

func (run changeRun) checkActive(ctx context.Context) error {
	var current v1.Change
	if err := run.reader().Get(ctx, client.ObjectKeyFromObject(run.change), &current); err != nil {
		return err
	}
	if current.UID != run.change.UID || current.Spec.Cancel || current.DeletionTimestamp != nil ||
		current.Status.Phase == v1.ChangeStopping || current.Status.Phase.Terminal() ||
		current.Status.Deadline != nil && !time.Now().Before(current.Status.Deadline.Time) {
		return errChangeStopped
	}
	return nil
}

func (run changeRun) leaseKey(task *v1.ChangeTaskStatus) LeaseKey {
	return LeaseKey{Namespace: run.change.Namespace, Name: task.Lease, Holder: task.Lease, UID: task.LeaseUID}
}

func (run changeRun) progressTask(ctx context.Context, task *v1.ChangeTaskStatus, lease LeaseStatus, rebaseBudget int32) (bool, error) {
	switch task.Phase {
	case v1.ChangeTaskPending:
		return run.acquire(ctx, task, run.leaseKey(task))
	case v1.ChangeTaskWaitingForLease:
		if !lease.Held {
			return false, nil
		}
		task.Phase = v1.ChangeTaskBuilding
		return true, nil
	case v1.ChangeTaskBuilding, v1.ChangeTaskRebasing:
		if task.AssignmentUID == "" && !lease.Held {
			return false, nil
		}
		return run.dispatchTask(ctx, task)
	case v1.ChangeTaskWaitingToMerge:
		if !lease.MergeReady {
			return false, nil
		}
		task.Phase = v1.ChangeTaskMerging
		return true, nil
	case v1.ChangeTaskMerging:
		if task.MergeCommit == "" && !lease.MergeReady {
			return false, nil
		}
		return run.merge(ctx, task, rebaseBudget)
	case v1.ChangeTaskSucceeded:
		if task.LeaseReleased {
			return false, nil
		}
		if err := run.releaseTaskLease(ctx, task); err != nil {
			return false, err
		}
		task.LeaseReleased = true
		return true, nil
	default:
		return false, fmt.Errorf("unknown Change task phase %q", task.Phase)
	}
}

func (run changeRun) advanceTask(ctx context.Context, task *v1.ChangeTaskStatus, lease LeaseStatus, rebaseBudget int32) (bool, error) {
	updated, err := run.progressTask(ctx, task, lease, rebaseBudget)
	switch {
	case errors.Is(err, errChangeStopped):
		return true, nil
	case errors.Is(err, errAssignmentLost):
		run.stop("AssignmentLost", err.Error())
		return true, nil
	case errors.Is(err, ErrLeaseUnavailable):
		run.stop("LeaseLost", err.Error())
		return true, nil
	case apierrors.IsInvalid(err):
		run.stop("InvalidTask", err.Error())
		return true, nil
	default:
		return updated, err
	}
}

func (run changeRun) acquire(ctx context.Context, task *v1.ChangeTaskStatus, key LeaseKey) (bool, error) {
	if err := run.checkActive(ctx); err != nil {
		return false, err
	}
	if err := run.kube.AcquireLease(ctx, LeaseRequest{
		Key: key, Repository: run.repository, Reads: task.Plan.Reads, Writes: task.Plan.Writes, Annotations: run.annotations(),
	}); err != nil {
		return false, err
	}
	lease, err := run.kube.ownedLease(ctx, key)
	if err != nil {
		return false, err
	}
	if lease.Annotations[changeUIDAnnotation] != string(run.change.UID) {
		return false, leaseError(key, "belongs to another Change")
	}
	task.LeaseUID = lease.UID
	task.Phase = v1.ChangeTaskWaitingForLease
	return true, nil
}

func (run changeRun) dispatchTask(ctx context.Context, task *v1.ChangeTaskStatus) (bool, error) {
	assignment, err := run.ensureAssignment(ctx, assignmentName(task), task.Builder, run.taskPrompt(task), &task.AssignmentUID)
	if err != nil {
		return false, err
	}
	if reason, message := assignmentFailure(assignment); reason != "" {
		run.stop(reason, fmt.Sprintf("%s: %s", task.Lease, message))
		return true, nil
	}
	if assignment.Status.Phase != v1.AssignmentSucceeded {
		return false, nil
	}
	task.Phase = v1.ChangeTaskWaitingToMerge
	return true, nil
}

func (run changeRun) taskPrompt(task *v1.ChangeTaskStatus) string {
	spec := run.change.Spec
	if task.Phase == v1.ChangeTaskRebasing {
		return fmt.Sprintf("Rebase this task. Fetch the base and the pushed task branch. Check out the task branch if needed, "+
			"rebase it onto the base commit, and push the rebased task branch with force-with-lease.\n"+
			"Repository: %s\nBase branch: %s\nTask branch: %s\nBase commit: %s",
			spec.Repository, spec.BaseBranch, task.Branch, task.RebaseBase)
	}
	return fmt.Sprintf("Build this task. Start the task branch from the remote base. Commit the work and push the task branch.\n"+
		"Repository: %s\nBase branch: %s\nTask branch: %s\nWrite paths: %s\nRead paths: %s\nInstructions:\n%s",
		spec.Repository, spec.BaseBranch, task.Branch, pathList(task.Plan.Writes), pathList(task.Plan.Reads), task.Plan.Instructions)
}

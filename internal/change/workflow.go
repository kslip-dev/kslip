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
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"
	"k8s.io/apimachinery/pkg/util/validation"

	slipwayv1alpha1 "github.com/tflynn3/slipway/api/v1alpha1"
	"github.com/tflynn3/slipway/internal/kagent"
	"github.com/tflynn3/slipway/internal/pathset"
	"github.com/tflynn3/slipway/internal/seat"
)

const (
	maxTasks         = 32
	maxPaths         = 64
	maxPatternLength = 256
	maxInstructions  = 16 * 1024
	minRebaseBudget  = 3
	renewInterval    = time.Minute
	initialLeaseWait = 15 * time.Second
	maxHistoryEvents = 40_000
	maxHistoryBytes  = 40 << 20
	defaultTimeout   = 45 * time.Minute
	maxTimeout       = 2 * time.Hour
)

type changeRun struct {
	input      Input
	repository string
	runID      string
	seats      *seat.Client
	version    workflow.Version
}

func (run changeRun) legacy() bool {
	return run.version == workflow.DefaultVersion
}

// Workflow plans a change, runs one task at a time on each builder, and
// advances the base branch as the tasks' leases become ready.
func Workflow(parent workflow.Context, input Input) (Result, error) {
	// Existing histories use their original repository key, rebase budget,
	// and detached dispatch behavior.
	version := workflow.GetVersion(parent, "change-recovery", workflow.DefaultVersion, 2)
	repository, err := validateInput(input, version == workflow.DefaultVersion)
	if err != nil {
		return Result{}, temporal.NewNonRetryableApplicationError(err.Error(), "InvalidChange", err)
	}
	timeout := defaultTimeout
	if input.Timeout != "" {
		timeout, err = time.ParseDuration(input.Timeout)
		if err != nil || timeout <= 0 || timeout > maxTimeout {
			message := fmt.Sprintf("timeout must be a positive Go duration of at most %s", maxTimeout)
			return Result{}, temporal.NewNonRetryableApplicationError(message, "InvalidChange", err)
		}
	}
	ctx, cancel := workflow.WithCancel(kubernetesActivities(parent))
	defer cancel()
	timedOut := false
	workflow.Go(ctx, func(ctx workflow.Context) {
		if workflow.Sleep(ctx, timeout) == nil {
			timedOut = true
			cancel()
		}
	})
	historyLimit := false
	if version != workflow.DefaultVersion {
		workflow.Go(ctx, func(ctx workflow.Context) {
			info := workflow.GetInfo(ctx)
			// Reuse Workflow Task wakeups to check the recorded history size.
			if workflow.Await(ctx, func() bool { return historyNearLimit(info, version) }) == nil {
				historyLimit = true
				cancel()
			}
		})
	}

	run := changeRun{
		input:      input,
		repository: repository,
		runID:      workflow.GetInfo(ctx).WorkflowExecution.RunID,
		seats:      seat.NewClient(ctx),
		version:    version,
	}
	result, err := run.execute(ctx)
	if err == nil && (version >= 2 || !timedOut && !historyLimit && parent.Err() == nil) {
		return result, nil
	}
	// Temporal serializes either a workflow's result or its error. Keep the
	// completed tasks in the failure details, with gaps removed in plan order.
	result.Tasks = slices.DeleteFunc(result.Tasks, func(task TaskResult) bool { return task.Commit == "" })
	switch {
	case parent.Err() != nil:
		if err == nil {
			err = parent.Err()
		}
		return Result{}, temporal.NewCanceledError(result, err.Error())
	case timedOut:
		message := fmt.Sprintf("the change exceeded its %s time limit", timeout)
		return Result{}, changeFailure(message, "ChangeTimedOut", err, result)
	case historyLimit:
		return Result{}, changeFailure("the change reached its workflow history limit", "ChangeHistoryLimit", err, result)
	case len(result.Tasks) > 0:
		return Result{}, changeFailure(err.Error(), "ChangeFailed", nil, result)
	default:
		return Result{}, err
	}
}

func historyNearLimit(info *workflow.Info, version workflow.Version) bool {
	if version == 1 {
		return info.GetContinueAsNewSuggested()
	}
	// Leave room below the server defaults for seat and lease cleanup.
	return info.GetCurrentHistoryLength() >= maxHistoryEvents || info.GetCurrentHistorySize() >= maxHistoryBytes
}

func changeFailure(message, kind string, cause error, result Result) error {
	// The worker classifies any error wrapping a CanceledError as a workflow
	// cancellation, including cancellation of work after an internal deadline.
	if temporal.IsCanceledError(cause) {
		cause = errors.New(cause.Error())
	}
	return temporal.NewNonRetryableApplicationError(message, kind, cause, result)
}

func (run changeRun) execute(ctx workflow.Context) (Result, error) {
	var seats Seats
	if err := workflow.ExecuteActivity(ctx, ResolveSeatsActivity, run.input).Get(ctx, &seats); err != nil {
		return Result{}, fmt.Errorf("find seats for the change: %w", err)
	}
	if len(seats.Builders) == 0 {
		return Result{}, errors.New("the change has no builder seats")
	}
	prompt := fmt.Sprintf("Plan this change. Return a structured plan of tasks with instructions, writes and reads.\n"+
		"Repository: %s\nBase branch: %s\nRequest:\n%s", run.input.Repository, run.input.BaseBranch, run.input.Request)
	outcome, err := run.assign(ctx, seats.Planner, prompt)
	if err != nil {
		return Result{}, fmt.Errorf("plan the change: %w", err)
	}
	plan, err := readPlan(outcome)
	if err != nil {
		return Result{}, temporal.NewNonRetryableApplicationError(err.Error(), "InvalidPlan", err)
	}

	result := Result{Tasks: make([]TaskResult, len(plan.Tasks))}
	for first := 0; first < len(plan.Tasks); first += len(seats.Builders) {
		last := min(first+len(seats.Builders), len(plan.Tasks))
		if err := run.wave(ctx, first, plan.Tasks[first:last], seats.Builders, result.Tasks[first:last]); err != nil {
			return result, err
		}
	}
	return result, nil
}

func kubernetesActivities(ctx workflow.Context) workflow.Context {
	return workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
		StartToCloseTimeout:    8 * time.Second,
		ScheduleToCloseTimeout: 3 * time.Minute,
		WaitForCancellation:    true,
		RetryPolicy: &temporal.RetryPolicy{
			InitialInterval: time.Second,
			MaximumInterval: 10 * time.Second,
		},
	})
}

// wave acquires leases in plan order, then gives each task its own builder.
// The builder stays with that task until it finishes or its lease is lost.
func (run changeRun) wave(ctx workflow.Context, first int, tasks []Task, builders []seat.Seat, results []TaskResult) error {
	ctx, cancel := workflow.WithCancel(ctx)
	defer cancel()

	wait := workflow.NewWaitGroup(ctx)
	// Allow for a fast-forward by each peer and keep headroom for other writers.
	rebaseBudget := minRebaseBudget
	if !run.legacy() {
		rebaseBudget += len(tasks) - 1
	}
	var failed error
	for index, task := range tasks {
		if ctx.Err() != nil {
			break
		}
		number := first + index + 1
		name := fmt.Sprintf("change-%s-%02d", run.runID, number)
		key := LeaseKey{Namespace: run.input.Namespace, Name: name, Holder: name}
		branch := fmt.Sprintf("slipway/%s-%02d", run.runID, number)
		request := LeaseRequest{Key: key, Repository: run.repository, Task: task}

		// Acquire can create the lease and lose its response, so cleanup also
		// runs on an acquisition error.
		err := workflow.ExecuteActivity(ctx, AcquireLeaseActivity, request).Get(ctx, nil)
		if err != nil {
			if failed == nil {
				failed = fmt.Errorf("acquire the lease for task %d: %w", number, err)
			}
			cancel()
			failed = errors.Join(failed, releaseLease(ctx, key))
			break
		}

		wait.Add(1)
		workflow.Go(ctx, func(ctx workflow.Context) {
			defer wait.Done()
			result, err := run.build(ctx, builders[index], key, branch, task, rebaseBudget)
			results[index] = result
			if err != nil {
				if failed == nil {
					failed = fmt.Errorf("task %d: %w", number, err)
				} else if stopErr := seat.StopFailure(err); stopErr != nil {
					failed = errors.Join(failed, fmt.Errorf("stop the seat for task %d: %w", number, stopErr))
				}
				cancel()
			}
		})
	}

	// Wait for every task's release even when another task has failed or the
	// caller canceled the change.
	cleanup, stop := workflow.NewDisconnectedContext(ctx)
	defer stop()
	wait.Wait(cleanup)
	if failed != nil {
		return failed
	}
	if run.version >= 2 && !slices.ContainsFunc(results, func(result TaskResult) bool { return result.Commit == "" }) {
		return nil
	}
	return ctx.Err()
}

func (run changeRun) build(
	ctx workflow.Context, builder seat.Seat, key LeaseKey, branch string, task Task, rebaseBudget int,
) (result TaskResult, err error) {
	ctx, cancel := workflow.WithCancel(ctx)
	renewCtx, stopRenewing := ctx, func() {}
	if !run.legacy() {
		// Keep the lease while a canceled task drains its seat or merge.
		renewCtx, stopRenewing = workflow.NewDisconnectedContext(ctx)
	}
	defer func() {
		cancel()
		stopRenewing()
		err = errors.Join(err, releaseLease(ctx, key))
	}()

	var lease LeaseStatus
	var renewalError error
	workflow.Go(renewCtx, func(ctx workflow.Context) {
		renewalError = run.renewLease(ctx, key, &lease)
		if renewalError != nil {
			cancel()
		}
	})

	merge := MergeInput{Repository: run.input.Repository, BaseBranch: run.input.BaseBranch, TaskBranch: branch, Lease: key}
	result, err = run.buildAndMerge(ctx, builder, &lease, merge, task, rebaseBudget)
	if result.Commit == "" && renewalError != nil {
		return TaskResult{}, errors.Join(renewalError, seat.StopFailure(err))
	}
	return result, err
}

// renewLease publishes the status the controller reports while keeping the
// task's lease alive during a seat assignment or merge.
func (run changeRun) renewLease(ctx workflow.Context, key LeaseKey, current *LeaseStatus) error {
	first := true
	for {
		var status LeaseStatus
		if err := workflow.ExecuteActivity(ctx, RenewLeaseActivity, key).Get(ctx, &status); err != nil {
			if ctx.Err() != nil {
				return nil
			}
			return fmt.Errorf("renew lease %q: %w", key.Name, err)
		}
		*current = status
		interval := renewInterval
		// A newly created lease may still be waiting for its first reconcile.
		if run.version < 2 || first && !status.Held {
			interval = initialLeaseWait
		}
		first = false
		if err := workflow.Sleep(ctx, interval); err != nil {
			return nil
		}
	}
}

func releaseLease(ctx workflow.Context, key LeaseKey) error {
	cleanup, cancel := workflow.NewDisconnectedContext(ctx)
	defer cancel()
	if err := workflow.ExecuteActivity(cleanup, ReleaseLeaseActivity, key).Get(cleanup, nil); err != nil {
		return fmt.Errorf("release lease %q: %w", key.Name, err)
	}
	return nil
}

func (run changeRun) buildAndMerge(
	ctx workflow.Context, builder seat.Seat, lease *LeaseStatus, merge MergeInput, task Task, rebaseBudget int,
) (TaskResult, error) {
	if err := workflow.Await(ctx, func() bool { return lease.Held }); err != nil {
		return TaskResult{}, err
	}
	prompt := fmt.Sprintf("Build this task. Start the task branch from the remote base. Commit the work and push the task branch.\n"+
		"Repository: %s\nBase branch: %s\nTask branch: %s\nWrite paths: %s\nRead paths: %s\nInstructions:\n%s",
		merge.Repository, merge.BaseBranch, merge.TaskBranch, pathList(task.Writes), pathList(task.Reads), task.Instructions)
	if _, err := run.assign(ctx, builder, prompt); err != nil {
		return TaskResult{}, fmt.Errorf("build: %w", err)
	}

	for rebases := 0; ; rebases++ {
		if err := workflow.Await(ctx, func() bool { return lease.Held && lease.MergeReady }); err != nil {
			return TaskResult{}, err
		}
		merged, err := mergeBranch(ctx, merge)
		if err != nil {
			return TaskResult{}, err
		}
		if !merged.Moved {
			return TaskResult{Branch: merge.TaskBranch, Commit: merged.Commit}, nil
		}
		if rebases == rebaseBudget {
			return TaskResult{}, fmt.Errorf("the base branch still needs a rebase after %d attempts", rebaseBudget)
		}
		if err := run.rebase(ctx, builder, merge, merged.BaseCommit); err != nil {
			return TaskResult{}, err
		}
	}
}

func mergeBranch(ctx workflow.Context, merge MergeInput) (MergeResult, error) {
	if err := ctx.Err(); err != nil {
		return MergeResult{}, err
	}
	ctx = workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
		StartToCloseTimeout:    2 * time.Minute,
		ScheduleToCloseTimeout: 5 * time.Minute,
		// Cancel queued attempts and retries. Wait for an active attempt so
		// it can report a push that reached the remote.
		WaitForCancellation: true,
		RetryPolicy: &temporal.RetryPolicy{
			InitialInterval: time.Second,
			MaximumInterval: 15 * time.Second,
		},
	})
	var merged MergeResult
	if err := workflow.ExecuteActivity(ctx, MergeActivity, merge).Get(ctx, &merged); err != nil {
		return MergeResult{}, fmt.Errorf("merge branch %q: %w", merge.TaskBranch, err)
	}
	return merged, nil
}

func (run changeRun) rebase(ctx workflow.Context, builder seat.Seat, merge MergeInput, baseCommit string) error {
	prompt := fmt.Sprintf("Rebase this task. Fetch the base, rebase the task branch onto the base commit, "+
		"and push the rebased task branch with force-with-lease.\n"+
		"Repository: %s\nBase branch: %s\nTask branch: %s\nBase commit: %s",
		merge.Repository, merge.BaseBranch, merge.TaskBranch, baseCommit)
	if _, err := run.assign(ctx, builder, prompt); err != nil {
		return fmt.Errorf("rebase: %w", err)
	}
	return nil
}

func (run changeRun) assign(ctx workflow.Context, target seat.Seat, prompt string) (seat.Outcome, error) {
	assign := run.seats.AssignOwned
	if run.legacy() || run.input.KeepSeatWork {
		assign = run.seats.Assign
	}
	outcome, err := assign(ctx, target, prompt)
	switch {
	case err != nil:
		return seat.Outcome{}, err
	case outcome.Failure != "":
		return seat.Outcome{}, fmt.Errorf("seat %s/%s: %s", target.Namespace, target.Claim, outcome.Failure)
	case outcome.State != kagent.TaskCompleted:
		return seat.Outcome{}, fmt.Errorf("seat %s/%s ended the assignment in state %q", target.Namespace, target.Claim, outcome.State)
	default:
		return outcome, nil
	}
}

func pathList(patterns []slipwayv1alpha1.PathPattern) string {
	values := make([]string, len(patterns))
	for i, pattern := range patterns {
		values[i] = string(pattern)
	}
	return strings.Join(values, ", ")
}

func validateInput(input Input, legacy bool) (string, error) {
	for _, name := range []struct {
		field string
		value string
		check func(string) []string
	}{
		{"namespace", input.Namespace, validation.IsDNS1123Label},
		{"agentSet", input.AgentSet, validation.IsDNS1123Subdomain},
		{"plannerGroup", input.PlannerGroup, validation.IsDNS1123Label},
		{"builderGroup", input.BuilderGroup, validation.IsDNS1123Label},
	} {
		if problems := name.check(name.value); len(problems) > 0 {
			return "", fmt.Errorf("%s: %s", name.field, strings.Join(problems, ", "))
		}
	}
	if strings.TrimSpace(input.Request) == "" {
		return "", errors.New("request is empty")
	}
	if err := ValidateBranch(input.BaseBranch); err != nil {
		return "", fmt.Errorf("base branch: %w", err)
	}
	return repositoryKey(input.Repository, legacy)
}

func readPlan(outcome seat.Outcome) (Plan, error) {
	data := []byte(outcome.Data)
	if len(data) == 0 {
		data = []byte(outcome.Text)
	}
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	var plan Plan
	if err := decoder.Decode(&plan); err != nil {
		return Plan{}, fmt.Errorf("read the planner's task plan: %w", err)
	}
	if err := decoder.Decode(new(any)); !errors.Is(err, io.EOF) {
		return Plan{}, errors.New("the planner's response contains data after the task plan")
	}
	if len(plan.Tasks) == 0 || len(plan.Tasks) > maxTasks {
		return Plan{}, fmt.Errorf("the plan must contain between 1 and %d tasks", maxTasks)
	}
	for index, task := range plan.Tasks {
		if err := validateTask(task); err != nil {
			return Plan{}, fmt.Errorf("invalid plan task %d: %w", index+1, err)
		}
	}
	return plan, nil
}

func validateTask(task Task) error {
	if strings.TrimSpace(task.Instructions) == "" || utf8.RuneCountInString(task.Instructions) > maxInstructions {
		return fmt.Errorf("instructions must contain between 1 and %d characters", maxInstructions)
	}
	if len(task.Writes) == 0 || len(task.Writes) > maxPaths || len(task.Reads) > maxPaths {
		return fmt.Errorf("each task needs 1 to %d write paths and up to %d read paths", maxPaths, maxPaths)
	}
	for _, group := range [][]slipwayv1alpha1.PathPattern{task.Writes, task.Reads} {
		for _, pattern := range group {
			value := string(pattern)
			if utf8.RuneCountInString(value) > maxPatternLength {
				return fmt.Errorf("path pattern is longer than %d characters", maxPatternLength)
			}
			if _, err := pathset.Parse(value); err != nil {
				return err
			}
		}
	}
	return nil
}

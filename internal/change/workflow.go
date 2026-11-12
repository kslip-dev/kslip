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
	maxTasks          = 32
	maxPaths          = 64
	maxPatternLength  = 256
	maxInstructions   = 16 * 1024
	maxRebases        = 3
	renewInterval     = 15 * time.Second
	maxChangeDuration = 45 * time.Minute
)

type changeRun struct {
	input      Input
	repository string
	runID      string
	seats      *seat.Client
}

// Workflow plans a change, runs one task at a time on each builder, and
// advances the base branch as the tasks' leases become ready.
func Workflow(ctx workflow.Context, input Input) (result Result, err error) {
	repository, err := validateInput(input)
	if err != nil {
		return Result{}, temporal.NewNonRetryableApplicationError(err.Error(), "InvalidChange", err)
	}
	ctx, cancel := workflow.WithCancel(kubernetesActivities(ctx))
	timedOut := false
	workflow.Go(ctx, func(ctx workflow.Context) {
		if workflow.Sleep(ctx, maxChangeDuration) == nil {
			timedOut = true
			cancel()
		}
	})
	defer func() {
		cancel()
		if timedOut {
			message := fmt.Sprintf("the change exceeded its %s time limit", maxChangeDuration)
			err = temporal.NewNonRetryableApplicationError(message, "ChangeTimedOut", err)
		}
	}()

	run := changeRun{
		input:      input,
		repository: repository,
		runID:      workflow.GetInfo(ctx).WorkflowExecution.RunID,
		seats:      seat.NewClient(ctx),
	}
	return run.execute(ctx)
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
			return Result{}, err
		}
	}
	return result, nil
}

func kubernetesActivities(ctx workflow.Context) workflow.Context {
	return workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
		StartToCloseTimeout:    8 * time.Second,
		ScheduleToCloseTimeout: 25 * time.Second,
		WaitForCancellation:    true,
		RetryPolicy: &temporal.RetryPolicy{
			InitialInterval: time.Second,
			MaximumInterval: 4 * time.Second,
		},
	})
}

// wave acquires leases in plan order, then gives each task its own builder.
// The builder stays with that task until it finishes or its lease is lost.
func (run changeRun) wave(ctx workflow.Context, first int, tasks []Task, builders []seat.Seat, results []TaskResult) error {
	ctx, cancel := workflow.WithCancel(ctx)
	defer cancel()

	wait := workflow.NewWaitGroup(ctx)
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
			result, err := run.build(ctx, builders[index], key, branch, task)
			if err != nil {
				if failed == nil {
					failed = fmt.Errorf("task %d: %w", number, err)
				}
				cancel()
				return
			}
			results[index] = result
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
	return ctx.Err()
}

func (run changeRun) build(
	ctx workflow.Context, builder seat.Seat, key LeaseKey, branch string, task Task,
) (result TaskResult, err error) {
	ctx, cancel := workflow.WithCancel(ctx)
	defer func() {
		cancel()
		err = errors.Join(err, releaseLease(ctx, key))
	}()

	var lease LeaseStatus
	var renewalError error
	workflow.Go(ctx, func(ctx workflow.Context) {
		renewalError = renewLease(ctx, key, &lease)
		if renewalError != nil {
			cancel()
		}
	})

	merge := MergeInput{Repository: run.input.Repository, BaseBranch: run.input.BaseBranch, TaskBranch: branch, Lease: key}
	result, err = run.buildAndMerge(ctx, builder, &lease, merge, task)
	if renewalError != nil {
		return TaskResult{}, renewalError
	}
	return result, err
}

// renewLease publishes the status the controller reports while keeping the
// task's lease alive during a seat assignment or merge.
func renewLease(ctx workflow.Context, key LeaseKey, current *LeaseStatus) error {
	for {
		var status LeaseStatus
		if err := workflow.ExecuteActivity(ctx, RenewLeaseActivity, key).Get(ctx, &status); err != nil {
			if ctx.Err() != nil {
				return nil
			}
			return fmt.Errorf("renew lease %q: %w", key.Name, err)
		}
		*current = status
		if err := workflow.Sleep(ctx, renewInterval); err != nil {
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
	ctx workflow.Context, builder seat.Seat, lease *LeaseStatus, merge MergeInput, task Task,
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
		if rebases == maxRebases {
			return TaskResult{}, fmt.Errorf("the base branch still needs a rebase after %d attempts", maxRebases)
		}
		if err := run.rebase(ctx, builder, merge, merged.BaseCommit); err != nil {
			return TaskResult{}, err
		}
	}
}

func mergeBranch(ctx workflow.Context, merge MergeInput) (MergeResult, error) {
	ctx = workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
		StartToCloseTimeout:    2 * time.Minute,
		ScheduleToCloseTimeout: 5 * time.Minute,
		// Keep the lease until a merge that may have reached the remote ends.
		WaitForCancellation: true,
		RetryPolicy: &temporal.RetryPolicy{
			InitialInterval: time.Second,
			MaximumInterval: 5 * time.Second,
			MaximumAttempts: 7,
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
	outcome, err := run.seats.Assign(ctx, target, prompt)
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

func validateInput(input Input) (string, error) {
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
	return RepositoryKey(input.Repository)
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

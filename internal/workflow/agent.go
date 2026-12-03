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
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"time"

	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1 "github.com/kslip-dev/kslip/api/v1alpha1"
	"github.com/kslip-dev/kslip/internal/seat"
)

const (
	workflowStopUnconfirmed = "StopUnconfirmed"
	waitingForAgentSet      = "WaitingForAgentSet"
	waitingForSeat          = "WaitingForSeat"
	maxPromptBytes          = 48 << 10
)

type seatSelection struct {
	groups *seat.GroupSeats
}

func (s runState) advanceAgent(
	ctx context.Context, seats *seatSelection, spec v1.WorkflowStep, step *v1.WorkflowStepStatus, contract stepContract,
) (bool, error) {
	if step.AssignmentName == "" {
		if step.ReadyAt == nil {
			step.ReadyAt = new(metav1.NewMicroTime(time.Now()))
		}
		return s.selectSeat(ctx, seats, spec, step)
	}
	inputs, err := resolveInputs(spec, s.stored.Steps)
	if err != nil {
		return s.fail(step, "InvalidInputs", err), nil
	}
	work, err := s.assignment(ctx, step)
	switch {
	case errors.Is(err, errForeignAssignment):
		return s.fail(step, "AssignmentLost", err), nil
	case apierrors.IsNotFound(err) && step.AssignmentUID != "":
		return s.fail(step, "AssignmentLost", fmt.Errorf("assignment %q disappeared", step.AssignmentName)), nil
	case apierrors.IsNotFound(err):
		return s.createAssignment(ctx, spec, step, inputs)
	case err != nil:
		return false, err
	}
	if err := s.checkAssignment(spec, step, inputs, work); err != nil {
		return s.fail(step, "AssignmentLost", err), nil
	}
	step.AssignmentUID = work.UID
	if !work.Status.Phase.Terminal() {
		step.Phase = v1.WorkflowStepRunning
		step.Reason = work.Status.Reason
		step.Message = message(work.Status.Message)
		return false, nil
	}
	if work.Status.Phase != v1.AssignmentSucceeded {
		reason := work.Status.Reason
		if reason == "" {
			reason = string(work.Status.Phase)
		}
		detail := errors.New(reason)
		if work.Status.Message != "" {
			detail = fmt.Errorf("%s: %s", reason, work.Status.Message)
		}
		return s.fail(step, "AssignmentFailed", detail), nil
	}
	return s.finishAgent(step, contract, inputs, work.Status), nil
}

func (s runState) selectSeat(
	ctx context.Context, seats *seatSelection, spec v1.WorkflowStep, step *v1.WorkflowStepStatus,
) (bool, error) {
	if seats.groups == nil {
		key := client.ObjectKey{Namespace: s.run.Namespace, Name: s.run.Spec.AgentSet}
		groups, err := seat.LoadGroupSeats(ctx, s.reader(), key)
		if apierrors.IsNotFound(err) {
			step.Reason = waitingForAgentSet
			return false, nil
		}
		if err != nil {
			return false, err
		}
		seats.groups = groups
	}
	claims, err := seats.groups.Bound(spec.Agent.Group)
	if errors.Is(err, seat.ErrGroupMissing) {
		return s.fail(step, "InvalidGroup", err), nil
	}
	if err != nil {
		return false, err
	}
	claim, err := seat.SelectIdle(ctx, s.reader(), s.queueCache, claims, s.seatReserved)
	if err != nil {
		return false, err
	}
	if claim == "" {
		step.Reason = waitingForSeat
		return false, nil
	}
	key := s.childKey("assignment", step.Name)
	deadline := time.Until(s.run.Status.Deadline.Time)
	if deadline <= 0 {
		return false, errRunStopping
	}
	step.ClaimName = claim
	step.AssignmentName = key.Name
	step.AssignmentDeadlineSeconds = min(int32(maxTimeout/time.Second), max(1, int32(deadline/time.Second)))
	step.Phase = v1.WorkflowStepDispatching
	step.Reason = ""
	return true, nil
}

func (s runState) seatReserved(claim string) bool {
	return slices.ContainsFunc(s.run.Status.Steps, func(step v1.WorkflowStepStatus) bool {
		return step.ClaimName == claim &&
			(step.Phase == v1.WorkflowStepDispatching || step.Phase == v1.WorkflowStepRunning)
	})
}

var errForeignAssignment = errors.New("assignment identity has changed")

func (s runState) assignment(ctx context.Context, step *v1.WorkflowStepStatus) (*v1.Assignment, error) {
	work := &v1.Assignment{}
	key := client.ObjectKey{Namespace: s.run.Namespace, Name: step.AssignmentName}
	if err := s.reader().Get(ctx, key, work); err != nil {
		return nil, err
	}
	if !metav1.IsControlledBy(work, s.run) || step.AssignmentUID != "" && work.UID != step.AssignmentUID {
		return nil, fmt.Errorf("assignment %q: %w", work.Name, errForeignAssignment)
	}
	return work, nil
}

func (s runState) createAssignment(
	ctx context.Context, spec v1.WorkflowStep, step *v1.WorkflowStepStatus, inputs map[string]any,
) (bool, error) {
	intent, err := s.assignmentSpec(spec, step, inputs)
	if err != nil {
		return s.fail(step, "InvalidInputs", err), nil
	}
	if err := s.checkActive(ctx); err != nil {
		return false, err
	}
	work := &v1.Assignment{Spec: intent}
	work.Namespace = s.run.Namespace
	work.Name = step.AssignmentName
	work.OwnerReferences = []metav1.OwnerReference{s.owner()}
	if step.ReadyAt != nil {
		work.Annotations = map[string]string{seat.WorkflowStepReadyAtAnnotation: step.ReadyAt.UTC().Format(time.RFC3339Nano)}
	}
	err = s.Create(ctx, work)
	if apierrors.IsAlreadyExists(err) {
		return true, nil
	}
	if err != nil {
		return false, err
	}
	step.AssignmentUID = work.UID
	step.Phase = v1.WorkflowStepRunning
	return true, nil
}

func (s runState) checkAssignment(
	spec v1.WorkflowStep, step *v1.WorkflowStepStatus, inputs map[string]any, work *v1.Assignment,
) error {
	intent, err := s.assignmentSpec(spec, step, inputs)
	if err != nil {
		return err
	}
	observed := work.Spec
	observed.Cancel = false
	observed.InputTimeoutSeconds = nil
	if !equality.Semantic.DeepEqual(intent, observed) {
		return fmt.Errorf("assignment %q does not match the saved intent", work.Name)
	}
	return nil
}

func (s runState) assignmentSpec(
	spec v1.WorkflowStep, step *v1.WorkflowStepStatus, inputs map[string]any,
) (v1.AssignmentSpec, error) {
	instructions := spec.Agent.Instructions
	if s.run.Status.BaseCommit != "" {
		instructions += "\n\nBuild on the exact base commit: " + s.run.Status.BaseCommit
	}
	prompt, err := agentPrompt(instructions, s.run.Name, string(s.run.UID), inputs)
	return v1.AssignmentSpec{
		ClaimName: step.ClaimName, Text: prompt, CancelOnWait: true, DeadlineSeconds: new(step.AssignmentDeadlineSeconds),
	}, err
}

func agentPrompt(instructions, runName, runUID string, inputs map[string]any) (string, error) {
	payload, err := json.Marshal(map[string]any{
		"run": map[string]string{"name": runName, "uid": runUID}, inputsFieldKey: inputs,
	})
	if err != nil {
		return "", err
	}
	prompt := instructions + "\n\nWorkflow context (JSON):\n" + string(payload)
	if len(prompt) > maxPromptBytes {
		return "", fmt.Errorf("workflow prompt exceeds %d bytes", maxPromptBytes)
	}
	return prompt, nil
}

func (s runState) finishAgent(
	step *v1.WorkflowStepStatus, contract stepContract, inputs map[string]any, status v1.AssignmentStatus,
) bool {
	output, plain, err := readAgentResult(status, contract)
	step.Output, step.Text = output, plain
	if err != nil {
		return s.fail(step, "InvalidResult", err)
	}
	if err := contract.evaluate(inputs, output); err != nil {
		if errors.Is(err, errGateRejected) {
			if output != nil && len(output.Raw) > 0 {
				err = fmt.Errorf("%w: %s", errGateRejected, string(output.Raw))
			}
			return s.fail(step, "GateRejected", err)
		}
		return s.fail(step, "InvalidResult", err)
	}
	step.Phase = v1.WorkflowStepSucceeded
	step.Reason = "Completed"
	step.Message = ""
	return true
}

func (s runState) stopAssignment(ctx context.Context, step *v1.WorkflowStepStatus) (bool, error) {
	if step.AssignmentName == "" || step.Phase == v1.WorkflowStepSucceeded {
		return false, nil
	}
	work, err := s.assignment(ctx, step)
	switch {
	case apierrors.IsNotFound(err), errors.Is(err, errForeignAssignment):
		return false, nil
	case err != nil:
		return false, err
	case work.Status.Phase.Terminal():
		return false, nil
	}
	step.Message = "waiting for Assignment to stop"
	if work.Status.Reason == workflowStopUnconfirmed {
		step.Message = message(work.Status.Message)
		return true, nil
	}
	if work.Spec.Cancel || work.DeletionTimestamp != nil {
		return true, nil
	}
	work.Spec.Cancel = true
	return true, s.Update(ctx, work)
}

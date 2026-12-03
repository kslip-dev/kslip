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

package backlog

import (
	"strings"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	v1 "github.com/kslip-dev/kslip/api/v1alpha1"
)

func attemptsWithReasons(reasons ...string) []v1.WorkflowBacklogAttempt {
	out := make([]v1.WorkflowBacklogAttempt, len(reasons))
	for i, r := range reasons {
		out[i] = v1.WorkflowBacklogAttempt{Reason: r}
	}
	return out
}

func TestWithinRepairBudget(t *testing.T) {
	const (
		ver  = "VerificationRejected"
		gate = "GateRejected"
		adv  = "TargetAdvanced"
	)
	cases := []struct {
		name     string
		attempts []v1.WorkflowBacklogAttempt
		repairs  int32
		want     bool
	}{
		{"first rejection retries", attemptsWithReasons(ver), 3, true},
		{"budget counts rejections", attemptsWithReasons(ver, gate, ver), 3, true},
		{"rejections exhaust the budget", attemptsWithReasons(ver, gate, ver, gate), 3, false},
		// Before: these two TargetAdvanced attempts spent half the budget, so two real
		// rejections later the item paused. Now they draw on their own allowance.
		{"target advances do not spend repairs", attemptsWithReasons(adv, adv, ver, gate, ver), 3, true},
		{"target advance allowance is bounded", attemptsWithReasons(adv, adv, adv, adv, adv, adv, adv), 3, false},
		{"six target advances still allowed", attemptsWithReasons(adv, adv, adv, adv, adv, adv), 3, true},
		{"zero repairs means no retries", attemptsWithReasons(ver), 0, false},
		{"zero repairs: no target-advanced retries either", attemptsWithReasons(adv), 0, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := withinRepairBudget(tc.attempts, tc.repairs); got != tc.want {
				t.Fatalf("withinRepairBudget(%d attempts, %d) = %v, want %v", len(tc.attempts), tc.repairs, got, tc.want)
			}
		})
	}
}

func TestTransientFailureClassificationAndBudget(t *testing.T) {
	failed := func(reason, msg string) v1.WorkflowBacklogAttempt {
		return v1.WorkflowBacklogAttempt{Phase: v1.WorkflowRunFailed, Reason: reason, Message: msg}
	}

	transientCases := []v1.WorkflowBacklogAttempt{
		failed("VerificationInfrastructureError", "verifier Job did not produce a verdict"),
		failed("VerificationLost", "verifier Job identity changed"),
		failed("RunLost", "the active WorkflowRun disappeared or was replaced"),
		failed("AssignmentLost", "assignment disappeared"),
		failed("LeaseLost", "lease expired"),
		failed("AssignmentFailed", "step build: SessionLost: The seat lost its selected Session"),
		failed("AssignmentFailed", "step build: ClaimLost: The seat lost its selected Session"),
		failed("AssignmentFailed", "step build: TaskLost: The task is no longer available"),
		failed("AssignmentFailed", "step build: FAILED: upstream rate limit"),
	}
	for _, attempt := range transientCases {
		if !transientFailure(&attempt) {
			t.Errorf("transientFailure(%s / %q) = false, want true", attempt.Reason, attempt.Message)
		}
	}

	permanentCases := []v1.WorkflowBacklogAttempt{
		failed("VerificationRejected", "unit test failed"),
		failed("GateRejected", "successWhen returned false"),
		failed("TargetAdvanced", "branch moved"),
		failed("InvalidInputs", "missing field"),
		failed("TimedOut", "workflow exceeded deadline"),
		failed("AssignmentFailed", "step build: SendRejected: kagent rejected the assignment"),
		failed("AssignmentFailed", "step build: INPUT_REQUIRED: needs human input"),
		failed("AssignmentFailed", "step build: ResultTooLarge: exceeds limit"),
		{Phase: v1.WorkflowRunCanceled, Reason: "Canceled"},
	}
	for _, attempt := range permanentCases {
		if transientFailure(&attempt) {
			t.Errorf("transientFailure(%s / %q) = true, want false", attempt.Reason, attempt.Message)
		}
	}

	// Transient failures do not spend RepairAttempts and candidate rejections do not spend TransientRetries.
	mixed := []v1.WorkflowBacklogAttempt{
		failed("VerificationInfrastructureError", "evicted"),
		failed("AssignmentFailed", "step build: SessionLost: crashed"),
		failed("VerificationRejected", "test failed"),
	}
	if !withinTransientBudget(mixed, 2) {
		t.Fatal("expected 2 transient failures to stay within TransientRetries=2")
	}
	exhausted := []v1.WorkflowBacklogAttempt{
		failed("VerificationInfrastructureError", "evicted"),
		failed("AssignmentFailed", "step build: SessionLost: crashed"),
		failed("VerificationRejected", "test failed"),
		failed("LeaseLost", "expired"),
	}
	if withinTransientBudget(exhausted, 2) {
		t.Fatal("expected 3rd transient failure to exhaust TransientRetries=2")
	}
	if !withinRepairBudget(mixed, 1) {
		t.Fatal("transient failures must not consume RepairAttempts")
	}
	if withinTransientBudget(mixed[:1], 0) {
		t.Fatal("TransientRetries=0 must disallow transient retries")
	}
}

func TestBacklogStoppingAfterDeadlineDoesNotBusyLoop(t *testing.T) {
	now := time.Unix(1_700_000_000, 0)
	s := backlogState{
		Reconciler: &Reconciler{Now: func() time.Time { return now }},
		backlog: &v1.WorkflowBacklog{
			Status: v1.WorkflowBacklogStatus{
				Phase:    v1.BacklogStopping,
				Reason:   "DeadlineExceeded",
				Deadline: new(metav1.NewTime(now.Add(-time.Minute))),
			},
		},
	}
	res := s.wait()
	if res.RequeueAfter != waitInterval {
		t.Fatalf("stopping wait() RequeueAfter = %s, want %s", res.RequeueAfter, waitInterval)
	}
}

func TestRenderRecipeDoesNotRevertBaseCommitAfterTargetAdvancedAndRepair(t *testing.T) {
	staleSHA := strings.Repeat("a", 40)
	bl := &v1.WorkflowBacklog{
		Spec: v1.WorkflowBacklogSpec{
			AgentSet:     "crew",
			Repository:   "https://github.com/acme/app.git",
			TargetBranch: "main",
		},
		Status: v1.WorkflowBacklogStatus{
			LastPublishedCommit: staleSHA,
		},
	}
	doc := recipe{
		Mode:   v1.PathLeaseOrdered,
		Writes: []v1.PathPattern{"pkg/**"},
		Steps: []v1.WorkflowStep{{
			Name:  "build",
			Agent: &v1.WorkflowAgentStep{Group: "builder", Instructions: "Work"},
		}},
	}
	prior := []v1.WorkflowBacklogAttempt{
		{Phase: v1.WorkflowRunFailed, Reason: reasonTargetAdvanced},
		{Phase: v1.WorkflowRunFailed, Reason: "VerificationRejected"},
	}
	spec, err := renderRecipe(doc, bl, v1.WorkflowBacklogItem{Name: "item-2"}, prior)
	if err != nil {
		t.Fatalf("renderRecipe: %v", err)
	}
	if spec.RepositoryLease == nil || spec.RepositoryLease.BaseCommit != "" {
		t.Fatalf("expected BaseCommit to stay empty after prior TargetAdvanced, got %+v", spec.RepositoryLease)
	}
}

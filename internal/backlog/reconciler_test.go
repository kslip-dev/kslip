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

package backlog

import (
	"testing"

	v1 "github.com/tflynn3/slipway/api/v1alpha1"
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

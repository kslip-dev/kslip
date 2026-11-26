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
	"encoding/json"
	"strings"
	"testing"

	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"

	v1 "github.com/tflynn3/slipway/api/v1alpha1"
)

func TestRenderRecipeIncludesCumulativePriorAttemptsAndCredentials(t *testing.T) {
	rec := recipe{
		Inputs:  []string{"pkg"},
		Timeout: "30m",
		Mode:    v1.PathLeaseExclusive,
		Writes:  []v1.PathPattern{"internal/${pkg}/**"},
		Steps: []v1.WorkflowStep{
			{
				Name: "build",
				Agent: &v1.WorkflowAgentStep{
					Group:        "backend",
					Instructions: "Implement the feature.",
				},
				Output: &v1.WorkflowStepOutput{
					Schema: &apiextensionsv1.JSON{Raw: []byte(`{"type":"object"}`)},
				},
			},
			{
				Name:      "verify",
				DependsOn: []string{"build"},
				Verify: &v1.WorkflowVerifyStep{
					Verifier:        "ledgerline",
					CandidateBranch: &v1.WorkflowFieldRef{Step: "build", Field: "candidateBranch"},
					Commit:          &v1.WorkflowFieldRef{Step: "build", Field: "commit"},
				},
			},
			{
				Name:      "land",
				DependsOn: []string{"verify"},
				Land: &v1.WorkflowLandStep{
					Verification:    "verify",
					CandidateBranch: v1.WorkflowFieldRef{Step: "build", Field: "candidateBranch"},
					Commit:          v1.WorkflowFieldRef{Step: "build", Field: "commit"},
				},
			},
		},
	}

	backlog := &v1.WorkflowBacklog{
		Spec: v1.WorkflowBacklogSpec{
			AgentSet:                "team",
			Repository:              "https://git.example.com/team/ledgerline.git",
			GitCredentialsSecretRef: &v1.GitCredentialsReference{Name: "repo-creds", Key: "auth"},
			TargetBranch:            "main",
		},
	}
	item := v1.WorkflowBacklogItem{
		Name:   "tiered-pricing",
		Inputs: map[string]v1.WorkflowRecipeInput{"pkg": "rating"},
	}

	// Initial attempt omits prior repair context and propagates credentials.
	initial, err := renderRecipe(rec, backlog, item, nil)
	if err != nil {
		t.Fatalf("render initial: %v", err)
	}
	if initial.RepositoryLease.GitCredentialsSecretRef == nil || initial.RepositoryLease.GitCredentialsSecretRef.Name != "repo-creds" {
		t.Fatalf("gitCredentialsSecretRef = %+v, want repo-creds", initial.RepositoryLease.GitCredentialsSecretRef)
	}
	ctx0 := parseInstructionContext(t, initial.Steps[0].Agent.Instructions)
	if ctx0.PriorCandidate != "" || ctx0.PriorDiagnostic != "" || len(ctx0.PriorAttempts) != 0 {
		t.Fatalf("unexpected prior context on initial attempt: %+v", ctx0)
	}

	// Second repair carries both attempt 1 and attempt 2 diagnostics cumulatively.
	prior := []v1.WorkflowBacklogAttempt{
		{CandidateCommit: strings.Repeat("a", 40), Message: "trial exclusion mismatch: got 23000, want 25000"},
		{CandidateCommit: strings.Repeat("b", 40), Message: "floor rounding mismatch: got 85, want 84"},
	}
	repair2, err := renderRecipe(rec, backlog, item, prior)
	if err != nil {
		t.Fatalf("render repair 2: %v", err)
	}
	ctx2 := parseInstructionContext(t, repair2.Steps[0].Agent.Instructions)
	if ctx2.PriorCandidate != strings.Repeat("b", 40) {
		t.Fatalf("priorCandidate = %q, want attempt 2 SHA", ctx2.PriorCandidate)
	}
	if ctx2.PriorDiagnostic != "floor rounding mismatch: got 85, want 84" {
		t.Fatalf("priorDiagnostic = %q, want attempt 2 diagnostic", ctx2.PriorDiagnostic)
	}
	if len(ctx2.PriorAttempts) != 2 {
		t.Fatalf("priorAttempts len = %d, want 2: %+v", len(ctx2.PriorAttempts), ctx2.PriorAttempts)
	}
	if ctx2.PriorAttempts[0].Attempt != 1 || !strings.Contains(ctx2.PriorAttempts[0].Diagnostic, "trial exclusion") {
		t.Fatalf("attempt 1 history lost: %+v", ctx2.PriorAttempts[0])
	}
	if ctx2.PriorAttempts[1].Attempt != 2 || !strings.Contains(ctx2.PriorAttempts[1].Diagnostic, "floor rounding") {
		t.Fatalf("attempt 2 history mismatch: %+v", ctx2.PriorAttempts[1])
	}
}

func TestRenderNonGitRecipeAndGateRepairContext(t *testing.T) {
	rec := recipe{
		Inputs:  []string{"service", "ring"},
		Timeout: "15m",
		Steps: []v1.WorkflowStep{
			{
				Name: "collect",
				Agent: &v1.WorkflowAgentStep{
					Group:        "observer",
					Instructions: "Collect SLO telemetry.",
				},
			},
			{
				Name:      "probe",
				DependsOn: []string{"collect"},
				InputsFrom: map[string]v1.WorkflowFieldRef{
					"endpoint": {Step: "collect", Field: "endpoint"},
				},
				Verify: &v1.WorkflowVerifyStep{
					Verifier: "slo-probe",
					Params:   map[string]string{"service": "${service}", "ring": "${ring}"},
				},
			},
			{
				Name:      "evaluate",
				DependsOn: []string{"probe"},
				Agent: &v1.WorkflowAgentStep{
					Group:        "evaluator",
					Instructions: "Evaluate rollout health.",
				},
				SuccessWhen: "output.healthy == true",
			},
		},
	}
	backlog := &v1.WorkflowBacklog{
		Spec: v1.WorkflowBacklogSpec{
			AgentSet: "sre-team",
		},
	}
	item := v1.WorkflowBacklogItem{
		Name:   "validate-canary",
		Inputs: map[string]v1.WorkflowRecipeInput{"service": "checkout", "ring": "canary"},
	}

	initial, err := renderRecipe(rec, backlog, item, nil)
	if err != nil {
		t.Fatalf("render non-git recipe: %v", err)
	}
	if initial.RepositoryLease != nil {
		t.Fatalf("RepositoryLease = %+v, want nil", initial.RepositoryLease)
	}
	ctx0 := parseInstructionContext(t, initial.Steps[0].Agent.Instructions)
	if ctx0.Repository != "" || ctx0.TargetBranch != "" {
		t.Fatalf("unexpected git fields in non-git context: %+v", ctx0)
	}
	if ctx0.Inputs["ring"] != "canary" {
		t.Fatalf("inputs = %+v, want ring=canary", ctx0.Inputs)
	}
	if initial.Steps[1].Verify.Params["service"] != "checkout" || initial.Steps[1].Verify.Params["ring"] != "canary" {
		t.Fatalf("verify params = %+v, want service=checkout ring=canary", initial.Steps[1].Verify.Params)
	}

	prior := []v1.WorkflowBacklogAttempt{
		{Message: `step evaluate: successWhen returned false: {"healthy":false,"p99Ms":480}`},
	}
	retry, err := renderRecipe(rec, backlog, item, prior)
	if err != nil {
		t.Fatalf("render non-git retry: %v", err)
	}
	ctx1 := parseInstructionContext(t, retry.Steps[0].Agent.Instructions)
	if !strings.Contains(ctx1.PriorDiagnostic, `"p99Ms":480`) || len(ctx1.PriorAttempts) != 1 {
		t.Fatalf("unexpected retry context: %+v", ctx1)
	}

	for name, bad := range map[string]recipe{
		"writes": {
			Writes: []v1.PathPattern{"internal/**"},
			Steps:  rec.Steps,
		},
		"mode": {
			Mode:  v1.PathLeaseExclusive,
			Steps: rec.Steps,
		},
		"candidate-verify": {
			Steps: []v1.WorkflowStep{{Name: "verify", Verify: &v1.WorkflowVerifyStep{
				Verifier:        "v",
				CandidateBranch: &v1.WorkflowFieldRef{Step: "build", Field: "branch"},
				Commit:          &v1.WorkflowFieldRef{Step: "build", Field: "commit"},
			}}},
		},
		"land": {
			Steps: []v1.WorkflowStep{{Name: "land", Land: &v1.WorkflowLandStep{Verification: "verify"}}},
		},
	} {
		t.Run(name, func(t *testing.T) {
			noInputs := v1.WorkflowBacklogItem{Name: "check"}
			if _, err := renderRecipe(bad, backlog, noInputs, nil); err == nil {
				t.Fatalf("renderRecipe(%s) succeeded, want invalid recipe error", name)
			}
		})
	}
}

func TestRenderScopedBacklogLease(t *testing.T) {
	rec := recipe{
		Inputs:  []string{"service", "ring"},
		Timeout: "20m",
		Mode:    v1.PathLeaseExclusive,
		Reads:   []v1.PathPattern{"config/global/**"},
		Writes:  []v1.PathPattern{"rings/${ring}/services/${service}"},
		Steps: []v1.WorkflowStep{
			{
				Name:  "collect",
				Agent: &v1.WorkflowAgentStep{Group: "observer", Instructions: "Collect metrics."},
			},
		},
	}
	backlog := &v1.WorkflowBacklog{
		Spec: v1.WorkflowBacklogSpec{
			AgentSet: "sre-rollout",
			Scope:    "prod/payments",
		},
	}
	item := v1.WorkflowBacklogItem{
		Name:   "validate-canary",
		Inputs: map[string]v1.WorkflowRecipeInput{"service": "checkout", "ring": "canary"},
	}

	rendered, err := renderRecipe(rec, backlog, item, nil)
	if err != nil {
		t.Fatalf("render scoped recipe: %v", err)
	}
	if rendered.RepositoryLease != nil {
		t.Fatalf("RepositoryLease = %+v, want nil", rendered.RepositoryLease)
	}
	if rendered.Lease == nil || rendered.Lease.Scope != "prod/payments" || rendered.Lease.Mode != v1.PathLeaseExclusive {
		t.Fatalf("Lease = %+v, want scope prod/payments Exclusive", rendered.Lease)
	}
	if len(rendered.Lease.Writes) != 1 || rendered.Lease.Writes[0] != "rings/canary/services/checkout" {
		t.Fatalf("Lease.Writes = %+v, want substituted ring/service path", rendered.Lease.Writes)
	}
	ctx := parseInstructionContext(t, rendered.Steps[0].Agent.Instructions)
	if ctx.Scope != "prod/payments" || ctx.Repository != "" {
		t.Fatalf("instructionContext = %+v, want scope prod/payments without repository", ctx)
	}

	readsOnly := rec
	readsOnly.Writes = nil
	if _, err := renderRecipe(readsOnly, backlog, item, nil); err == nil {
		t.Fatalf("renderRecipe(readsOnly) succeeded, want error requiring write path")
	}
}

func TestTargetAdvancedRepairRefreshesBaseCommit(t *testing.T) {
	if !repairableRejection("TargetAdvanced") {
		t.Fatal("TargetAdvanced must be repairable")
	}
	rec := recipe{
		Writes: []v1.PathPattern{"pkg/a/**"},
		Steps: []v1.WorkflowStep{
			{Name: "build", Agent: &v1.WorkflowAgentStep{Group: "builder", Instructions: "Build"}},
			{
				Name: "verify", DependsOn: []string{"build"},
				Verify: &v1.WorkflowVerifyStep{
					Verifier:        "v",
					CandidateBranch: &v1.WorkflowFieldRef{Step: "build", Field: "branch"},
					Commit:          &v1.WorkflowFieldRef{Step: "build", Field: "commit"},
				},
			},
			{
				Name: "land", DependsOn: []string{"verify"},
				Land: &v1.WorkflowLandStep{
					Verification:        "verify",
					CandidateBranch:     v1.WorkflowFieldRef{Step: "build", Field: "branch"},
					Commit:              v1.WorkflowFieldRef{Step: "build", Field: "commit"},
					AllowDisjointRebase: true,
				},
			},
		},
	}
	backlog := &v1.WorkflowBacklog{
		Spec: v1.WorkflowBacklogSpec{
			AgentSet:     "team",
			Repository:   "https://git.example.com/team/app.git",
			TargetBranch: "main",
		},
		Status: v1.WorkflowBacklogStatus{
			BaseCommit: strings.Repeat("a", 40),
		},
	}
	item := v1.WorkflowBacklogItem{Name: "feature-a"}

	// Ordinary VerificationRejected preserves BaseCommit.
	verifyRetry, err := renderRecipe(rec, backlog, item, []v1.WorkflowBacklogAttempt{{Reason: "VerificationRejected"}})
	if err != nil {
		t.Fatalf("render verify retry: %v", err)
	}
	if verifyRetry.RepositoryLease.BaseCommit != strings.Repeat("a", 40) {
		t.Fatalf("BaseCommit = %q, want pinned base on VerificationRejected", verifyRetry.RepositoryLease.BaseCommit)
	}
	if !verifyRetry.Steps[2].Land.AllowDisjointRebase {
		t.Fatal("AllowDisjointRebase was not preserved on rendered land step")
	}

	// TargetAdvanced clears stale BaseCommit so the retry observes the live target tip.
	rebaseRetry, err := renderRecipe(rec, backlog, item, []v1.WorkflowBacklogAttempt{{Reason: "TargetAdvanced"}})
	if err != nil {
		t.Fatalf("render rebase retry: %v", err)
	}
	if rebaseRetry.RepositoryLease.BaseCommit != "" {
		t.Fatalf("BaseCommit = %q, want empty on TargetAdvanced retry", rebaseRetry.RepositoryLease.BaseCommit)
	}
}

func parseInstructionContext(t *testing.T, instructions string) instructionContext {
	t.Helper()
	const marker = "Recipe inputs (JSON):\n"
	_, payload, ok := strings.Cut(instructions, marker)
	if !ok {
		t.Fatalf("missing recipe inputs marker in %q", instructions)
	}
	var out instructionContext
	if err := json.Unmarshal([]byte(payload), &out); err != nil {
		t.Fatalf("decode instruction context: %v", err)
	}
	return out
}

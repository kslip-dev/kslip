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

package app

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/yaml"

	v1 "github.com/kslip-dev/kslip/api/v1alpha1"
	"github.com/kslip-dev/kslip/internal/backlog"
	"github.com/kslip-dev/kslip/internal/testenv"
)

func TestBacklogRecoversCreatedRunAndUsesThePublishedCheckpoint(t *testing.T) {
	g := NewWithT(t)
	ctx := t.Context()
	kube, queue := createBacklog(t, getBacklogSample(t))
	key := client.ObjectKeyFromObject(queue)
	lost := errors.New("lost WorkflowRun create response")
	withLostResponse := interceptor.NewClient(kube, interceptor.Funcs{
		Create: func(ctx context.Context, underlying client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
			if err := underlying.Create(ctx, obj, opts...); err != nil {
				return err
			}
			if _, ok := obj.(*v1.WorkflowRun); ok {
				return lost
			}
			return nil
		},
	})
	advanceBacklog(t, kube, queue, 3)
	r := &backlog.Reconciler{Client: withLostResponse, APIReader: kube}
	_, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: key})
	g.Expect(err).To(MatchError(lost))
	advanceBacklog(t, kube, queue, 1)
	first := newestBacklogRun(t, kube, queue)
	g.Expect(queue.Status.Items[0].Attempts).To(HaveLen(1))
	g.Expect(queue.Status.Items[0].Attempts[0].RunUID).To(Equal(first.UID))
	g.Expect(first.Spec.FinishBy).To(Equal(queue.Status.Deadline))
	g.Expect(first.Spec.Steps[1].RecipePath).To(Equal("verify/delivery-semantics/verify"))
	g.Expect(first.Spec.Steps[2].Land.Repository).To(Equal(queue.Spec.Repository))
	base, rejected, published := strings.Repeat("1", 40), strings.Repeat("2", 40), strings.Repeat("3", 40)

	first.Status = v1.WorkflowRunStatus{
		BaseCommit: base, Phase: v1.WorkflowRunFailed, Reason: "VerificationRejected", Message: "redelivery created two rows",
		Steps: []v1.WorkflowStepStatus{{
			Name: "verify", Phase: v1.WorkflowStepFailed,
			Verification: &v1.WorkflowVerification{CandidateCommit: rejected, BaseCommit: base, CandidateBranch: "candidate",
				Image: "example.org/verifier", Attempts: []v1.WorkflowVerificationAttempt{{Job: "verify", Outcome: "Rejected"}}},
		}},
	}
	g.Expect(kube.Status().Update(ctx, first)).To(Succeed())
	advanceBacklog(t, kube, queue, 3)
	repair := newestBacklogRun(t, kube, queue)
	g.Expect(repair.UID).NotTo(Equal(first.UID))
	g.Expect(repair.Spec.RepositoryLease.BaseCommit).To(Equal(base))
	g.Expect(repair.Spec.Steps[0].Agent.Instructions).To(ContainSubstring("redelivery created two rows"))
	g.Expect(repair.Spec.Steps[0].Agent.Instructions).To(ContainSubstring(rejected))

	repair.Status = v1.WorkflowRunStatus{
		BaseCommit: base, Phase: v1.WorkflowRunSucceeded,
		Steps: []v1.WorkflowStepStatus{{Name: "land", Phase: v1.WorkflowStepSucceeded, LandedCommit: published}},
	}
	g.Expect(kube.Status().Update(ctx, repair)).To(Succeed())
	advanceBacklog(t, kube, queue, 3)
	next := newestBacklogRun(t, kube, queue)
	g.Expect(next.Spec.RepositoryLease.BaseCommit).To(Equal(published))
	g.Expect(queue.Status.LastPublishedCommit).To(Equal(published))
	g.Expect(queue.Status.Items).To(HaveLen(2))
	g.Expect(queue.Status.Items[0].RecipeDigest).To(Equal(queue.Status.Items[1].RecipeDigest))
	g.Expect(queue.Status.Items[0].Attempts).To(HaveLen(2))

	queue.Spec.Cancel = true
	g.Expect(kube.Update(ctx, queue)).To(Succeed())
	advanceBacklog(t, kube, queue, 2)
	g.Expect(queue.Status.Phase).To(Equal(v1.BacklogStopping))
	g.Expect(kube.Get(ctx, client.ObjectKeyFromObject(next), next)).To(Succeed())
	g.Expect(next.Spec.Cancel).To(BeTrue())
	next.Status.Phase = v1.WorkflowRunCanceled
	g.Expect(kube.Status().Update(ctx, next)).To(Succeed())
	advanceBacklog(t, kube, queue, 2)
	g.Expect(queue.Status.Phase).To(Equal(v1.BacklogCanceled))
	g.Expect(queue.Status.LastPublishedCommit).To(Equal(published))
}

func TestBacklogPausesWhenVerificationRepairBudgetIsExhausted(t *testing.T) {
	g := NewWithT(t)
	ctx := t.Context()
	queue := getBacklogSample(t)
	queue.Spec.Items[0].RepairAttempts = 0
	kube, queue := createBacklog(t, queue)
	advanceBacklog(t, kube, queue, 4)
	run := newestBacklogRun(t, kube, queue)
	run.Status.Phase, run.Status.Reason = v1.WorkflowRunFailed, "VerificationRejected"
	g.Expect(kube.Status().Update(ctx, run)).To(Succeed())

	advanceBacklog(t, kube, queue, 4)
	g.Expect(queue.Status.Phase).To(Equal(v1.BacklogPaused))
	g.Expect(queue.Status.Message).To(ContainSubstring("VerificationRejected"))
	g.Expect(queue.Status.Items).To(HaveLen(1))
	g.Expect(queue.Status.Items[0].Attempts).To(HaveLen(1))
	g.Expect(queue.Status.LastPublishedCommit).To(BeEmpty())
}

func TestBacklogRepairsAfterGateRejectedWithReviewerDiagnostic(t *testing.T) {
	g := NewWithT(t)
	ctx := t.Context()
	queue := getBacklogSample(t)
	queue.Spec.Items = queue.Spec.Items[:1]
	queue.Spec.Items[0].RepairAttempts = 1
	kube, queue := createBacklog(t, queue)
	advanceBacklog(t, kube, queue, 4)

	first := newestBacklogRun(t, kube, queue)
	base, rejected, published := strings.Repeat("a", 40), strings.Repeat("b", 40), strings.Repeat("c", 40)
	first.Status = v1.WorkflowRunStatus{
		BaseCommit: base,
		Phase:      v1.WorkflowRunFailed,
		Reason:     "GateRejected",
		Message:    `step review: successWhen returned false: {"approved":false,"score":30,"summary":"hardcoded secret and shell injection"}`,
		Steps: []v1.WorkflowStepStatus{
			{
				Name:   "build",
				Phase:  v1.WorkflowStepSucceeded,
				Output: &apiextensionsv1.JSON{Raw: []byte(`{"candidateBranch":"kslip/1","commit":"` + rejected + `"}`)},
			},
			{
				Name:    "review",
				Phase:   v1.WorkflowStepFailed,
				Reason:  "GateRejected",
				Message: `successWhen returned false: {"approved":false,"score":30,"summary":"hardcoded secret and shell injection"}`,
			},
		},
	}
	g.Expect(kube.Status().Update(ctx, first)).To(Succeed())

	advanceBacklog(t, kube, queue, 3)
	repair := newestBacklogRun(t, kube, queue)
	g.Expect(repair.UID).NotTo(Equal(first.UID))
	g.Expect(repair.Spec.RepositoryLease.BaseCommit).To(Equal(base))
	g.Expect(repair.Spec.Steps[0].Agent.Instructions).To(ContainSubstring(rejected))
	g.Expect(repair.Spec.Steps[0].Agent.Instructions).To(ContainSubstring("hardcoded secret and shell injection"))

	repair.Status = v1.WorkflowRunStatus{
		BaseCommit: base,
		Phase:      v1.WorkflowRunSucceeded,
		Steps:      []v1.WorkflowStepStatus{{Name: "land", Phase: v1.WorkflowStepSucceeded, LandedCommit: published}},
	}
	g.Expect(kube.Status().Update(ctx, repair)).To(Succeed())

	advanceBacklog(t, kube, queue, 3)
	g.Expect(queue.Status.Phase).To(Equal(v1.BacklogSucceeded))
	g.Expect(queue.Status.LastPublishedCommit).To(Equal(published))
	g.Expect(queue.Status.Items[0].Attempts).To(HaveLen(2))
	g.Expect(queue.Status.Items[0].Attempts[0].CandidateCommit).To(Equal(rejected))
}

func TestNonGitBacklogRunsOrderedRecipesAndRepairsGateRejection(t *testing.T) {
	g := NewWithT(t)
	ctx := t.Context()

	kube, err := client.NewWithWatch(cfg, client.Options{Scheme: NewScheme()})
	g.Expect(err).NotTo(HaveOccurred())
	ns := &corev1.Namespace{}
	ns.GenerateName = "backlog-nongit-"
	createWorkflowTestObject(t, g, kube, ns)

	recipeRaw, err := os.ReadFile(filepath.Join(testenv.Root(), "config", "samples", "workflow-recipe-rollout-validation.yaml"))
	g.Expect(err).NotTo(HaveOccurred())
	var recipeMap corev1.ConfigMap
	g.Expect(yaml.UnmarshalStrict(recipeRaw, &recipeMap)).To(Succeed())
	recipeMap.Namespace = ns.Name
	createWorkflowTestObject(t, g, kube, &recipeMap)

	backlogRaw, err := os.ReadFile(filepath.Join(testenv.Root(), "config", "samples", "workflowbacklog-rollout.yaml"))
	g.Expect(err).NotTo(HaveOccurred())
	var queue v1.WorkflowBacklog
	g.Expect(yaml.UnmarshalStrict(backlogRaw, &queue)).To(Succeed())
	queue.Namespace = ns.Name
	createWorkflowTestObject(t, g, kube, &queue)

	// Item 1 (canary) renders without a RepositoryLease and retries after GateRejected.
	advanceBacklog(t, kube, &queue, 4)
	attempt1 := newestBacklogRun(t, kube, &queue)
	g.Expect(attempt1.Spec.RepositoryLease).To(BeNil())
	g.Expect(attempt1.Spec.Steps).To(HaveLen(2))
	g.Expect(attempt1.Spec.Steps[0].Agent.Instructions).NotTo(ContainSubstring(`"repository"`))
	g.Expect(attempt1.Spec.Steps[0].Agent.Instructions).To(ContainSubstring(`"ring":"canary"`))

	attempt1.Status = v1.WorkflowRunStatus{
		Phase:   v1.WorkflowRunFailed,
		Reason:  "GateRejected",
		Message: `step evaluate: successWhen returned false: {"healthy":false,"errorRatePct":3.4,"p99Ms":480,"summary":"5xx spike on canary"}`,
	}
	g.Expect(kube.Status().Update(ctx, attempt1)).To(Succeed())

	advanceBacklog(t, kube, &queue, 3)
	attempt2 := newestBacklogRun(t, kube, &queue)
	g.Expect(attempt2.UID).NotTo(Equal(attempt1.UID))
	g.Expect(attempt2.Spec.RepositoryLease).To(BeNil())
	g.Expect(attempt2.Spec.Steps[0].Agent.Instructions).To(ContainSubstring("5xx spike on canary"))

	attempt2.Status = v1.WorkflowRunStatus{Phase: v1.WorkflowRunSucceeded, Reason: "Completed"}
	g.Expect(kube.Status().Update(ctx, attempt2)).To(Succeed())

	// Item 1 succeeds without a LandedCommit and advances to item 2 (us-east).
	advanceBacklog(t, kube, &queue, 3)
	g.Expect(queue.Status.Items).To(HaveLen(2))
	item2Run := newestBacklogRun(t, kube, &queue)
	g.Expect(item2Run.Spec.RepositoryLease).To(BeNil())
	g.Expect(item2Run.Spec.Steps[0].Agent.Instructions).To(ContainSubstring(`"ring":"us-east"`))

	item2Run.Status = v1.WorkflowRunStatus{Phase: v1.WorkflowRunSucceeded, Reason: "Completed"}
	g.Expect(kube.Status().Update(ctx, item2Run)).To(Succeed())

	advanceBacklog(t, kube, &queue, 3)
	g.Expect(queue.Status.Phase).To(Equal(v1.BacklogSucceeded))
	g.Expect(queue.Status.Reason).To(Equal("Completed"))
	g.Expect(queue.Status.LastPublishedCommit).To(BeEmpty())
	g.Expect(queue.Status.Items[0].Attempts).To(HaveLen(2))
	g.Expect(queue.Status.Items[1].Attempts).To(HaveLen(1))
}

func TestBacklogSpecValidationRules(t *testing.T) {
	g := NewWithT(t)
	ctx := t.Context()
	kube, err := client.NewWithWatch(cfg, client.Options{Scheme: NewScheme()})
	g.Expect(err).NotTo(HaveOccurred())
	ns := &corev1.Namespace{}
	ns.GenerateName = "backlog-cel-"
	createWorkflowTestObject(t, g, kube, ns)

	base := func(name string) *v1.WorkflowBacklog {
		b := &v1.WorkflowBacklog{
			Spec: v1.WorkflowBacklogSpec{
				AgentSet:       "sre-rollout",
				TimeoutSeconds: 600,
				Items: []v1.WorkflowBacklogItem{{
					Name:   "check",
					Recipe: v1.WorkflowRecipeReference{Name: "r", Key: "recipe.yaml"},
				}},
			},
		}
		b.Namespace, b.Name = ns.Name, name
		return b
	}

	repoOnly := base("repo-only")
	repoOnly.Spec.Repository = "https://git.example.com/team/app.git"
	g.Expect(kube.Create(ctx, repoOnly)).NotTo(Succeed())

	branchOnly := base("branch-only")
	branchOnly.Spec.TargetBranch = "main"
	g.Expect(kube.Create(ctx, branchOnly)).NotTo(Succeed())

	credsOnly := base("creds-only")
	credsOnly.Spec.GitCredentialsSecretRef = &v1.GitCredentialsReference{Name: "git-creds"}
	g.Expect(kube.Create(ctx, credsOnly)).NotTo(Succeed())

	bothScopeAndRepo := base("scope-and-repo")
	bothScopeAndRepo.Spec.Scope = "prod/payments"
	bothScopeAndRepo.Spec.Repository = "https://git.example.com/team/app.git"
	bothScopeAndRepo.Spec.TargetBranch = "main"
	g.Expect(kube.Create(ctx, bothScopeAndRepo)).NotTo(Succeed())

	scoped := base("scoped")
	scoped.Spec.Scope = "prod/payments"
	createWorkflowTestObject(t, g, kube, scoped)
	scoped.Spec.Scope = "prod/other"
	g.Expect(kube.Update(ctx, scoped)).NotTo(Succeed())

	nonGit := base("non-git")
	createWorkflowTestObject(t, g, kube, nonGit)
	nonGit.Spec.Repository = "https://git.example.com/team/app.git"
	nonGit.Spec.TargetBranch = "main"
	g.Expect(kube.Update(ctx, nonGit)).NotTo(Succeed())
}

func TestBacklogRecipeSupportsImmutableSchemaFrom(t *testing.T) {
	g := NewWithT(t)
	kube, err := client.NewWithWatch(cfg, client.Options{Scheme: NewScheme()})
	g.Expect(err).NotTo(HaveOccurred())
	ns := &corev1.Namespace{}
	ns.GenerateName = "backlog-schemafrom-"
	createWorkflowTestObject(t, g, kube, ns)

	immutable := true
	schemaMap := &corev1.ConfigMap{
		Immutable: &immutable,
		Data: map[string]string{
			"verdict.json": `{"type":"object","properties":{"healthy":{"type":"boolean"}},"required":["healthy"]}`,
		},
	}
	schemaMap.Namespace, schemaMap.Name = ns.Name, "shared-schemas-v1"
	createWorkflowTestObject(t, g, kube, schemaMap)

	recipeDoc := `
timeout: 15m
steps:
  - name: evaluate
    agent:
      group: evaluator
      instructions: Evaluate rollout health.
    output:
      schemaFrom:
        name: shared-schemas-v1
        key: verdict.json
    successWhen: "output.healthy == true"
`
	recipeMap := &corev1.ConfigMap{
		Immutable: &immutable,
		Data:      map[string]string{"recipe.yaml": recipeDoc},
	}
	recipeMap.Namespace, recipeMap.Name = ns.Name, "schemafrom-recipe-v1"
	createWorkflowTestObject(t, g, kube, recipeMap)

	queue := &v1.WorkflowBacklog{
		Spec: v1.WorkflowBacklogSpec{
			AgentSet:       "sre-rollout",
			TimeoutSeconds: 600,
			Items: []v1.WorkflowBacklogItem{{
				Name:   "check",
				Recipe: v1.WorkflowRecipeReference{Name: recipeMap.Name, Key: "recipe.yaml"},
			}},
		},
	}
	queue.Namespace, queue.Name = ns.Name, "with-schemafrom"
	createWorkflowTestObject(t, g, kube, queue)
	advanceBacklog(t, kube, queue, 4)

	run := newestBacklogRun(t, kube, queue)
	g.Expect(run.Spec.Steps[0].Output).NotTo(BeNil())
	g.Expect(run.Spec.Steps[0].Output.SchemaFrom).To(Equal(&v1.WorkflowSchemaReference{
		Name: "shared-schemas-v1", Key: "verdict.json",
	}))

	// Mutable schemaFrom ConfigMap must be rejected with InvalidRecipe.
	mutableMap := &corev1.ConfigMap{
		Data: map[string]string{"verdict.json": `{"type":"object"}`},
	}
	mutableMap.Namespace, mutableMap.Name = ns.Name, "mutable-schemas"
	createWorkflowTestObject(t, g, kube, mutableMap)
	badRecipe := &corev1.ConfigMap{
		Immutable: &immutable,
		Data: map[string]string{"recipe.yaml": `
timeout: 15m
steps:
  - name: evaluate
    agent: {group: evaluator, instructions: Evaluate.}
    output: {schemaFrom: {name: mutable-schemas, key: verdict.json}}
`},
	}
	badRecipe.Namespace, badRecipe.Name = ns.Name, "bad-schemafrom-recipe"
	createWorkflowTestObject(t, g, kube, badRecipe)
	badQueue := &v1.WorkflowBacklog{
		Spec: v1.WorkflowBacklogSpec{
			AgentSet:       "sre-rollout",
			TimeoutSeconds: 600,
			Items: []v1.WorkflowBacklogItem{{
				Name:   "check",
				Recipe: v1.WorkflowRecipeReference{Name: badRecipe.Name, Key: "recipe.yaml"},
			}},
		},
	}
	badQueue.Namespace, badQueue.Name = ns.Name, "with-mutable-schemafrom"
	createWorkflowTestObject(t, g, kube, badQueue)
	advanceBacklog(t, kube, badQueue, 3)
	g.Expect(badQueue.Status.Phase).To(Equal(v1.BacklogPaused))
	g.Expect(badQueue.Status.Reason).To(Equal("InvalidRecipe"))
	g.Expect(badQueue.Status.Message).To(ContainSubstring("must be immutable"))
}

func TestLandlessRepositoryBacklogSucceedsAndSupportsDynamicLeaseAndTransientRetries(t *testing.T) {
	g := NewWithT(t)
	ctx := t.Context()
	kube, err := client.NewWithWatch(cfg, client.Options{Scheme: NewScheme()})
	g.Expect(err).NotTo(HaveOccurred())
	ns := &corev1.Namespace{}
	ns.GenerateName = "backlog-enhancements-"
	createWorkflowTestObject(t, g, kube, ns)

	immutable := true
	recipeMap := &corev1.ConfigMap{
		Immutable: &immutable,
		Data: map[string]string{"recipe.yaml": `
inputs: [issue]
timeout: 30m
mode: Ordered
reads: ["api/**"]
steps:
  - name: build
    agent:
      group: builder
      instructions: Build candidate for issue ${issue}.
  - name: verify
    dependsOn: [build]
    verify:
      verifier: unit-tests
      candidateBranch: {step: build, field: candidateBranch}
      commit: {step: build, field: commit}
  - name: open-pr
    dependsOn: [verify]
    agent:
      group: pr-author
      instructions: Open PR for issue ${issue}.
`},
	}
	recipeMap.Namespace, recipeMap.Name = ns.Name, "pr-landless-v1"
	createWorkflowTestObject(t, g, kube, recipeMap)

	// CEL rejects item.lease without scope or repository.
	invalidLease := &v1.WorkflowBacklog{
		Spec: v1.WorkflowBacklogSpec{
			AgentSet:       "pr-team",
			TimeoutSeconds: 600,
			Items: []v1.WorkflowBacklogItem{{
				Name:   "bad",
				Recipe: v1.WorkflowRecipeReference{Name: recipeMap.Name, Key: "recipe.yaml"},
				Lease:  &v1.WorkflowLeaseOverride{Writes: []v1.PathPattern{"pkg/**"}},
			}},
		},
	}
	invalidLease.Namespace, invalidLease.Name = ns.Name, "invalid-lease-target"
	g.Expect(kube.Create(ctx, invalidLease)).NotTo(Succeed())

	backoffSeconds := int32(20)
	queue := &v1.WorkflowBacklog{
		Spec: v1.WorkflowBacklogSpec{
			AgentSet:       "pr-team",
			Repository:     "https://git.example.com/team/checkout.git",
			TargetBranch:   "main",
			TimeoutSeconds: 3600,
			Items: []v1.WorkflowBacklogItem{{
				Name:   "issue-42",
				Recipe: v1.WorkflowRecipeReference{Name: recipeMap.Name, Key: "recipe.yaml"},
				Inputs: map[string]v1.WorkflowRecipeInput{"issue": "42"},
				Lease: &v1.WorkflowLeaseOverride{
					Mode:   v1.PathLeaseExclusive,
					Writes: []v1.PathPattern{"pkg/auth/**", "pkg/tokens/**"},
				},
				RepairAttempts:          0,
				TransientRetries:        2,
				TransientBackoffSeconds: &backoffSeconds,
			}},
		},
	}
	queue.Namespace, queue.Name = ns.Name, "pr-landless-backlog"
	createWorkflowTestObject(t, g, kube, queue)

	now := time.Now()
	key := client.ObjectKeyFromObject(queue)
	reconcile := func(passes int) {
		for range passes {
			r := &backlog.Reconciler{Client: kube, APIReader: kube, Now: func() time.Time { return now }}
			_, recErr := r.Reconcile(ctx, ctrl.Request{NamespacedName: key})
			g.Expect(recErr).NotTo(HaveOccurred())
		}
		g.Expect(kube.Get(ctx, key, queue)).To(Succeed())
	}

	// Attempt 1 renders a RepositoryLease with dynamic overrides and no land step.
	reconcile(4)
	g.Expect(queue.Status.StartedAt).NotTo(BeNil())
	attempt1 := newestBacklogRun(t, kube, queue)
	g.Expect(attempt1.Spec.RepositoryLease).NotTo(BeNil())
	g.Expect(attempt1.Spec.RepositoryLease.Mode).To(Equal(v1.PathLeaseExclusive))
	g.Expect(attempt1.Spec.RepositoryLease.Writes).To(Equal([]v1.PathPattern{"pkg/auth/**", "pkg/tokens/**"}))

	// Fail attempt 1 with a transient infrastructure error -> waits for backoff before attempt 2.
	attempt1.Status.Phase = v1.WorkflowRunFailed
	attempt1.Status.Reason = "VerificationInfrastructureError"
	attempt1.Status.Message = "verifier pod evicted"
	g.Expect(kube.Status().Update(ctx, attempt1)).To(Succeed())

	reconcile(2)
	g.Expect(queue.Status.Phase).To(Equal(v1.BacklogRunning))
	g.Expect(queue.Status.Reason).To(Equal("WaitingForRetry"))
	g.Expect(queue.Status.NextRetryAt).NotTo(BeNil())
	g.Expect(queue.Status.Items[0].Attempts).To(HaveLen(1))
	g.Expect(queue.Status.Items[0].Attempts[0].FinishedAt).NotTo(BeNil())

	// Advance clock past 20s backoff -> attempt 2 is created.
	now = now.Add(25 * time.Second)
	reconcile(2)
	g.Expect(queue.Status.NextRetryAt).To(BeNil())
	g.Expect(queue.Status.Items[0].Attempts).To(HaveLen(2))
	attempt2 := newestBacklogRun(t, kube, queue)
	g.Expect(attempt2.UID).NotTo(Equal(attempt1.UID))

	// Fail attempt 2 with a transient AssignmentFailed (SessionLost) -> retries after backoff.
	attempt2.Status.Phase = v1.WorkflowRunFailed
	attempt2.Status.Reason = "AssignmentFailed"
	attempt2.Status.Message = "step build: SessionLost: The seat lost its selected Session"
	g.Expect(kube.Status().Update(ctx, attempt2)).To(Succeed())

	reconcile(2)
	g.Expect(queue.Status.Reason).To(Equal("WaitingForRetry"))
	now = now.Add(25 * time.Second)
	reconcile(2)
	g.Expect(queue.Status.Items[0].Attempts).To(HaveLen(3))
	attempt3 := newestBacklogRun(t, kube, queue)

	// Attempt 3 succeeds WITHOUT a LandedCommit -> landless repository backlog completes!
	attempt3.Status.Phase = v1.WorkflowRunSucceeded
	attempt3.Status.Reason = "Completed"
	g.Expect(kube.Status().Update(ctx, attempt3)).To(Succeed())

	reconcile(2)
	g.Expect(queue.Status.Phase).To(Equal(v1.BacklogSucceeded))
	g.Expect(queue.Status.Reason).To(Equal("Completed"))
	g.Expect(queue.Status.FinishedAt).NotTo(BeNil())
	g.Expect(queue.Status.LastPublishedCommit).To(BeEmpty())
}

func getBacklogSample(t *testing.T) *v1.WorkflowBacklog {
	t.Helper()
	g := NewWithT(t)
	raw, err := os.ReadFile(filepath.Join(testenv.Root(), "config", "samples", "workflowbacklog.yaml"))
	g.Expect(err).NotTo(HaveOccurred())
	var queue v1.WorkflowBacklog
	g.Expect(yaml.UnmarshalStrict(raw, &queue)).To(Succeed())
	next := queue.Spec.Items[0].DeepCopy()
	next.Name = "consume-returns"
	next.Inputs["topic"] = "returns"
	queue.Spec.Items = append(queue.Spec.Items, *next)
	return &queue
}

func createBacklog(t *testing.T, queue *v1.WorkflowBacklog) (client.WithWatch, *v1.WorkflowBacklog) {
	t.Helper()
	g := NewWithT(t)
	kube, err := client.NewWithWatch(cfg, client.Options{Scheme: NewScheme()})
	g.Expect(err).NotTo(HaveOccurred())
	ns := &corev1.Namespace{}
	ns.GenerateName = "backlog-test-"
	createWorkflowTestObject(t, g, kube, ns)
	raw, err := os.ReadFile(filepath.Join(testenv.Root(), "config", "samples", "workflow-recipe-pubsub.yaml"))
	g.Expect(err).NotTo(HaveOccurred())
	var recipe corev1.ConfigMap
	g.Expect(yaml.UnmarshalStrict(raw, &recipe)).To(Succeed())
	recipe.Namespace, queue.Namespace = ns.Name, ns.Name
	createWorkflowTestObject(t, g, kube, &recipe)
	createWorkflowTestObject(t, g, kube, queue)
	return kube, queue
}

func advanceBacklog(t *testing.T, kube client.Client, queue *v1.WorkflowBacklog, passes int) {
	t.Helper()
	g := NewWithT(t)
	key := client.ObjectKeyFromObject(queue)
	for range passes {
		r := &backlog.Reconciler{Client: kube, APIReader: kube}
		_, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: key})
		g.Expect(err).NotTo(HaveOccurred())
	}
	g.Expect(kube.Get(t.Context(), key, queue)).To(Succeed())
}

func newestBacklogRun(t *testing.T, kube client.Client, queue *v1.WorkflowBacklog) *v1.WorkflowRun {
	t.Helper()
	g := NewWithT(t)
	items := queue.Status.Items
	attempts := items[len(items)-1].Attempts
	key := client.ObjectKey{Namespace: queue.Namespace, Name: attempts[len(attempts)-1].RunName}
	run := &v1.WorkflowRun{}
	g.Expect(kube.Get(t.Context(), key, run)).To(Succeed())
	return run
}

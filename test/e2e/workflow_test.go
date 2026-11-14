//go:build e2e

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

package e2e

import (
	"encoding/json"
	"testing"
	"time"

	kagentv1alpha3 "github.com/kagent-dev/kagent/go/api/v1alpha3"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1 "github.com/tflynn3/slipway/api/v1alpha1"
)

const (
	workflowExcerpt         = "Round the total to cents after applying tax."
	workflowURI             = "https://docs.example.com/checkout/rounding"
	workflowGate            = "output.passed == true && output.testedCommit == inputs.candidateCommit"
	workflowDocumentsSchema = `{"type":"object","required":["documents"],"properties":{"documents":{"type":"array","items":{
		"type":"object","required":["sourceURI","excerpt"],"properties":{"sourceURI":{"type":"string"},"excerpt":{"type":"string"}}
	}}}}`
	workflowCandidateSchema = `{"type":"object","required":["candidateBranch","commit"],
		"properties":{"candidateBranch":{"type":"string"},"commit":{"type":"string"}}}`
	workflowQASchema = `{"type":"object","required":["passed","testedCommit"],"properties":{"passed":
		{"type":"boolean"},"testedCommit":{"type":"string"}}}`
)

func TestWorkflowRun(t *testing.T) {
	g := newGomega(t)
	git := newChangeRepository(t, g)
	set, schemas := newWorkflowSet(t, g, git.origin)

	for _, result := range []string{"pass", "false", "wrong-sha"} {
		t.Run(result, func(t *testing.T) {
			g := newGomega(t)
			repository := git
			if result != "pass" {
				repository = newChangeRepository(t, g)
			}
			script := &workflowScript{repository: repository.url, seed: repository.seed, result: result}
			served.mu.Lock()
			served.workflow = script
			served.mu.Unlock()
			t.Cleanup(func() {
				served.mu.Lock()
				served.workflow = nil
				served.mu.Unlock()
			})
			run := workflowRun(set, schemas, repository.url)
			createChangeObject(t, g, run)
			waitForWorkflow(t, g, run, result)
			verifyWorkflow(t, g, run, repository, result)
		})
	}
}

func newWorkflowSet(t *testing.T, g Gomega, origin string) (*v1.AgentSet, string) {
	t.Helper()
	policy := &kagentv1alpha3.EgressPolicy{}
	policy.Namespace, policy.GenerateName = kagentNamespace, "slipway-e2e-workflow-git-"
	policy.Spec.Destinations = []kagentv1alpha3.EgressDestination{{Origin: origin}}
	createChangeObject(t, g, policy)
	schemas := &corev1.ConfigMap{Data: map[string]string{
		"documents.json": workflowDocumentsSchema,
		"candidate.json": workflowCandidateSchema,
		"qa.json":        workflowQASchema,
	}}
	schemas.Namespace, schemas.GenerateName = kagentNamespace, "slipway-e2e-workflow-schemas-"
	createChangeObject(t, g, schemas)
	retriever, retrieverRevision := newWorkflowAgent(t, g, policy.Name, schemas.Name, "documents.json")
	builder, builderRevision := newWorkflowAgent(t, g, policy.Name, schemas.Name, "candidate.json")
	qa, qaRevision := newWorkflowAgent(t, g, policy.Name, schemas.Name, "qa.json")
	retrieverRevision("")
	builderRevision("")
	qaRevision("")

	set := &v1.AgentSet{}
	set.Namespace, set.GenerateName = kagentNamespace, "slipway-e2e-flow-"
	for _, group := range []struct{ name, agent string }{
		{"retriever", retriever.Name},
		{"backend", builder.Name},
		{"frontend", builder.Name},
		{"qa", qa.Name},
	} {
		claim := v1.ClaimGroup{Name: group.name}
		claim.Template.Spec.AgentRef.Name = group.agent
		set.Spec.Claims = append(set.Spec.Claims, claim)
	}
	createChangeObject(t, g, set)
	g.Eventually(func(g Gomega) {
		g.Expect(kube.Get(ctx, client.ObjectKeyFromObject(set), set)).To(Succeed())
		g.Expect(set.Status.BoundReplicas).To(BeEquivalentTo(4), "conditions: %+v", set.Status.Conditions)
	}).Should(Succeed())
	return set, schemas.Name
}

func newWorkflowAgent(
	t *testing.T, g Gomega, policy, configMap, key string,
) (*kagentv1alpha3.Agent, func(string) string) {
	t.Helper()
	agent, revision := newAgent(t, g, func(agent *kagentv1alpha3.Agent) {
		agent.Spec.Template.Inline.SystemPrompt = "Complete the instruction and return strict JSON."
		agent.Spec.Template.Inline.OutputSchemaFrom = &kagentv1alpha3.ConfigMapKeyReference{Name: configMap, Key: key}
		agent.Spec.EgressPolicyRefs = []corev1.LocalObjectReference{{Name: policy}}
	})
	return agent, func(other string) string {
		current := revision(other)
		g.Eventually(func(g Gomega) {
			g.Expect(kube.Get(ctx, client.ObjectKeyFromObject(agent), agent)).To(Succeed())
			g.Expect(meta.IsStatusConditionTrue(agent.Status.Conditions, kagentv1alpha3.AgentConditionEgressPoliciesApplied)).To(
				BeTrue(), "conditions: %+v", agent.Status.Conditions)
		}).Should(Succeed())
		return current
	}
}

func workflowRun(set *v1.AgentSet, schemas, repository string) *v1.WorkflowRun {
	field := func(step, key string) v1.WorkflowFieldRef { return v1.WorkflowFieldRef{Step: step, Field: key} }
	agent := func(group string) *v1.WorkflowAgentStep {
		return &v1.WorkflowAgentStep{Group: group, Instructions: "workflow-e2e " + group + " " + repository}
	}
	contract := func(key string) *v1.WorkflowStepOutput {
		return &v1.WorkflowStepOutput{SchemaFrom: &v1.WorkflowSchemaReference{Name: schemas, Key: key}}
	}
	run := &v1.WorkflowRun{}
	run.Namespace, run.GenerateName = set.Namespace, "slipway-e2e-workflow-"
	run.Spec = v1.WorkflowRunSpec{
		AgentSet: set.Name, Timeout: "8m",
		Steps: []v1.WorkflowStep{
			{Name: "retrieve", Agent: agent("retriever"), Output: contract("documents.json")},
			{
				Name: "backend", Agent: agent("backend"), DependsOn: []string{"retrieve"},
				InputsFrom: map[string]v1.WorkflowFieldRef{"documents": field("retrieve", "documents")},
				Output:     contract("candidate.json"),
			},
			{
				Name: "frontend", Agent: agent("frontend"), DependsOn: []string{"backend"},
				InputsFrom: map[string]v1.WorkflowFieldRef{
					"candidateBranch": field("backend", "candidateBranch"),
					"revision":        field("backend", "commit"),
				},
				Output: contract("candidate.json"),
			},
			{
				Name: "qa", Agent: agent("qa"), DependsOn: []string{"frontend"},
				InputsFrom: map[string]v1.WorkflowFieldRef{
					"candidateBranch": field("backend", "candidateBranch"),
					"candidateCommit": field("frontend", "commit"),
				},
				Output:      contract("qa.json"),
				SuccessWhen: workflowGate,
			},
			{
				Name: "land", DependsOn: []string{"qa"},
				Land: &v1.WorkflowLandStep{
					Repository: repository, TargetBranch: changeBase,
					CandidateBranch: field("backend", "candidateBranch"), Commit: field("qa", "testedCommit"),
					Writes: []v1.PathPattern{"docs/**"},
				},
			},
		},
	}
	return run
}

func waitForWorkflow(t *testing.T, g Gomega, run *v1.WorkflowRun, result string) {
	t.Helper()
	want := v1.WorkflowRunSucceeded
	if result != "pass" {
		want = v1.WorkflowRunFailed
	}
	g.Eventually(func(g Gomega) {
		g.Expect(kube.Get(ctx, client.ObjectKeyFromObject(run), run)).To(Succeed())
		g.Expect(run.Status.Phase.Terminal()).To(BeTrue(), "%+v; %s", run.Status, served.log())
	}).WithTimeout(6 * time.Minute).Should(Succeed())
	g.Expect(run.Status.Phase).To(Equal(want), "%+v; %s", run.Status, served.log())
}

func verifyWorkflow(t *testing.T, g Gomega, run *v1.WorkflowRun, git changeRepository, result string) {
	t.Helper()
	g.Expect(run.Status.Steps).To(HaveLen(5))
	candidateBranch := "slipway/" + string(run.UID)
	candidate := git.tip(g, candidateBranch)
	g.Expect(candidate).NotTo(BeEmpty())
	var qa struct {
		Passed       bool   `json:"passed"`
		TestedCommit string `json:"testedCommit"`
	}
	g.Expect(run.Status.Steps[3].Output).NotTo(BeNil())
	g.Expect(json.Unmarshal(run.Status.Steps[3].Output.Raw, &qa)).To(Succeed())
	if result == "pass" {
		g.Expect(qa.Passed).To(BeTrue())
		g.Expect(qa.TestedCommit).To(Equal(candidate))
		g.Expect(run.Status.Steps[4].LandedCommit).To(Equal(candidate))
		g.Expect(git.tip(g, changeBase)).To(Equal(candidate))
		return
	}
	g.Expect(run.Status.Steps[3].Reason).To(Equal("GateRejected"))
	g.Expect(run.Status.Steps[4].LandedCommit).To(BeEmpty())
	g.Expect(git.tip(g, changeBase)).To(Equal(git.seed))
	if result == "false" {
		g.Expect(qa.Passed).To(BeFalse())
		g.Expect(qa.TestedCommit).To(Equal(candidate))
	} else {
		g.Expect(qa.Passed).To(BeTrue())
		g.Expect(qa.TestedCommit).To(Equal(git.seed))
	}
}

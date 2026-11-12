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
	"context"
	"fmt"
	"os/exec"
	"strings"
	"sync"
	"testing"
	"time"

	kagentv1alpha3 "github.com/kagent-dev/kagent/go/api/v1alpha3"
	. "github.com/onsi/gomega"
	temporalclient "go.temporal.io/sdk/client"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/util/rand"
	"sigs.k8s.io/controller-runtime/pkg/client"

	slipwayv1alpha1 "github.com/tflynn3/slipway/api/v1alpha1"
	"github.com/tflynn3/slipway/internal/change"
	"github.com/tflynn3/slipway/internal/seat"
)

const (
	changeGitService = "slipway-e2e-git"
	changeGitPort    = 8080
	changeBase       = "main"
	changeFirstTask  = "Add the first test file"
	changeSecondTask = "Add the second test file"
)

func TestChange(t *testing.T) {
	g := newGomega(t)
	git := newChangeRepository(t, g)
	set := newChangeSet(t, g, git.origin)

	address, stopForward, err := forwardPort(slipwayNamespace, "service/temporal", 7233)
	g.Expect(err).NotTo(HaveOccurred())
	t.Cleanup(stopForward)
	temporal, err := temporalclient.Dial(temporalclient.Options{HostPort: address, Namespace: "default"})
	g.Expect(err).NotTo(HaveOccurred())
	t.Cleanup(temporal.Close)

	script := &changeScript{
		request: "Add both test files to " + git.url,
		url:     git.url,
		first:   make(chan struct{}),
		release: make(chan struct{}),
	}
	served.mu.Lock()
	served.change = script
	served.mu.Unlock()
	t.Cleanup(func() {
		served.mu.Lock()
		served.change = nil
		served.mu.Unlock()
		script.finishFirst()
	})

	request, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	run, err := temporal.ExecuteWorkflow(request, temporalclient.StartWorkflowOptions{
		TaskQueue: seat.TaskQueue, WorkflowExecutionTimeout: 12 * time.Minute,
	}, change.WorkflowName, change.Input{
		Namespace: set.Namespace, AgentSet: set.Name, PlannerGroup: "planner", BuilderGroup: "builder",
		Repository: git.url, BaseBranch: changeBase, Request: script.request,
	})
	g.Expect(err).NotTo(HaveOccurred())
	t.Cleanup(func() {
		request, cancel := context.WithTimeout(ctx, 10*time.Second)
		defer cancel()
		_ = temporal.CancelWorkflow(request, run.GetID(), run.GetRunID())
	})

	t.Log("Both tasks push branches while the first task holds its merge position.")
	g.Eventually(func(g Gomega) {
		g.Expect(script.first).To(BeClosed(), "%s", served.log())
	}).WithTimeout(5 * time.Minute).Should(Succeed())
	taskBranch := "slipway/" + run.GetRunID()
	branchOne, branchTwo := taskBranch+"-01", taskBranch+"-02"
	firstTip := git.tip(g, branchOne)
	g.Expect(firstTip).NotTo(BeEmpty())
	var oldSecondTip string
	g.Eventually(func(g Gomega) {
		oldSecondTip = git.tip(g, branchTwo)
		g.Expect(oldSecondTip).NotTo(BeEmpty(), "%s", served.log())
	}).WithTimeout(5 * time.Minute).Should(Succeed())
	g.Expect(git.tip(g, changeBase)).To(Equal(git.seed))

	secondLease := &slipwayv1alpha1.PathLease{}
	firstLease := "change-" + run.GetRunID() + "-01"
	secondKey := client.ObjectKey{Namespace: set.Namespace, Name: "change-" + run.GetRunID() + "-02"}
	g.Expect(kube.Get(ctx, secondKey, secondLease)).To(Succeed())
	g.Expect(secondLease.Status.Phase).To(Equal(slipwayv1alpha1.PathLeaseHeld))
	g.Expect(secondLease.Status.MergeAfter).To(Equal([]string{firstLease}))
	g.Expect(meta.IsStatusConditionTrue(secondLease.Status.Conditions, slipwayv1alpha1.PathLeaseConditionMergeReady)).To(BeFalse())

	t.Log("The base advances in lease order and the second builder rebases its original commit.")
	script.finishFirst()
	complete, stop := context.WithTimeout(ctx, 4*time.Minute)
	defer stop()
	var result change.Result
	g.Expect(run.Get(complete, &result)).To(Succeed(), "%s", served.log())
	g.Expect(result.Tasks).To(HaveLen(2))
	g.Expect(result.Tasks[0].Branch).To(Equal(branchOne))
	g.Expect(result.Tasks[0].Commit).To(Equal(firstTip))
	g.Expect(result.Tasks[1].Branch).To(Equal(branchTwo))
	g.Expect(result.Tasks[1].Commit).NotTo(Equal(oldSecondTip))
	g.Expect(result.Tasks[1].Commit).To(Equal(git.tip(g, changeBase)))
	g.Expect(result.Tasks[1].Commit).To(Equal(git.tip(g, branchTwo)))
	git.run(g, "fetch", git.local, "refs/heads/"+changeBase)
	g.Expect(git.run(g, "rev-parse", "FETCH_HEAD^")).To(Equal(firstTip))
	g.Expect(git.run(g, "log", "--reverse", "--format=%s", git.seed+"..FETCH_HEAD")).To(Equal(changeFirstTask + "\n" + changeSecondTask))
	g.Expect(git.run(g, "show", "FETCH_HEAD:docs/first.md")).To(Equal("First change"))
	g.Expect(git.run(g, "show", "FETCH_HEAD:docs/second.md")).To(Equal("Second change"))
	for _, name := range []string{firstLease, secondKey.Name} {
		err := kube.Get(ctx, client.ObjectKey{Namespace: set.Namespace, Name: name}, &slipwayv1alpha1.PathLease{})
		g.Expect(apierrors.IsNotFound(err)).To(BeTrue(), "lease %q: %v", name, err)
	}
}

// newChangeSet uses the schema installed by the chart and grants only the
// builders access to the Git server's origin.
func newChangeSet(t *testing.T, g Gomega, origin string) *slipwayv1alpha1.AgentSet {
	t.Helper()
	const schemaKey = "plan.json"
	installed := &corev1.ConfigMap{}
	g.Expect(kube.Get(ctx, client.ObjectKey{Namespace: slipwayNamespace, Name: "slipway-change-plan"}, installed)).To(Succeed())
	g.Expect(installed.Data[schemaKey]).NotTo(BeEmpty())
	schema := &corev1.ConfigMap{Data: installed.Data}
	schema.Namespace, schema.GenerateName = kagentNamespace, "slipway-e2e-plan-"
	createChangeObject(t, g, schema)

	policy := &kagentv1alpha3.EgressPolicy{}
	policy.Namespace, policy.GenerateName = kagentNamespace, "slipway-e2e-git-"
	policy.Spec.Destinations = []kagentv1alpha3.EgressDestination{{Origin: origin}}
	createChangeObject(t, g, policy)

	planner, plannerRevision := newAgent(t, g, func(agent *kagentv1alpha3.Agent) {
		agent.Spec.Template.Inline.SystemPrompt = "Return the change plan as structured JSON."
		agent.Spec.Template.Inline.OutputSchemaFrom = &kagentv1alpha3.ConfigMapKeyReference{Name: schema.Name, Key: schemaKey}
	})
	builder, builderRevision := newAgent(t, g, func(agent *kagentv1alpha3.Agent) {
		agent.Spec.Template.Inline.SystemPrompt = "Use your shell to make the requested Git changes."
		agent.Spec.EgressPolicyRefs = []corev1.LocalObjectReference{{Name: policy.Name}}
	})
	plannerRevision("")
	builderRevision("")
	g.Eventually(func(g Gomega) {
		g.Expect(kube.Get(ctx, client.ObjectKeyFromObject(builder), builder)).To(Succeed())
		g.Expect(meta.IsStatusConditionTrue(builder.Status.Conditions, kagentv1alpha3.AgentConditionEgressPoliciesApplied)).To(
			BeTrue(), "conditions: %+v", builder.Status.Conditions)
	}).Should(Succeed())

	replicas := int32(2)
	groups := []slipwayv1alpha1.ClaimGroup{{Name: "planner"}, {Name: "builder", Replicas: &replicas}}
	groups[0].Template.Spec.AgentRef.Name = planner.Name
	groups[1].Template.Spec.AgentRef.Name = builder.Name
	set := &slipwayv1alpha1.AgentSet{Spec: slipwayv1alpha1.AgentSetSpec{Claims: groups}}
	set.Namespace, set.GenerateName = kagentNamespace, "slipway-e2e-change-"
	createChangeObject(t, g, set)
	g.Eventually(func(g Gomega) {
		g.Expect(kube.Get(ctx, client.ObjectKeyFromObject(set), set)).To(Succeed())
		g.Expect(set.Status.BoundReplicas).To(BeEquivalentTo(3), "conditions: %+v", set.Status.Conditions)
		g.Expect(meta.IsStatusConditionTrue(set.Status.Conditions, slipwayv1alpha1.AgentSetConditionReady)).To(BeTrue())
	}).Should(Succeed())
	return set
}

func createChangeObject(t *testing.T, g Gomega, object client.Object) {
	t.Helper()
	g.Expect(kube.Create(ctx, object)).To(Succeed())
	t.Cleanup(func() { _ = kube.Delete(context.Background(), object) })
}

type changeRepository struct {
	dir, origin, url, local, seed string
}

func newChangeRepository(t *testing.T, g Gomega) changeRepository {
	t.Helper()
	name := "change-" + rand.String(8) + ".git"
	path := "/srv/git/" + name
	deployment := "deployment/" + changeGitService
	command(g, "kubectl", "--namespace", slipwayNamespace, "exec", deployment, "--", "git", "init", "--bare",
		"--initial-branch="+changeBase, path)
	command(g, "kubectl", "--namespace", slipwayNamespace, "exec", deployment, "--", "git", "-C", path,
		"config", "http.receivepack", "true")
	address, stopForward, err := forwardPort(slipwayNamespace, "service/"+changeGitService, changeGitPort)
	g.Expect(err).NotTo(HaveOccurred())
	t.Cleanup(stopForward)
	origin := fmt.Sprintf("http://%s.%s.svc.cluster.local:%d", changeGitService, slipwayNamespace, changeGitPort)
	suffix := "/cgi-bin/git/" + name
	repo := changeRepository{dir: t.TempDir(), origin: origin, url: origin + suffix, local: "http://" + address + suffix}
	repo.run(g, "init", "-b", changeBase)
	repo.run(g, "-c", "user.name=Slipway", "-c", "user.email=slipway@example.com", "commit", "--allow-empty", "-m", "Seed")
	repo.seed = repo.run(g, "rev-parse", "HEAD")
	repo.run(g, "push", repo.local, "HEAD:refs/heads/"+changeBase)
	return repo
}

func (git changeRepository) run(g Gomega, args ...string) string {
	return command(g, "git", append([]string{"-C", git.dir}, args...)...)
}

func (git changeRepository) tip(g Gomega, branch string) string {
	fields := strings.Fields(git.run(g, "ls-remote", git.local, "refs/heads/"+branch))
	if len(fields) == 0 {
		return ""
	}
	return fields[0]
}

func command(g Gomega, name string, args ...string) string {
	request, cancel := call()
	defer cancel()
	output, err := exec.CommandContext(request, name, args...).CombinedOutput()
	g.Expect(err).NotTo(HaveOccurred(), "%s %v: %s", name, args, output)
	return strings.TrimSpace(string(output))
}

type changeScript struct {
	request, url            string
	first, release          chan struct{}
	arriveOnce, releaseOnce sync.Once
}

func (s *changeScript) finishFirst() {
	s.releaseOnce.Do(func() { close(s.release) })
}

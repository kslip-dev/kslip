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
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	kagentv1alpha3 "github.com/kagent-dev/kagent/go/api/v1alpha3"
	. "github.com/onsi/gomega"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/util/yaml"
	"k8s.io/client-go/tools/events"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1 "github.com/kslip-dev/kslip/api/v1alpha1"
	"github.com/kslip-dev/kslip/internal/controller"
	"github.com/kslip-dev/kslip/internal/dispatch"
	"github.com/kslip-dev/kslip/internal/schedule"
	"github.com/kslip-dev/kslip/internal/testenv"
	"github.com/kslip-dev/kslip/internal/workflow"
)

func TestQuickstartExampleEndToEnd(t *testing.T) {
	g := NewWithT(t)
	ctx := t.Context()
	kube, ns := newExampleTestEnv(t, g, "ex-quickstart-")

	applyExampleFiles(t, g, kube, ns,
		"examples/quickstart/01-agentset.yaml",
		"examples/quickstart/02-pathleases.yaml",
		"examples/quickstart/03-assignment.yaml",
	)

	// Reconcile the AgentSet and verify the expected seats and resetPolicy.
	set := &v1.AgentSet{}
	setKey := client.ObjectKey{Namespace: ns, Name: "quickstart-team"}
	g.Expect(kube.Get(ctx, setKey, set)).To(Succeed())
	reconcileAgentSetAndBind(t, g, kube, set)
	g.Expect(set.Status.BoundReplicas).To(Equal(int32(3)))
	g.Expect(meta.IsStatusConditionTrue(set.Status.Conditions, v1.AgentSetConditionReady)).To(BeTrue())

	builder0 := &v1.AgentClaim{}
	g.Expect(kube.Get(ctx, client.ObjectKey{Namespace: ns, Name: "quickstart-team-builder-0"}, builder0)).To(Succeed())
	g.Expect(builder0.Spec.ResetPolicy).To(Equal(v1.ResetAfterAssignment))

	// Reconcile PathLeases and confirm the quickstart arbitration rules:
	// billing-tax (disjoint) is Held + MergeReady; payments-schema (Exclusive) is Pending;
	// payments-retry and payments-audit (overlapping Ordered) are both Held with exactly
	// one MergeReady (tie-broken by creation time then name when created in the same second).
	reconcileLeases(t, g, kube, ns)
	expectLeaseState(t, g, kube, ns, "billing-tax", v1.PathLeaseHeld, true)
	expectLeaseState(t, g, kube, ns, "payments-schema", v1.PathLeasePending, false)
	retryLease := &v1.PathLease{}
	auditLease := &v1.PathLease{}
	g.Expect(kube.Get(ctx, client.ObjectKey{Namespace: ns, Name: "payments-retry"}, retryLease)).To(Succeed())
	g.Expect(kube.Get(ctx, client.ObjectKey{Namespace: ns, Name: "payments-audit"}, auditLease)).To(Succeed())
	g.Expect(retryLease.Status.Phase).To(Equal(v1.PathLeaseHeld))
	g.Expect(auditLease.Status.Phase).To(Equal(v1.PathLeaseHeld))
	retryMerge := meta.IsStatusConditionTrue(retryLease.Status.Conditions, v1.PathLeaseConditionMergeReady)
	auditMerge := meta.IsStatusConditionTrue(auditLease.Status.Conditions, v1.PathLeaseConditionMergeReady)
	g.Expect(retryMerge != auditMerge).To(BeTrue(), "overlapping Ordered leases must serialize MergeReady")

	// Deleting payments-retry unblocks payments-schema (since only payments-retry read api/payments.proto)
	// and ensures payments-audit is MergeReady.
	g.Expect(kube.Delete(ctx, retryLease)).To(Succeed())
	reconcileLeases(t, g, kube, ns)
	expectLeaseState(t, g, kube, ns, "payments-audit", v1.PathLeaseHeld, true)
	expectLeaseState(t, g, kube, ns, "payments-schema", v1.PathLeaseHeld, true)
}

func TestSoftwareFactoryExampleAndOverlay(t *testing.T) {
	g := NewWithT(t)
	ctx := t.Context()
	kube, ns := newExampleTestEnv(t, g, "ex-factory-")

	applyExampleFiles(t, g, kube, ns,
		"examples/software-factory/01-schemas.yaml",
		"examples/software-factory/02-agents.yaml",
		"examples/software-factory/03-verifier.yaml",
		"examples/software-factory/04-recipes.yaml",
		"examples/software-factory/05-backlog.yaml",
		"examples/software-factory/06-schedule.yaml",
	)

	set := &v1.AgentSet{}
	g.Expect(kube.Get(ctx, client.ObjectKey{Namespace: ns, Name: "checkout-factory"}, set)).To(Succeed())
	reconcileAgentSetAndBind(t, g, kube, set)
	g.Expect(set.Status.BoundReplicas).To(Equal(int32(5)))

	// Verify WorkflowBacklog renders deliver-v1 with allowDisjointRebase and schemaFrom.
	bl := &v1.WorkflowBacklog{}
	g.Expect(kube.Get(ctx, client.ObjectKey{Namespace: ns, Name: "checkout-release-delivery"}, bl)).To(Succeed())
	advanceBacklog(t, kube, bl, 4)
	g.Expect(bl.Status.Phase).To(Equal(v1.BacklogRunning))
	run := newestBacklogRun(t, kube, bl)
	g.Expect(run.Spec.RepositoryLease).NotTo(BeNil())
	g.Expect(run.Spec.RepositoryLease.Mode).To(Equal(v1.PathLeaseOrdered))
	g.Expect(run.Spec.RepositoryLease.Writes).To(Equal([]v1.PathPattern{"internal/payments/**"}))
	g.Expect(run.Spec.Steps).To(HaveLen(4))
	g.Expect(run.Spec.Steps[3].Land).NotTo(BeNil())
	g.Expect(run.Spec.Steps[3].Land.AllowDisjointRebase).To(BeTrue())

	// Verify WorkflowSchedule renders continuous QA recipe cleanly.
	sched := &v1.WorkflowSchedule{}
	g.Expect(kube.Get(ctx, client.ObjectKey{Namespace: ns, Name: "checkout-continuous-qa"}, sched)).To(Succeed())
	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	reconcileScheduleAt(t, g, kube, sched, now)
	g.Expect(sched.Status.Cycles).To(Equal(int64(1)))
	qaRun := &v1.WorkflowRun{}
	g.Expect(kube.Get(ctx, client.ObjectKey{Namespace: ns, Name: sched.Status.ActiveRun}, qaRun)).To(Succeed())
	g.Expect(qaRun.Spec.Lease).NotTo(BeNil())
	g.Expect(qaRun.Spec.Lease.Scope).To(Equal("staging/checkout"))

	// Applying the MCP dual-model overlay updates AgentTemplates cleanly against kagent CRDs.
	applyExampleFiles(t, g, kube, ns, "examples/software-factory/overlays/mcp-dual-model.yaml")
	var mcpSrv kagentv1alpha3.RemoteMCPServer
	g.Expect(kube.Get(ctx, client.ObjectKey{Namespace: ns, Name: "code-tools"}, &mcpSrv)).To(Succeed())
	var builderTmpl kagentv1alpha3.AgentTemplate
	g.Expect(kube.Get(ctx, client.ObjectKey{Namespace: ns, Name: "checkout-builder-template"}, &builderTmpl)).To(Succeed())
	g.Expect(builderTmpl.Spec.ModelConfig.Name).To(Equal("fast-builder-model"))
}

func TestPlanningFanoutExampleEndToEnd(t *testing.T) {
	g := NewWithT(t)
	ctx := t.Context()
	kube, ns := newExampleTestEnv(t, g, "ex-planning-")

	applyExampleFiles(t, g, kube, ns,
		"examples/planning-fanout/01-schemas.yaml",
		"examples/planning-fanout/02-agents.yaml",
		"examples/software-factory/03-verifier.yaml",
		"examples/planning-fanout/03-recipes.yaml",
		"examples/planning-fanout/04-schedule.yaml",
		"examples/planning-fanout/05-dispatch.yaml",
	)

	for _, name := range []string{"planning-council", "core-eng", "storage-eng"} {
		set := &v1.AgentSet{}
		g.Expect(kube.Get(ctx, client.ObjectKey{Namespace: ns, Name: name}, set)).To(Succeed())
		reconcileAgentSetAndBind(t, g, kube, set)
	}

	sched := &v1.WorkflowSchedule{}
	g.Expect(kube.Get(ctx, client.ObjectKey{Namespace: ns, Name: "planning-loop"}, sched)).To(Succeed())
	now := time.Date(2026, 12, 1, 13, 0, 0, 0, time.UTC)
	reconcileScheduleAt(t, g, kube, sched, now)
	g.Expect(sched.Status.ActiveRun).NotTo(BeEmpty())

	planRun := &v1.WorkflowRun{}
	g.Expect(kube.Get(ctx, client.ObjectKey{Namespace: ns, Name: sched.Status.ActiveRun}, planRun)).To(Succeed())
	driveWorkflowRun(t, g, kube, planRun, map[string]string{
		"research": `{"summary":"Storage compaction lag.","capabilityGaps":["checkpoints"],"architectureNotes":["keep WAL immutable"]}`,
		"audit":    `{"summary":"Clean core.","qualityScore":90,"bugsFound":[]}`,
		"prioritize": `{"cycleSummary":"Ship checkpoints and API limits.","selectedTracks":[` +
			`{"issueNumber":10,"title":"WAL checkpoints","priority":"P1","component":"storage","scopeSummary":"Add WAL checkpoints"},` +
			`{"issueNumber":11,"title":"Rate limits","priority":"P2","component":"api","scopeSummary":"Add API rate limits"}]}`,
		"plan": `{"cycleSummary":"Two parallel tracks.","workItems":[` +
			`{"name":"wal-checkpoints","issueNumber":10,"component":"storage","title":"WAL checkpoints",` +
			`"targetAgentSet":"storage-eng","instructions":"Add WAL checkpoints.",` +
			`"reads":["api/v1/**"],"writes":["internal/storage/**","pkg/wal/**"]},` +
			`{"name":"api-rate-limits","issueNumber":11,"component":"api","title":"Rate limits",` +
			`"targetAgentSet":"missing-api-eng","instructions":"Add API rate limits."}]}`,
	}, nil)
	g.Expect(planRun.Status.Phase).To(Equal(v1.WorkflowRunSucceeded))

	disp := &v1.WorkflowDispatch{}
	g.Expect(kube.Get(ctx, client.ObjectKey{Namespace: ns, Name: "planning-fanout"}, disp)).To(Succeed())
	reconcileDispatchAt(t, g, kube, disp, now)
	g.Expect(disp.Status.DispatchedItems).To(Equal(int64(2)))
	g.Expect(disp.Status.ActiveBacklogs).To(HaveLen(2))

	var blList v1.WorkflowBacklogList
	g.Expect(kube.List(ctx, &blList, client.InNamespace(ns))).To(Succeed())
	byItem := map[string]*v1.WorkflowBacklog{}
	for i := range blList.Items {
		byItem[blList.Items[i].Spec.Items[0].Name] = &blList.Items[i]
	}
	g.Expect(byItem["wal-checkpoints"].Spec.AgentSet).To(Equal("storage-eng"))
	g.Expect(byItem["api-rate-limits"].Spec.AgentSet).To(Equal("core-eng"))
	g.Expect(byItem["wal-checkpoints"].Spec.Items[0].Lease).NotTo(BeNil())
	g.Expect(byItem["wal-checkpoints"].Spec.Items[0].Lease.Writes).To(Equal([]v1.PathPattern{"internal/storage/**", "pkg/wal/**"}))
	g.Expect(byItem["wal-checkpoints"].Spec.Items[0].TransientRetries).To(Equal(int32(2)))
	g.Expect(byItem["api-rate-limits"].Spec.Items[0].Lease).To(BeNil())

	// Confirm both dispatched backlogs render track-deliver-v1 cleanly, applying dynamic overrides where provided.
	for name, bl := range byItem {
		advanceBacklog(t, kube, bl, 4)
		g.Expect(bl.Status.Phase).To(Equal(v1.BacklogRunning))
		run := newestBacklogRun(t, kube, bl)
		if name == "wal-checkpoints" {
			g.Expect(run.Spec.RepositoryLease.Reads).To(Equal([]v1.PathPattern{"api/v1/**"}))
			g.Expect(run.Spec.RepositoryLease.Writes).To(Equal([]v1.PathPattern{"internal/storage/**", "pkg/wal/**"}))
		} else {
			g.Expect(run.Spec.RepositoryLease.Writes).To(Equal([]v1.PathPattern{"internal/api/**"}))
		}
	}
}

func TestSRERolloutExampleEndToEnd(t *testing.T) {
	g := NewWithT(t)
	ctx := t.Context()
	kube, ns := newExampleTestEnv(t, g, "ex-sre-")

	applyExampleFiles(t, g, kube, ns,
		"examples/sre-rollout/01-schemas.yaml",
		"examples/sre-rollout/02-agents.yaml",
		"examples/sre-rollout/03-verifier.yaml",
		"examples/sre-rollout/04-recipe.yaml",
		"examples/sre-rollout/05-schedule.yaml",
	)

	set := &v1.AgentSet{}
	g.Expect(kube.Get(ctx, client.ObjectKey{Namespace: ns, Name: "sre-rollout"}, set)).To(Succeed())
	reconcileAgentSetAndBind(t, g, kube, set)

	sched := &v1.WorkflowSchedule{}
	g.Expect(kube.Get(ctx, client.ObjectKey{Namespace: ns, Name: "checkout-canary-watch"}, sched)).To(Succeed())
	now := time.Date(2026, 12, 1, 14, 0, 0, 0, time.UTC)
	reconcileScheduleAt(t, g, kube, sched, now)

	run := &v1.WorkflowRun{}
	g.Expect(kube.Get(ctx, client.ObjectKey{Namespace: ns, Name: sched.Status.ActiveRun}, run)).To(Succeed())
	probeChecked := false
	driveWorkflowRun(t, g, kube, run, map[string]string{
		"observe":  `{"revision":"v2.14.0","errorRatePct":0.2,"p99Ms":140,"unhealthyPods":0,"anomalies":[],"summary":"Canary steady."}`,
		"evaluate": `{"healthy":true,"action":"promote","summary":"Error rate and p99 latency within SLO."}`,
	}, func(stepName string, job *batchv1.Job) bool {
		g.Expect(stepName).To(Equal("slo-probe"))
		env := envMap(job.Spec.Template.Spec.Containers[0].Env)
		g.Expect(env["KSLIP_PARAM_SERVICE"]).To(Equal("checkout"))
		g.Expect(env["KSLIP_PARAM_RING"]).To(Equal("canary"))
		g.Expect(env["KSLIP_PARAM_REVISION"]).To(Equal("v2.14.0"))
		g.Expect(env["KSLIP_INPUT_OBSERVEDERRORRATE"]).To(Equal("0.2"))
		g.Expect(env["KSLIP_INPUT_OBSERVEDP99MS"]).To(Equal("140"))
		probeChecked = true
		return true
	})
	g.Expect(probeChecked).To(BeTrue())
	g.Expect(run.Status.Phase).To(Equal(v1.WorkflowRunSucceeded))

	reconcileScheduleAt(t, g, kube, sched, now.Add(time.Minute))
	g.Expect(sched.Status.LastRun).NotTo(BeNil())
	g.Expect(sched.Status.LastRun.Output).To(ContainSubstring(`"action":"promote"`))
}

func TestGitHubPRReviewApproveMergeAndContinue(t *testing.T) {
	g := NewWithT(t)
	ctx := t.Context()
	kube, ns := newExampleTestEnv(t, g, "ex-gh-pr-")

	// Compile the real pr-gate-verifier binary from examples/github-pr-review/pr-gate-verifier.
	gateBin := filepath.Join(t.TempDir(), "pr-gate")
	buildCmd := exec.CommandContext(ctx, "go", "build", "-o", gateBin,
		filepath.Join(testenv.Root(), "examples", "github-pr-review", "pr-gate-verifier"))
	out, err := buildCmd.CombinedOutput()
	g.Expect(err).NotTo(HaveOccurred(), "build pr-gate-verifier: %s", string(out))

	gh := newMockGitHubServer(t)

	applyExampleFiles(t, g, kube, ns,
		"examples/github-pr-review/01-github-mcp.yaml",
		"examples/github-pr-review/02-schemas.yaml",
		"examples/github-pr-review/03-agents.yaml",
		"examples/github-pr-review/04-verifiers.yaml",
		"examples/github-pr-review/05-recipes.yaml",
		"examples/github-pr-review/06-schedule-and-dispatches.yaml",
		"examples/github-pr-review/07-initial-run.yaml",
	)

	// Point pr-merge-fanout at our local mock GitHub REST API server.
	mergeDisp := &v1.WorkflowDispatch{}
	g.Expect(kube.Get(ctx, client.ObjectKey{Namespace: ns, Name: "pr-merge-fanout"}, mergeDisp)).To(Succeed())
	mergeDisp.Spec.Inputs["apiBase"] = v1.WorkflowRecipeInput(gh.server.URL)
	g.Expect(kube.Update(ctx, mergeDisp)).To(Succeed())

	// Bind all seats in AgentSet/pr-team.
	team := &v1.AgentSet{}
	g.Expect(kube.Get(ctx, client.ObjectKey{Namespace: ns, Name: "pr-team"}, team)).To(Succeed())
	reconcileAgentSetAndBind(t, g, kube, team)
	g.Expect(team.Status.BoundReplicas).To(Equal(int32(6)))

	// Verify 07-initial-run.yaml parses cleanly under workflow.Reconciler without a land step,
	// then delete and drain it so its repository lease is cleanly released before the PR loop.
	initRun := &v1.WorkflowRun{}
	g.Expect(kube.Get(ctx, client.ObjectKey{Namespace: ns, Name: "pr-open-issue-101"}, initRun)).To(Succeed())
	advanceWorkflow(t, g, kube, initRun, 2)
	g.Expect(initRun.Status.Reason).NotTo(Equal("InvalidSpec"))
	g.Expect(kube.Delete(ctx, initRun)).To(Succeed())
	for range 5 {
		r := &workflow.Reconciler{Client: kube, APIReader: kube}
		_, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(initRun)})
		g.Expect(err).NotTo(HaveOccurred())
	}

	watcher := &v1.WorkflowSchedule{}
	g.Expect(kube.Get(ctx, client.ObjectKey{Namespace: ns, Name: "pr-watcher"}, watcher)).To(Succeed())
	openDisp := &v1.WorkflowDispatch{}
	g.Expect(kube.Get(ctx, client.ObjectKey{Namespace: ns, Name: "pr-open-fanout"}, openDisp)).To(Succeed())
	reviseDisp := &v1.WorkflowDispatch{}
	g.Expect(kube.Get(ctx, client.ObjectKey{Namespace: ns, Name: "pr-revise-fanout"}, reviseDisp)).To(Succeed())

	sha1 := strings.Repeat("1", 40)
	sha2 := strings.Repeat("2", 40)
	mergeSHA := strings.Repeat("3", 40)
	now := time.Date(2026, 12, 2, 10, 0, 0, 0, time.UTC)

	// --- Phase 1: Watcher Cycle 1 picks issue #101 -> pr-open-fanout builds, verifies, AI-reviews, opens PR #42. ---
	runWatcherCycle(t, g, kube, watcher, now,
		`{"summary":"Opening PR for issue 101.","changesRequested":[],"readyToMerge":[],`+
			`"nextTasks":[{"name":"issue-101","issueNumber":101,"component":"payments",`+
			`"title":"Enforce idempotency keys","instructions":"Add idempotency key checks."}]}`)
	reconcileDispatchAt(t, g, kube, openDisp, now)
	reconcileDispatchAt(t, g, kube, reviseDisp, now)
	reconcileDispatchAt(t, g, kube, mergeDisp, now)
	g.Expect(openDisp.Status.DispatchedItems).To(Equal(int64(1)))

	openBL := latestOwnedBacklog(t, g, kube, ns, openDisp)
	openVerifyChecked := false
	driveBacklogToSuccess(t, g, kube, openBL, map[string]string{
		"build":     fmt.Sprintf(`{"candidateBranch":"kslip/issue-101","headSha":%q,"summary":"Implemented idempotency keys."}`, sha1),
		"ai-review": fmt.Sprintf(`{"approved":true,"testedCommit":%q,"score":90,"summary":"Clean implementation."}`, sha1),
		"open-pr": fmt.Sprintf(`{"prNumber":42,"prUrl":"https://github.com/acme/checkout/pull/42",`+
			`"headBranch":"kslip/issue-101","headSha":%q,"issueNumber":101,"summary":"Opened PR #42."}`, sha1),
	}, func(stepName string, job *batchv1.Job) bool {
		g.Expect(stepName).To(Equal("verify"))
		env := envMap(job.Spec.Template.Spec.Containers[0].Env)
		g.Expect(env["KSLIP_PARAM_REPOSITORY"]).To(Equal("acme/checkout"))
		g.Expect(env["KSLIP_INPUT_CANDIDATEBRANCH"]).To(Equal("kslip/issue-101"))
		g.Expect(env["KSLIP_INPUT_CANDIDATECOMMIT"]).To(Equal(sha1))
		openVerifyChecked = true
		return true
	})
	g.Expect(openVerifyChecked).To(BeTrue())
	gh.openPR(42, "kslip/issue-101", sha1)

	// --- Phase 2: Human requests changes -> Watcher Cycle 2 -> pr-revise-fanout revises PR #42 to sha2. ---
	gh.addReview(42, "alice", "User", "CHANGES_REQUESTED", sha1)
	now = now.Add(3 * time.Minute)
	runWatcherCycle(t, g, kube, watcher, now,
		fmt.Sprintf(`{"summary":"PR #42 needs revisions.","changesRequested":[{"name":"pr-42","prNumber":42,`+
			`"headBranch":"kslip/issue-101","headSha":%q,"issueNumber":101,"component":"payments",`+
			`"reviewFeedback":"Add conflict test for duplicate keys"}],"readyToMerge":[],"nextTasks":[]}`, sha1))
	reconcileDispatchAt(t, g, kube, reviseDisp, now)
	g.Expect(reviseDisp.Status.DispatchedItems).To(Equal(int64(1)))

	reviseBL := latestOwnedBacklog(t, g, kube, ns, reviseDisp)
	driveBacklogToSuccess(t, g, kube, reviseBL, map[string]string{
		"revise":    fmt.Sprintf(`{"candidateBranch":"kslip/issue-101","headSha":%q,"summary":"Added duplicate key conflict test."}`, sha2),
		"ai-review": fmt.Sprintf(`{"approved":true,"testedCommit":%q,"score":94,"summary":"Human feedback addressed."}`, sha2),
		"reply-pr": fmt.Sprintf(`{"prNumber":42,"headBranch":"kslip/issue-101","headSha":%q,`+
			`"addressedComments":1,"summary":"Pushed revision and re-requested review."}`, sha2),
	}, func(_ string, _ *batchv1.Job) bool { return true })
	gh.pushPRCommit(42, sha2)

	// Confirm the compiled pr-gate verifier REJECTS PR #42 while alice's CHANGES_REQUESTED is still active.
	code, diag := execPRGateBinary(t, gateBin, []corev1.EnvVar{
		{Name: "KSLIP_PARAM_API_BASE", Value: gh.server.URL},
		{Name: "KSLIP_PARAM_REPOSITORY", Value: "acme/checkout"},
		{Name: "KSLIP_PARAM_PR_NUMBER", Value: "42"},
		{Name: "KSLIP_PARAM_HEAD_SHA", Value: sha2},
		{Name: "KSLIP_PARAM_MIN_APPROVALS", Value: "1"},
		{Name: "KSLIP_PARAM_REQUIRE_CHECKS", Value: "true"},
		{Name: "KSLIP_PARAM_EXCLUDE_AUTHOR", Value: "kslip-bot"},
	})
	g.Expect(code).To(Equal(1))
	g.Expect(diag).To(ContainSubstring("active changes requested by alice"))

	// --- Phase 3: Human approves sha2 + checks pass -> pr-gate-verifier passes -> merger merges PR #42. ---
	gh.addReview(42, "alice", "User", "APPROVED", sha2)
	gh.setCheckSuccess(sha2, "unit-tests")
	now = now.Add(3 * time.Minute)
	runWatcherCycle(t, g, kube, watcher, now,
		fmt.Sprintf(`{"summary":"PR #42 approved and checks green.","changesRequested":[],`+
			`"readyToMerge":[{"name":"pr-42","prNumber":42,"headBranch":"kslip/issue-101",`+
			`"headSha":%q,"issueNumber":101,"title":"Enforce idempotency keys"}],"nextTasks":[]}`, sha2))
	reconcileDispatchAt(t, g, kube, mergeDisp, now)
	g.Expect(mergeDisp.Status.DispatchedItems).To(Equal(int64(1)))

	mergeBL := latestOwnedBacklog(t, g, kube, ns, mergeDisp)
	gateRan := false
	driveBacklogToSuccess(t, g, kube, mergeBL, map[string]string{
		"merge-pr": fmt.Sprintf(`{"merged":true,"prNumber":42,"mergeCommit":%q,"issueNumber":101,"summary":"Merged PR #42."}`, mergeSHA),
	}, func(stepName string, job *batchv1.Job) bool {
		g.Expect(stepName).To(Equal("verify-approval"))
		exitCode, termDiag := execPRGateBinary(t, gateBin, job.Spec.Template.Spec.Containers[0].Env)
		g.Expect(exitCode).To(Equal(0), "pr-gate-verifier rejected approved PR: %s", termDiag)
		gateRan = true
		return true
	})
	g.Expect(gateRan).To(BeTrue())

	// Execute the real compare-and-swap merge call against the mock GitHub API.
	gh.mergeViaAPI(t, g, 42, sha2, mergeSHA)
	g.Expect(gh.isMerged(42)).To(BeTrue())

	// --- Phase 4: Watcher Cycle 4 sees PR #42 merged (with priorCycle carried forward) and continues to issue #102. ---
	now = now.Add(3 * time.Minute)
	cycle4Run := runWatcherCycle(t, g, kube, watcher, now,
		`{"summary":"PR #42 merged; dispatching next issue #102.","changesRequested":[],"readyToMerge":[],`+
			`"nextTasks":[{"name":"issue-102","issueNumber":102,"component":"billing",`+
			`"title":"Half-even tax rounding","instructions":"Apply half-even tax rounding."}]}`)
	g.Expect(cycle4Run.Spec.Steps[0].Agent.Instructions).To(ContainSubstring(`"priorCycle"`))

	reconcileDispatchAt(t, g, kube, openDisp, now)
	g.Expect(openDisp.Status.DispatchedItems).To(Equal(int64(2)))
	nextBL := latestOwnedBacklog(t, g, kube, ns, openDisp)
	g.Expect(nextBL.Spec.Items[0].Name).To(Equal("issue-102"))
	advanceBacklog(t, kube, nextBL, 4)
	g.Expect(nextBL.Status.Phase).To(Equal(v1.BacklogRunning))
}

// --- Example loading and controller driving helpers ---

func newExampleTestEnv(t *testing.T, g Gomega, prefix string) (client.WithWatch, string) {
	t.Helper()
	kube, err := client.NewWithWatch(cfg, client.Options{Scheme: NewScheme()})
	g.Expect(err).NotTo(HaveOccurred())
	ns := &corev1.Namespace{}
	ns.GenerateName = prefix
	createWorkflowTestObject(t, g, kube, ns)
	return kube, ns.Name
}

func applyExampleFiles(t *testing.T, g Gomega, kube client.Client, ns string, relPaths ...string) {
	t.Helper()
	ctx := t.Context()
	for _, rel := range relPaths {
		raw, err := os.ReadFile(filepath.Join(testenv.Root(), rel))
		g.Expect(err).NotTo(HaveOccurred(), "read %s", rel)
		dec := yaml.NewYAMLOrJSONDecoder(bytes.NewReader(raw), 4096)
		for {
			obj := &unstructured.Unstructured{}
			if err := dec.Decode(obj); errors.Is(err, io.EOF) {
				break
			} else {
				g.Expect(err).NotTo(HaveOccurred(), "decode %s", rel)
			}
			if len(obj.Object) == 0 {
				continue
			}
			if obj.GetKind() == "Verifier" {
				g.Expect(unstructured.SetNestedStringSlice(obj.Object, []string{ns}, "spec", "allowedNamespaces")).To(Succeed())
			} else {
				obj.SetNamespace(ns)
			}
			if err := kube.Create(ctx, obj); apierrors.IsAlreadyExists(err) {
				existing := &unstructured.Unstructured{}
				existing.SetGroupVersionKind(obj.GroupVersionKind())
				g.Expect(kube.Get(ctx, client.ObjectKeyFromObject(obj), existing)).To(Succeed())
				obj.SetResourceVersion(existing.GetResourceVersion())
				g.Expect(kube.Update(ctx, obj)).To(Succeed(), "update %s (%s/%s)", rel, obj.GetKind(), obj.GetName())
			} else {
				g.Expect(err).NotTo(HaveOccurred(), "create %s (%s/%s)", rel, obj.GetKind(), obj.GetName())
				cleanupObj := obj.DeepCopy()
				t.Cleanup(func() { _ = kube.Delete(context.Background(), cleanupObj) })
			}
		}
	}
}

func reconcileAgentSetAndBind(t *testing.T, g Gomega, kube client.Client, set *v1.AgentSet) {
	t.Helper()
	ctx := t.Context()
	r := &controller.AgentSetReconciler{Client: kube, Recorder: events.NewFakeRecorder(32)}
	key := client.ObjectKeyFromObject(set)
	_, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: key})
	g.Expect(err).NotTo(HaveOccurred())

	var claims v1.AgentClaimList
	g.Expect(kube.List(ctx, &claims, client.InNamespace(set.Namespace),
		client.MatchingLabels{v1.LabelAgentSetName: set.Name})).To(Succeed())
	for i := range claims.Items {
		c := &claims.Items[i]
		c.Status = v1.AgentClaimStatus{
			Phase:   v1.AgentClaimBound,
			Session: &v1.BoundSession{ID: "session-" + c.Name},
		}
		g.Expect(kube.Status().Update(ctx, c)).To(Succeed())
	}
	_, err = r.Reconcile(ctx, ctrl.Request{NamespacedName: key})
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(kube.Get(ctx, key, set)).To(Succeed())
}

func reconcileLeases(t *testing.T, g Gomega, kube client.Client, ns string) {
	t.Helper()
	ctx := t.Context()
	r := &controller.PathLeaseReconciler{Client: kube, Recorder: events.NewFakeRecorder(32)}
	var list v1.PathLeaseList
	g.Expect(kube.List(ctx, &list, client.InNamespace(ns))).To(Succeed())
	seen := map[string]bool{}
	for i := range list.Items {
		repo := list.Items[i].Spec.Repository
		if seen[repo] {
			continue
		}
		seen[repo] = true
		_, err := r.Reconcile(ctx, ctrl.Request{Namespace: ns, Name: repo})
		g.Expect(err).NotTo(HaveOccurred())
	}
}

func expectLeaseState(t *testing.T, g Gomega, kube client.Client, ns, name string, phase v1.PathLeasePhase, mergeReady bool) {
	t.Helper()
	lease := &v1.PathLease{}
	g.Expect(kube.Get(t.Context(), client.ObjectKey{Namespace: ns, Name: name}, lease)).To(Succeed())
	g.Expect(lease.Status.Phase).To(Equal(phase), "lease %s phase", name)
	g.Expect(meta.IsStatusConditionTrue(lease.Status.Conditions, v1.PathLeaseConditionMergeReady)).To(Equal(mergeReady),
		"lease %s MergeReady", name)
}

func reconcileScheduleAt(t *testing.T, g Gomega, kube client.Client, sched *v1.WorkflowSchedule, now time.Time) {
	t.Helper()
	r := &schedule.Reconciler{
		Client: kube, APIReader: kube, Recorder: events.NewFakeRecorder(32), Now: func() time.Time { return now },
	}
	key := client.ObjectKeyFromObject(sched)
	_, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: key})
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(kube.Get(t.Context(), key, sched)).To(Succeed())
}

func reconcileDispatchAt(t *testing.T, g Gomega, kube client.Client, disp *v1.WorkflowDispatch, now time.Time) {
	t.Helper()
	r := &dispatch.Reconciler{
		Client: kube, APIReader: kube, Recorder: events.NewFakeRecorder(32), Now: func() time.Time { return now },
	}
	key := client.ObjectKeyFromObject(disp)
	_, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: key})
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(kube.Get(t.Context(), key, disp)).To(Succeed())
}

func driveWorkflowRun(
	t *testing.T, g Gomega, kube client.Client, run *v1.WorkflowRun,
	agentOutputs map[string]string, onVerifyJob func(stepName string, job *batchv1.Job) bool,
) {
	t.Helper()
	ctx := t.Context()
	wfRec := &workflow.Reconciler{Client: kube, APIReader: kube, Recorder: events.NewFakeRecorder(64)}
	key := client.ObjectKeyFromObject(run)

	for range 40 {
		_, err := wfRec.Reconcile(ctx, ctrl.Request{NamespacedName: key})
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(kube.Get(ctx, key, run)).To(Succeed())
		if run.Status.Phase.Terminal() {
			_, err = wfRec.Reconcile(ctx, ctrl.Request{NamespacedName: key})
			g.Expect(err).NotTo(HaveOccurred())
			reconcileLeases(t, g, kube, run.Namespace)
			return
		}
		reconcileLeases(t, g, kube, run.Namespace)
		for _, step := range run.Status.Steps {
			if step.Phase != v1.WorkflowStepRunning {
				continue
			}
			if step.AssignmentName != "" {
				work := &v1.Assignment{}
				if err := kube.Get(ctx, client.ObjectKey{Namespace: run.Namespace, Name: step.AssignmentName}, work); err == nil &&
					work.Status.Phase == "" {
					data, ok := agentOutputs[step.Name]
					g.Expect(ok).To(BeTrue(), "missing scripted output for step %q", step.Name)
					work.Status = v1.AssignmentStatus{Phase: v1.AssignmentSucceeded, Data: data}
					g.Expect(kube.Status().Update(ctx, work)).To(Succeed())
				}
			}
			if step.Verification != nil && len(step.Verification.Attempts) > 0 {
				attempt := step.Verification.Attempts[len(step.Verification.Attempts)-1]
				job := &batchv1.Job{}
				if err := kube.Get(ctx, client.ObjectKey{Namespace: run.Namespace, Name: attempt.Job}, job); err == nil &&
					len(job.Status.Conditions) == 0 {
					passed := true
					if onVerifyJob != nil {
						passed = onVerifyJob(step.Name, job)
					}
					nowTime := metav1.Now()
					job.Status.StartTime = &nowTime
					if passed {
						job.Status.CompletionTime = &nowTime
						job.Status.Succeeded = 1
						job.Status.Conditions = []batchv1.JobCondition{
							{Type: batchv1.JobSuccessCriteriaMet, Status: corev1.ConditionTrue},
							{Type: batchv1.JobComplete, Status: corev1.ConditionTrue},
						}
					} else {
						job.Status.Failed = 1
						job.Status.Conditions = []batchv1.JobCondition{
							{Type: batchv1.JobFailureTarget, Status: corev1.ConditionTrue},
							{Type: batchv1.JobFailed, Status: corev1.ConditionTrue},
						}
					}
					g.Expect(kube.Status().Update(ctx, job)).To(Succeed())
				}
			}
		}
	}
	t.Fatalf("WorkflowRun %s did not reach terminal phase: %+v", run.Name, run.Status)
}

func runWatcherCycle(
	t *testing.T, g Gomega, kube client.Client, watcher *v1.WorkflowSchedule, now time.Time, triageJSON string,
) *v1.WorkflowRun {
	t.Helper()
	reconcileScheduleAt(t, g, kube, watcher, now)
	g.Expect(watcher.Status.ActiveRun).NotTo(BeEmpty())
	run := &v1.WorkflowRun{}
	g.Expect(kube.Get(t.Context(), client.ObjectKey{Namespace: watcher.Namespace, Name: watcher.Status.ActiveRun}, run)).To(Succeed())
	driveWorkflowRun(t, g, kube, run, map[string]string{"triage": triageJSON}, nil)
	g.Expect(run.Status.Phase).To(Equal(v1.WorkflowRunSucceeded))
	reconcileScheduleAt(t, g, kube, watcher, now.Add(5*time.Second))
	return run
}

func latestOwnedBacklog(t *testing.T, g Gomega, kube client.Client, ns string, disp *v1.WorkflowDispatch) *v1.WorkflowBacklog {
	t.Helper()
	var list v1.WorkflowBacklogList
	g.Expect(kube.List(t.Context(), &list, client.InNamespace(ns))).To(Succeed())
	var latest *v1.WorkflowBacklog
	for i := range list.Items {
		bl := &list.Items[i]
		if !metav1.IsControlledBy(bl, disp) {
			continue
		}
		if latest == nil || bl.CreationTimestamp.After(latest.CreationTimestamp.Time) ||
			(bl.CreationTimestamp.Equal(&latest.CreationTimestamp) && bl.Name > latest.Name) {
			latest = bl
		}
	}
	g.Expect(latest).NotTo(BeNil(), "expected a WorkflowBacklog owned by %s", disp.Name)
	return latest
}

func driveBacklogToSuccess(
	t *testing.T, g Gomega, kube client.Client, bl *v1.WorkflowBacklog,
	agentOutputs map[string]string, onVerifyJob func(stepName string, job *batchv1.Job) bool,
) {
	t.Helper()
	advanceBacklog(t, kube, bl, 4)
	g.Expect(bl.Status.Phase).To(Equal(v1.BacklogRunning))
	run := newestBacklogRun(t, kube, bl)
	driveWorkflowRun(t, g, kube, run, agentOutputs, onVerifyJob)
	g.Expect(run.Status.Phase).To(Equal(v1.WorkflowRunSucceeded))
	advanceBacklog(t, kube, bl, 4)
	g.Expect(bl.Status.Phase).To(Equal(v1.BacklogSucceeded))
}

func envMap(vars []corev1.EnvVar) map[string]string {
	out := make(map[string]string, len(vars))
	for _, v := range vars {
		out[v.Name] = v.Value
	}
	return out
}

func execPRGateBinary(t *testing.T, binPath string, jobEnv []corev1.EnvVar) (int, string) {
	t.Helper()
	termLog := filepath.Join(t.TempDir(), "termination-log")
	cmd := exec.CommandContext(t.Context(), binPath)
	cmd.Env = []string{"TERMINATION_LOG_PATH=" + termLog}
	for _, e := range jobEnv {
		cmd.Env = append(cmd.Env, e.Name+"="+e.Value)
	}
	out, err := cmd.CombinedOutput()
	diagBytes, _ := os.ReadFile(termLog)
	diag := strings.TrimSpace(string(diagBytes))
	if diag == "" {
		diag = strings.TrimSpace(string(out))
	}
	if err == nil {
		return 0, diag
	}
	if exitErr, ok := errors.AsType[*exec.ExitError](err); ok {
		return exitErr.ExitCode(), diag
	}
	t.Fatalf("execute pr-gate binary: %v (%s)", err, string(out))
	return -1, diag
}

// --- Stateful mock GitHub REST API server for PR lifecycle testing ---

type mockPR struct {
	Number     int
	HeadBranch string
	HeadSHA    string
	State      string
	Merged     bool
	MergeSHA   string
	Reviews    []map[string]any
}

type mockGitHubServer struct {
	mu     sync.Mutex
	prs    map[int]*mockPR
	checks map[string][]map[string]any
	server *httptest.Server
}

func newMockGitHubServer(t *testing.T) *mockGitHubServer {
	t.Helper()
	m := &mockGitHubServer{
		prs:    map[int]*mockPR{},
		checks: map[string][]map[string]any{},
	}
	m.server = httptest.NewServer(http.HandlerFunc(m.handle))
	t.Cleanup(m.server.Close)
	return m
}

func (m *mockGitHubServer) openPR(num int, branch, sha string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.prs[num] = &mockPR{Number: num, HeadBranch: branch, HeadSHA: sha, State: "open"}
}

func (m *mockGitHubServer) pushPRCommit(num int, sha string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.prs[num].HeadSHA = sha
}

func (m *mockGitHubServer) addReview(num int, login, userType, state, commitID string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.prs[num].Reviews = append(m.prs[num].Reviews, map[string]any{
		"state":     state,
		"commit_id": commitID,
		"user":      map[string]any{"login": login, "type": userType},
	})
}

func (m *mockGitHubServer) setCheckSuccess(sha, name string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.checks[sha] = append(m.checks[sha], map[string]any{
		"name":       name,
		"status":     "completed",
		"conclusion": "success",
	})
}

func (m *mockGitHubServer) isMerged(num int) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	pr := m.prs[num]
	return pr != nil && pr.Merged
}

func (m *mockGitHubServer) mergeViaAPI(t *testing.T, g Gomega, num int, expectedSHA, mergeSHA string) {
	t.Helper()
	payload, err := json.Marshal(map[string]string{"sha": expectedSHA, "merge_commit_sha": mergeSHA})
	g.Expect(err).NotTo(HaveOccurred())
	req, err := http.NewRequestWithContext(t.Context(), http.MethodPut,
		fmt.Sprintf("%s/repos/acme/checkout/pulls/%d/merge", m.server.URL, num), bytes.NewReader(payload))
	g.Expect(err).NotTo(HaveOccurred())
	resp, err := m.server.Client().Do(req)
	g.Expect(err).NotTo(HaveOccurred())
	defer func() { _ = resp.Body.Close() }()
	g.Expect(resp.StatusCode).To(Equal(http.StatusOK))
}

func (m *mockGitHubServer) handle(w http.ResponseWriter, r *http.Request) {
	m.mu.Lock()
	defer m.mu.Unlock()
	w.Header().Set("Content-Type", "application/json")

	const prefix = "/repos/acme/checkout/"
	if !strings.HasPrefix(r.URL.Path, prefix) {
		http.NotFound(w, r)
		return
	}
	rest := strings.TrimPrefix(r.URL.Path, prefix)

	if after, ok := strings.CutPrefix(rest, "commits/"); ok {
		parts := strings.Split(after, "/")
		if len(parts) != 2 {
			http.NotFound(w, r)
			return
		}
		sha, leaf := parts[0], parts[1]
		switch leaf {
		case "check-runs":
			_ = json.NewEncoder(w).Encode(map[string]any{"check_runs": m.checks[sha]})
		case "status":
			_ = json.NewEncoder(w).Encode(map[string]any{"state": "success", "total_count": 0})
		default:
			http.NotFound(w, r)
		}
		return
	}

	if after, ok := strings.CutPrefix(rest, "pulls/"); ok {
		parts := strings.Split(after, "/")
		var num int
		if _, err := fmt.Sscanf(parts[0], "%d", &num); err != nil {
			http.NotFound(w, r)
			return
		}
		pr, ok := m.prs[num]
		if !ok {
			http.NotFound(w, r)
			return
		}
		switch {
		case len(parts) == 1 && r.Method == http.MethodGet:
			_ = json.NewEncoder(w).Encode(map[string]any{
				"number": pr.Number,
				"state":  pr.State,
				"draft":  false,
				"head":   map[string]any{"ref": pr.HeadBranch, "sha": pr.HeadSHA},
			})
		case len(parts) == 2 && parts[1] == "reviews" && r.Method == http.MethodGet:
			_ = json.NewEncoder(w).Encode(pr.Reviews)
		case len(parts) == 2 && parts[1] == "merge" && r.Method == http.MethodPut:
			var body struct {
				SHA            string `json:"sha"`
				MergeCommitSHA string `json:"merge_commit_sha"`
			}
			if err := json.NewDecoder(r.Body).Decode(&body); err != nil || body.SHA != pr.HeadSHA {
				http.Error(w, "head sha mismatch", http.StatusConflict)
				return
			}
			pr.State = "closed"
			pr.Merged = true
			pr.MergeSHA = body.MergeCommitSHA
			_ = json.NewEncoder(w).Encode(map[string]any{"merged": true, "sha": pr.MergeSHA})
		default:
			http.NotFound(w, r)
		}
		return
	}
	http.NotFound(w, r)
}

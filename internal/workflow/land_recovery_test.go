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
	"net/http/cgi"
	"net/http/httptest"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	v1 "github.com/kslip-dev/kslip/api/v1alpha1"
	"github.com/kslip-dev/kslip/internal/change"
)

func TestRecoverLandingAfterTargetChanges(t *testing.T) {
	g := NewWithT(t)
	root := t.TempDir()
	bare := filepath.Join(root, "repo.git")
	git := func(args ...string) string {
		return recoveryGit(t, bare, args...)
	}
	git("init", "--bare")
	git("config", "user.name", "kslip Test")
	git("config", "user.email", "kslip@example.com")
	git("config", "http.receivepack", "true")
	tree := git("mktree")
	original := git("commit-tree", tree, "-m", "original")
	middle := git("commit-tree", tree, "-p", original, "-m", "middle")
	candidate := git("commit-tree", tree, "-p", middle, "-m", "candidate")
	diverged := git("commit-tree", tree, "-p", original, "-m", "diverged")
	git("update-ref", "refs/heads/candidate", candidate)

	gitPath, err := exec.LookPath("git")
	g.Expect(err).NotTo(HaveOccurred())
	server := httptest.NewServer(&cgi.Handler{
		Path: gitPath,
		Args: []string{"http-backend"},
		Env:  []string{"GIT_PROJECT_ROOT=" + root, "GIT_HTTP_EXPORT_ALL=1"},
	})
	t.Cleanup(server.Close)
	repository := server.URL + "/repo.git"

	for _, test := range []struct {
		name       string
		tip        string
		wantReason string
		wantTip    string
		wantPhase  v1.WorkflowRunPhase
	}{
		{name: "ancestor", tip: middle, wantReason: "Landed", wantTip: candidate, wantPhase: v1.WorkflowRunSucceeded},
		{name: "diverged", tip: diverged, wantReason: "TargetAdvanced", wantTip: diverged, wantPhase: v1.WorkflowRunFailed},
		{name: "missing", wantReason: "TargetMissing", wantPhase: v1.WorkflowRunFailed},
	} {
		t.Run(test.name, func(t *testing.T) {
			g := NewWithT(t)
			target := "refs/heads/" + test.name
			if test.tip != "" {
				git("update-ref", target, test.tip)
			}
			run := recoveringRun(repository, test.name, original, candidate)
			kube, lease := recoveringRunClient(t, g, run, repository)
			key := client.ObjectKeyFromObject(run)
			ctx := t.Context()

			// Start with a durable intent whose push lost the comparison. An
			// expired readback window lets recovery proceed without sleeping.
			for range 4 {
				r := &Reconciler{Client: kube}
				_, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: key})
				g.Expect(err).NotTo(HaveOccurred())
			}
			g.Expect(kube.Get(ctx, key, run)).To(Succeed())
			g.Expect(run.Status.Phase).To(Equal(test.wantPhase))
			g.Expect(run.Status.Steps[1].Reason).To(Equal(test.wantReason))
			g.Expect(run.Status.Steps[1].Push).To(BeNil())
			g.Expect(apierrors.IsNotFound(kube.Get(ctx, client.ObjectKeyFromObject(lease), lease))).To(BeTrue())

			if test.wantTip == "" {
				tip := exec.CommandContext(ctx, gitPath, "-C", bare, "ls-remote", "--refs", ".", target)
				g.Expect(tip.Output()).To(BeEmpty())
				return
			}
			g.Expect(git("rev-parse", target)).To(Equal(test.wantTip))
			if test.wantPhase == v1.WorkflowRunSucceeded {
				g.Expect(run.Status.Steps[1].LandedCommit).To(Equal(candidate))
			}
		})
	}
}

func recoveringRun(repository, target, original, candidate string) *v1.WorkflowRun {
	build := "build"
	run := &v1.WorkflowRun{
		Spec: v1.WorkflowRunSpec{AgentSet: "team", Steps: []v1.WorkflowStep{
			{Name: build, Agent: &v1.WorkflowAgentStep{Group: build, Instructions: "Build the candidate."}},
			{Name: "land", DependsOn: []string{build}, Land: &v1.WorkflowLandStep{
				Repository: repository, TargetBranch: target, Writes: []v1.PathPattern{"**"},
				CandidateBranch: v1.WorkflowFieldRef{Step: build, Field: "branch"},
				Commit:          v1.WorkflowFieldRef{Step: build, Field: "commit"},
			}},
		}},
		Status: v1.WorkflowRunStatus{
			Phase:    v1.WorkflowRunRunning,
			Deadline: new(metav1.NewTime(time.Now().Add(time.Minute))),
			Steps: []v1.WorkflowStepStatus{
				{Name: build, Phase: v1.WorkflowStepSucceeded, Output: &apiextensionsv1.JSON{
					Raw: []byte(`{"branch":"candidate","commit":"` + candidate + `"}`),
				}},
				{Name: "land", Phase: v1.WorkflowStepRunning, LeaseUID: "lease-id", Push: &v1.WorkflowPushIntent{
					Target: original, Commit: candidate, ReadAfter: metav1.NewMicroTime(time.Now().Add(-time.Second)),
				}},
			},
		},
	}
	run.Name, run.Namespace, run.UID = "recovery", "team", "run-id"
	run.Finalizers = []string{runFinalizer}
	return run
}

func recoveringRunClient(t *testing.T, g Gomega, run *v1.WorkflowRun, repository string) (client.Client, *v1.PathLease) {
	t.Helper()
	name := (runState{run: run}).childKey("lease", "land").Name
	key, err := change.RepositoryKey(repository)
	g.Expect(err).NotTo(HaveOccurred())
	lease := &v1.PathLease{
		Spec: v1.PathLeaseSpec{
			Repository: key, Holder: name, Mode: v1.PathLeaseOrdered, Writes: []v1.PathPattern{"**"}, LeaseDurationSeconds: 300,
			RenewTime: new(metav1.NewMicroTime(time.Now())),
		},
		Status: v1.PathLeaseStatus{
			Phase: v1.PathLeaseHeld,
			Conditions: []metav1.Condition{{
				Type: v1.PathLeaseConditionMergeReady, Status: metav1.ConditionTrue, Reason: v1.ReasonNoEarlierConflicts,
			}},
		},
	}
	lease.Name, lease.Namespace, lease.UID = name, run.Namespace, run.Status.Steps[1].LeaseUID

	scheme := runtime.NewScheme()
	g.Expect(corev1.AddToScheme(scheme)).To(Succeed())
	g.Expect(v1.AddToScheme(scheme)).To(Succeed())
	return fake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(run, lease).WithObjects(run, lease).Build(), lease
}

func TestWorkflowRunStoppingUnblocksWhenCredentialsSecretIsMissing(t *testing.T) {
	g := NewWithT(t)
	repo := "https://git.example.com/acme/repo.git"
	run := recoveringRun(repo, "main", strings.Repeat("a", 40), strings.Repeat("b", 40))
	run.Spec.Steps[1].Land.GitCredentialsSecretRef = &v1.GitCredentialsReference{Name: "deleted-secret"}
	run.Status.Phase = v1.WorkflowRunStopping
	run.Status.Reason = "Canceled"

	kube, lease := recoveringRunClient(t, g, run, repo)
	reconciler := &Reconciler{Client: kube}
	key := client.ObjectKeyFromObject(run)

	// Pass 1 clears Push on ErrInvalidCredentials; Pass 2 releases the lease and settles.
	for range 2 {
		_, err := reconciler.Reconcile(t.Context(), ctrl.Request{NamespacedName: key})
		g.Expect(err).NotTo(HaveOccurred())
	}
	g.Expect(kube.Get(t.Context(), key, run)).To(Succeed())
	g.Expect(run.Status.Phase).To(Equal(v1.WorkflowRunCanceled))
	g.Expect(run.Status.Steps[1].Push).To(BeNil())
	g.Expect(apierrors.IsNotFound(kube.Get(t.Context(), client.ObjectKeyFromObject(lease), &v1.PathLease{}))).To(BeTrue())
}

func TestStepLevelLandAcquireLeaseAndEnqueueLeaseRun(t *testing.T) {
	g := NewWithT(t)
	reqs := enqueueLeaseRun(t.Context(), &v1.PathLease{
		Namespace:   "team",
		Name:        "lease-1",
		Annotations: map[string]string{leaseRunAnnotation: "run-1"},
	})
	g.Expect(reqs).To(HaveLen(1))
	g.Expect(reqs[0].Name).To(Equal("run-1"))
	g.Expect(enqueueLeaseRun(t.Context(), &v1.PathLease{Namespace: "team", Name: "lease-2"})).To(BeEmpty())

	repo := "https://git.example.com/acme/repo.git"
	run := recoveringRun(repo, "main", strings.Repeat("a", 40), strings.Repeat("b", 40))
	run.Status.Steps[1].Phase = v1.WorkflowStepDispatching
	run.Status.Steps[1].LeaseUID = ""
	run.Status.Steps[1].Push = nil

	scheme := runtime.NewScheme()
	g.Expect(corev1.AddToScheme(scheme)).To(Succeed())
	g.Expect(v1.AddToScheme(scheme)).To(Succeed())
	kube := fake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(run, &v1.PathLease{}).WithObjects(run).Build()

	reconciler := &Reconciler{Client: kube}
	key := client.ObjectKeyFromObject(run)
	_, err := reconciler.Reconcile(t.Context(), ctrl.Request{NamespacedName: key})
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(kube.Get(t.Context(), key, run)).To(Succeed())
	g.Expect(run.Status.Steps[1].Phase).To(Equal(v1.WorkflowStepRunning))
	g.Expect(run.Status.Steps[1].Reason).To(Equal(waitingForLease))

	// A lease created by acquireLease exists; deleting it before renewal triggers LeaseLost.
	leaseName := (runState{run: run}).childKey("lease", "land").Name
	lease := &v1.PathLease{}
	g.Expect(kube.Get(t.Context(), client.ObjectKey{Namespace: "team", Name: leaseName}, lease)).To(Succeed())
	g.Expect(lease.Annotations[leaseRunAnnotation]).To(Equal(run.Name))

	// Mark LeaseUID and delete lease -> next reconcile fails step with LeaseLost.
	run.Status.Steps[1].LeaseUID = "missing-uid"
	g.Expect(kube.Status().Update(t.Context(), run)).To(Succeed())
	g.Expect(kube.Delete(t.Context(), lease)).To(Succeed())
	_, err = reconciler.Reconcile(t.Context(), ctrl.Request{NamespacedName: key})
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(kube.Get(t.Context(), key, run)).To(Succeed())
	g.Expect(run.Status.Steps[1].Phase).To(Equal(v1.WorkflowStepFailed))
	g.Expect(run.Status.Steps[1].Reason).To(Equal("LeaseLost"))
}

func TestReserveRepositoryClearsStaleWaitingForLeaseReason(t *testing.T) {
	g := NewWithT(t)
	scheme := runtime.NewScheme()
	g.Expect(v1.AddToScheme(scheme)).To(Succeed())

	run := &v1.WorkflowRun{
		Namespace: "team", Name: "repo-run", UID: "repo-run-uid",
		Spec: v1.WorkflowRunSpec{
			AgentSet: "crew",
			RepositoryLease: &v1.WorkflowRepositoryLease{
				Repository:   "https://git.example.com/acme/repo.git",
				TargetBranch: "main",
				Writes:       []v1.PathPattern{"pkg/**"},
			},
		},
		Status: v1.WorkflowRunStatus{
			Phase:              v1.WorkflowRunRunning,
			Reason:             waitingForLease,
			BaseCommit:         strings.Repeat("a", 40),
			RepositoryLeaseUID: "repo-lease-uid",
		},
	}
	leaseName := run.RepositoryLeaseName()
	lease := &v1.PathLease{
		Namespace: "team", Name: leaseName, UID: "repo-lease-uid", Generation: 2,
		Spec: v1.PathLeaseSpec{
			Repository: "git.example.com/acme/repo", Holder: leaseName, Mode: v1.PathLeaseOrdered,
			Writes: []v1.PathPattern{"pkg/**"}, LeaseDurationSeconds: 300,
			RenewTime: new(metav1.NewMicroTime(time.Now().Add(time.Minute))),
		},
		Status: v1.PathLeaseStatus{
			Phase: v1.PathLeaseHeld, ObservedGeneration: 2,
		},
	}
	kube := fake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(run, lease).WithObjects(run, lease).Build()
	s := runState{Reconciler: &Reconciler{Client: kube}, run: run}
	ready, err := s.reserveRepository(t.Context())
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(ready).To(BeTrue())
	g.Expect(run.Status.Reason).To(BeEmpty())
}

func TestLandingResultPopulatesOutsideAndConflictingPaths(t *testing.T) {
	g := NewWithT(t)

	s := runState{run: &v1.WorkflowRun{}}
	step := &v1.WorkflowStepStatus{Name: "land"}
	_, err := s.landingResult(step, change.MergeResult{}, &change.OutsideLeaseError{
		Paths: []string{"api/types.go", "go.sum"},
	})
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(step.Reason).To(Equal("OutsideLease"))
	g.Expect(step.OutsidePaths).To(Equal([]string{"api/types.go", "go.sum"}))
	g.Expect(step.Message).To(ContainSubstring("api/types.go"))

	s2 := runState{run: &v1.WorkflowRun{}}
	step2 := &v1.WorkflowStepStatus{Name: "land"}
	liveSHA := strings.Repeat("b", 40)
	_, err = s2.landingResult(step2, change.MergeResult{
		Moved:            true,
		BaseCommit:       liveSHA,
		ConflictingPaths: []string{"go.mod", "pkg/api/schema.go"},
	}, nil)
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(step2.Reason).To(Equal("TargetAdvanced"))
	g.Expect(step2.ConflictingPaths).To(Equal([]string{"go.mod", "pkg/api/schema.go"}))
	g.Expect(step2.Message).To(ContainSubstring(liveSHA))
	g.Expect(step2.Message).To(ContainSubstring("go.mod"))
}

func recoveryGit(t *testing.T, bare string, args ...string) string {
	t.Helper()
	cmd := exec.CommandContext(t.Context(), "git", append([]string{"--git-dir", bare}, args...)...)
	output, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("git %v: %v\n%s", args, err, output)
	}
	return strings.TrimSpace(string(output))
}

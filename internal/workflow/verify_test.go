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

package workflow

import (
	"context"
	"fmt"
	"net/http/cgi"
	"net/http/httptest"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	. "github.com/onsi/gomega"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	v1 "github.com/tflynn3/slipway/api/v1alpha1"
)

const testVerifierImagePrefix = "example.org/verifier@sha256:"

func TestVerifiedWorkflowLandsOnlyOnTheVerifiedBase(t *testing.T) {
	for _, drift := range []bool{false, true} {
		t.Run(fmt.Sprintf("target-drift-%t", drift), func(t *testing.T) {
			g := NewWithT(t)
			f := newVerifiedRunFixture(t, g)
			ctx := t.Context()
			f.advance(4)
			lease := &v1.PathLease{}
			leaseKey := f.key
			leaseKey.Name = "workflow-run-id-lease-repository"
			g.Expect(f.kube.Get(ctx, leaseKey, lease)).To(Succeed())
			g.Expect(lease.Spec.Mode).To(Equal(v1.PathLeaseExclusive))
			g.Expect(f.run.Status.Reason).To(Equal(waitingForLease))
			g.Expect(f.run.Status.Steps[0].ReadyAt).To(BeNil())

			lease.Status = v1.PathLeaseStatus{
				Phase: v1.PathLeaseHeld, ObservedGeneration: lease.Generation,
				Conditions: []metav1.Condition{{Type: v1.PathLeaseConditionMergeReady, Status: metav1.ConditionTrue}},
			}
			g.Expect(f.kube.Status().Update(ctx, lease)).To(Succeed())
			f.advance(1)
			g.Expect(f.run.Status.BaseCommit).To(Equal(f.base))
			f.run.Status.Steps[0].Phase = v1.WorkflowStepSucceeded
			f.run.Status.Steps[0].Output = jsonValue(fmt.Sprintf(`{"branch":"candidate","commit":"%s"}`, f.candidate))
			g.Expect(f.kube.Status().Update(ctx, f.run)).To(Succeed())

			f.advance(2)
			first := f.job(0)
			g.Expect(*first.Spec.Template.Spec.AutomountServiceAccountToken).To(BeFalse())
			g.Expect(first.Spec.Template.Spec.Containers[0].Image).To(Equal(testVerifierImagePrefix + strings.Repeat("a", 64)))
			first.Status.Conditions = []batchv1.JobCondition{{Type: batchv1.JobFailed, Status: corev1.ConditionTrue}}
			g.Expect(f.kube.Status().Update(ctx, first)).To(Succeed())
			f.advance(2)
			retry := f.job(1)
			g.Expect(retry.UID).NotTo(Equal(first.UID))
			g.Expect(retry.Spec.Template.Spec.Containers[0].Env).To(Equal(first.Spec.Template.Spec.Containers[0].Env))
			retry.Status.Conditions = []batchv1.JobCondition{{Type: batchv1.JobComplete, Status: corev1.ConditionTrue}}
			g.Expect(f.kube.Status().Update(ctx, retry)).To(Succeed())
			f.advance(1)
			g.Expect(f.run.Status.Steps[1].Verification.Attempts[0].Outcome).To(Equal(verificationInfrastructureError))
			g.Expect(f.run.Status.Steps[1].Verification.Attempts[1].Outcome).To(Equal(verificationPassed))
			if drift {
				f.git("update-ref", "refs/heads/main", f.middle)
			}
			f.advance(6)
			if drift {
				g.Expect(f.run.Status.Phase).To(Equal(v1.WorkflowRunFailed))
				g.Expect(f.run.Status.Reason).To(Equal("TargetAdvanced"))
				g.Expect(f.git("rev-parse", "refs/heads/main")).To(Equal(f.middle))
			} else {
				g.Expect(f.run.Status.Phase).To(Equal(v1.WorkflowRunSucceeded))
				g.Expect(f.git("rev-parse", "refs/heads/main")).To(Equal(f.candidate))
			}
			g.Expect(apierrors.IsNotFound(f.kube.Get(ctx, leaseKey, lease))).To(BeTrue())
		})
	}
}

type verifiedRunFixture struct {
	t                       *testing.T
	g                       Gomega
	run                     *v1.WorkflowRun
	key                     client.ObjectKey
	kube                    client.Client
	git                     func(...string) string
	base, middle, candidate string
}

func newVerifiedRunFixture(t *testing.T, g Gomega) verifiedRunFixture {
	t.Helper()
	root := t.TempDir()
	bare := filepath.Join(root, "repo.git")
	git := func(args ...string) string { return recoveryGit(t, bare, args...) }
	git("init", "--bare")
	git("config", "user.name", "Slipway Test")
	git("config", "user.email", "slipway@example.com")
	git("config", "http.receivepack", "true")
	tree := git("mktree")
	base := git("commit-tree", tree, "-m", "base")
	middle := git("commit-tree", tree, "-p", base, "-m", "middle")
	candidate := git("commit-tree", tree, "-p", middle, "-m", "candidate")
	git("update-ref", "refs/heads/main", base)
	git("update-ref", "refs/heads/candidate", candidate)
	gitPath, err := exec.LookPath("git")
	g.Expect(err).NotTo(HaveOccurred())
	server := httptest.NewServer(&cgi.Handler{
		Path: gitPath, Args: []string{"http-backend"},
		Env: []string{"GIT_PROJECT_ROOT=" + root, "GIT_HTTP_EXPORT_ALL=1"},
	})
	t.Cleanup(server.Close)

	run := newVerifiedWorkflow(server.URL + "/repo.git")
	scheme := runtime.NewScheme()
	g.Expect(v1.AddToScheme(scheme)).To(Succeed())
	g.Expect(batchv1.AddToScheme(scheme)).To(Succeed())
	g.Expect(corev1.AddToScheme(scheme)).To(Succeed())
	kube := fake.NewClientBuilder().WithScheme(scheme).WithObjects(run).
		WithStatusSubresource(run, &v1.PathLease{}, &batchv1.Job{}).
		WithInterceptorFuncs(interceptor.Funcs{
			Create: func(ctx context.Context, underlying client.WithWatch, object client.Object, opts ...client.CreateOption) error {
				object.SetUID(types.UID(object.GetName()))
				return underlying.Create(ctx, object, opts...)
			},
		}).Build()
	return verifiedRunFixture{
		t: t, g: g, run: run, key: client.ObjectKeyFromObject(run), kube: kube, git: git, base: base, middle: middle, candidate: candidate,
	}
}

func newVerifiedWorkflow(repository string) *v1.WorkflowRun {
	run := &v1.WorkflowRun{
		Name: "verified", Namespace: "team", UID: "run-id", CreationTimestamp: metav1.Now(),
		Spec: v1.WorkflowRunSpec{
			AgentSet: "team",
			RepositoryLease: &v1.WorkflowRepositoryLease{
				Repository: repository, TargetBranch: "main", Mode: v1.PathLeaseExclusive, Writes: []v1.PathPattern{"**"},
			},
			Steps: []v1.WorkflowStep{
				{Name: "build", Agent: &v1.WorkflowAgentStep{Group: "builder", Instructions: "Build"}},
				{Name: "verify", DependsOn: []string{"build"}, Verify: &v1.WorkflowVerifyStep{
					Verifier: "contract", InfrastructureRetries: 1,
					CandidateBranch: v1.WorkflowFieldRef{Step: "build", Field: "branch"},
					Commit:          v1.WorkflowFieldRef{Step: "build", Field: "commit"},
				}},
				{Name: "land", DependsOn: []string{"verify"}, Land: &v1.WorkflowLandStep{
					Repository: repository, TargetBranch: "main", Verification: "verify",
					CandidateBranch: v1.WorkflowFieldRef{Step: "build", Field: "branch"},
					Commit:          v1.WorkflowFieldRef{Step: "build", Field: "commit"},
				}},
			},
			FinishBy: new(metav1.NewTime(time.Now().Add(time.Minute))),
		},
	}
	return run
}

func (f verifiedRunFixture) advance(passes int) {
	f.t.Helper()
	ctx := f.t.Context()
	for range passes {
		r := &Reconciler{
			Client: f.kube, Verifiers: map[string]string{"contract": testVerifierImagePrefix + strings.Repeat("a", 64)},
		}
		_, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: f.key})
		f.g.Expect(err).NotTo(HaveOccurred())
	}
	f.g.Expect(f.kube.Get(ctx, f.key, f.run)).To(Succeed())
}

func (f verifiedRunFixture) job(index int) *batchv1.Job {
	f.t.Helper()
	job := &batchv1.Job{}
	key := client.ObjectKey{Namespace: f.run.Namespace, Name: f.run.Status.Steps[1].Verification.Attempts[index].Job}
	f.g.Expect(f.kube.Get(f.t.Context(), key, job)).To(Succeed())
	return job
}

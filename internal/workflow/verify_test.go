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
	"errors"
	"fmt"
	"net/http"
	"net/http/cgi"
	"net/http/httptest"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	. "github.com/onsi/gomega"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/rest"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	v1 "github.com/kslip-dev/kslip/api/v1alpha1"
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
	git("config", "user.name", "kslip Test")
	git("config", "user.email", "kslip@example.com")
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
					CandidateBranch: &v1.WorkflowFieldRef{Step: "build", Field: "branch"},
					Commit:          &v1.WorkflowFieldRef{Step: "build", Field: "commit"},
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

func TestNonGitVerifyStepPassesParamsAndInputsFrom(t *testing.T) {
	for _, reject := range []bool{false, true} {
		t.Run(fmt.Sprintf("reject-%t", reject), func(t *testing.T) {
			g := NewWithT(t)
			ctx := t.Context()
			run := &v1.WorkflowRun{
				Name: "rollout-check", Namespace: "sre", UID: "run-sre-1", CreationTimestamp: metav1.Now(),
				Spec: v1.WorkflowRunSpec{
					AgentSet: "sre",
					Steps: []v1.WorkflowStep{
						{Name: "collect", Agent: &v1.WorkflowAgentStep{Group: "observer", Instructions: "Collect endpoint"}},
						{
							Name:      "probe",
							DependsOn: []string{"collect"},
							InputsFrom: map[string]v1.WorkflowFieldRef{
								"endpoint": {Step: "collect", Field: "endpoint"},
								"p99Ms":    {Step: "collect", Field: "p99Ms"},
							},
							Verify: &v1.WorkflowVerifyStep{
								Verifier: "slo-probe",
								Params:   map[string]string{"service": "checkout", "ring": "canary$1"},
							},
						},
					},
					FinishBy: new(metav1.NewTime(time.Now().Add(time.Minute))),
				},
			}
			scheme := runtime.NewScheme()
			g.Expect(v1.AddToScheme(scheme)).To(Succeed())
			g.Expect(batchv1.AddToScheme(scheme)).To(Succeed())
			g.Expect(corev1.AddToScheme(scheme)).To(Succeed())
			kube := fake.NewClientBuilder().WithScheme(scheme).WithObjects(run).
				WithStatusSubresource(run, &batchv1.Job{}).
				WithInterceptorFuncs(interceptor.Funcs{
					Create: func(ctx context.Context, underlying client.WithWatch, object client.Object, opts ...client.CreateOption) error {
						object.SetUID(types.UID(object.GetName()))
						return underlying.Create(ctx, object, opts...)
					},
				}).Build()
			key := client.ObjectKeyFromObject(run)
			reconcile := func(passes int) {
				for range passes {
					r := &Reconciler{
						Client: kube, Verifiers: map[string]string{"slo-probe": testVerifierImagePrefix + strings.Repeat("b", 64)},
					}
					_, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: key})
					g.Expect(err).NotTo(HaveOccurred())
				}
				g.Expect(kube.Get(ctx, key, run)).To(Succeed())
			}

			reconcile(2)
			run.Status.Steps[0].Phase = v1.WorkflowStepSucceeded
			run.Status.Steps[0].Output = jsonValue(`{"endpoint":"https://checkout.canary.svc","p99Ms":180}`)
			g.Expect(kube.Status().Update(ctx, run)).To(Succeed())

			reconcile(2)
			job := &batchv1.Job{}
			jobKey := client.ObjectKey{Namespace: run.Namespace, Name: run.Status.Steps[1].Verification.Attempts[0].Job}
			g.Expect(kube.Get(ctx, jobKey, job)).To(Succeed())

			env := map[string]string{}
			for _, e := range job.Spec.Template.Spec.Containers[0].Env {
				env[e.Name] = e.Value
			}
			g.Expect(env).NotTo(HaveKey("KSLIP_REPOSITORY"))
			g.Expect(env).NotTo(HaveKey("KSLIP_CANDIDATE_COMMIT"))
			g.Expect(env["KSLIP_RUN_NAME"]).To(Equal("rollout-check"))
			g.Expect(env["KSLIP_STEP_NAME"]).To(Equal("probe"))
			g.Expect(env["KSLIP_PARAM_SERVICE"]).To(Equal("checkout"))
			g.Expect(env["KSLIP_PARAM_RING"]).To(Equal("canary$$1"))
			g.Expect(env["KSLIP_INPUT_ENDPOINT"]).To(Equal("https://checkout.canary.svc"))
			g.Expect(env["KSLIP_INPUT_P99MS"]).To(Equal("180"))
			g.Expect(env["KSLIP_INPUTS"]).To(ContainSubstring(`"service":"checkout"`))
			g.Expect(env["KSLIP_INPUTS"]).To(ContainSubstring(`"endpoint":"https://checkout.canary.svc"`))

			if reject {
				pod := &corev1.Pod{
					Name: "probe-pod", Namespace: run.Namespace,
					Labels:          map[string]string{batchv1.ControllerUidLabel: string(job.UID)},
					OwnerReferences: []metav1.OwnerReference{*metav1.NewControllerRef(job, batchv1.SchemeGroupVersion.WithKind("Job"))},
					Status: corev1.PodStatus{
						ContainerStatuses: []corev1.ContainerStatus{{
							Name: verifierContainer,
							State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{
								ExitCode: 1, Message: "p99 latency 480ms exceeds 250ms budget",
							}},
						}},
					},
				}
				g.Expect(kube.Create(ctx, pod)).To(Succeed())
				job.Status.Conditions = []batchv1.JobCondition{{Type: batchv1.JobFailed, Status: corev1.ConditionTrue}}
				g.Expect(kube.Status().Update(ctx, job)).To(Succeed())

				reconcile(2)
				g.Expect(run.Status.Phase).To(Equal(v1.WorkflowRunFailed))
				g.Expect(run.Status.Reason).To(Equal("VerificationRejected"))
				g.Expect(run.Status.Message).To(ContainSubstring("p99 latency 480ms exceeds 250ms budget"))
			} else {
				job.Status.Conditions = []batchv1.JobCondition{{Type: batchv1.JobComplete, Status: corev1.ConditionTrue}}
				g.Expect(kube.Status().Update(ctx, job)).To(Succeed())

				reconcile(2)
				g.Expect(run.Status.Phase).To(Equal(v1.WorkflowRunSucceeded))
				g.Expect(run.Status.Steps[1].Reason).To(Equal("Verified"))
			}
		})
	}
}

func TestWorkflowScopeLeaseAcquiresWaitsAndReleasesWithoutGit(t *testing.T) {
	g := NewWithT(t)
	ctx := t.Context()
	run := &v1.WorkflowRun{
		Name: "sre-remediate", Namespace: "sre", UID: "sre-uid", CreationTimestamp: metav1.Now(),
		Spec: v1.WorkflowRunSpec{
			AgentSet: "sre",
			Lease: &v1.WorkflowScopeLease{
				Scope:  "prod-us-east/payments",
				Reads:  []v1.PathPattern{"config/global/**"},
				Writes: []v1.PathPattern{"rings/canary/services/checkout"},
			},
			Steps: []v1.WorkflowStep{
				{Name: "probe", Verify: &v1.WorkflowVerifyStep{Verifier: "slo-probe"}},
			},
			FinishBy: new(metav1.NewTime(time.Now().Add(time.Minute))),
		},
	}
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
	key := client.ObjectKeyFromObject(run)
	reconcile := func(passes int) {
		for range passes {
			r := &Reconciler{
				Client: kube, Verifiers: map[string]string{"slo-probe": testVerifierImagePrefix + strings.Repeat("c", 64)},
			}
			_, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: key})
			g.Expect(err).NotTo(HaveOccurred())
		}
		g.Expect(kube.Get(ctx, key, run)).To(Succeed())
	}

	reconcile(4)
	leaseKey := client.ObjectKey{Namespace: run.Namespace, Name: run.ScopeLeaseName()}
	lease := &v1.PathLease{}
	g.Expect(kube.Get(ctx, leaseKey, lease)).To(Succeed())
	g.Expect(lease.Spec.Repository).To(Equal("prod-us-east/payments"))
	g.Expect(lease.Spec.Mode).To(Equal(v1.PathLeaseExclusive))
	g.Expect(lease.Spec.Reads).To(Equal([]v1.PathPattern{"config/global/**"}))
	g.Expect(lease.Spec.Writes).To(Equal([]v1.PathPattern{"rings/canary/services/checkout"}))
	g.Expect(run.Status.Reason).To(Equal(waitingForLease))
	g.Expect(run.Status.Steps[0].Verification).To(BeNil())

	lease.Status = v1.PathLeaseStatus{Phase: v1.PathLeaseHeld, ObservedGeneration: lease.Generation}
	g.Expect(kube.Status().Update(ctx, lease)).To(Succeed())

	reconcile(3)
	g.Expect(run.Status.BaseCommit).To(BeEmpty())
	g.Expect(run.Status.Steps[0].Verification).NotTo(BeNil())
	job := &batchv1.Job{}
	jobKey := client.ObjectKey{Namespace: run.Namespace, Name: run.Status.Steps[0].Verification.Attempts[0].Job}
	g.Expect(kube.Get(ctx, jobKey, job)).To(Succeed())
	job.Status.Conditions = []batchv1.JobCondition{{Type: batchv1.JobComplete, Status: corev1.ConditionTrue}}
	g.Expect(kube.Status().Update(ctx, job)).To(Succeed())

	reconcile(3)
	g.Expect(run.Status.Phase).To(Equal(v1.WorkflowRunSucceeded))
	g.Expect(apierrors.IsNotFound(kube.Get(ctx, leaseKey, lease))).To(BeTrue())
}

func TestVerifyStepResolvesClusterVerifierCRDAndNamespacePolicy(t *testing.T) {
	g := NewWithT(t)
	ctx := t.Context()
	scheme := runtime.NewScheme()
	g.Expect(v1.AddToScheme(scheme)).To(Succeed())
	g.Expect(batchv1.AddToScheme(scheme)).To(Succeed())
	g.Expect(corev1.AddToScheme(scheme)).To(Succeed())

	img := testVerifierImagePrefix + strings.Repeat("d", 64)
	verifierCR := &v1.Verifier{
		Spec: v1.VerifierSpec{
			Image:                 img,
			AllowedNamespaces:     []string{"sre"},
			DefaultTimeoutSeconds: 180,
		},
	}
	verifierCR.Name = "dynamic-probe"

	makeRun := func(ns, name string) *v1.WorkflowRun {
		return &v1.WorkflowRun{
			Name: name, Namespace: ns, UID: types.UID(ns + "-" + name), CreationTimestamp: metav1.Now(),
			Spec: v1.WorkflowRunSpec{
				AgentSet: "sre",
				Steps:    []v1.WorkflowStep{{Name: "probe", Verify: &v1.WorkflowVerifyStep{Verifier: "dynamic-probe"}}},
				FinishBy: new(metav1.NewTime(time.Now().Add(time.Hour))),
			},
		}
	}
	allowedRun := makeRun("sre", "allowed")
	deniedRun := makeRun("other", "denied")

	kube := fake.NewClientBuilder().WithScheme(scheme).WithObjects(verifierCR, allowedRun, deniedRun).
		WithStatusSubresource(allowedRun, deniedRun, &batchv1.Job{}).
		WithInterceptorFuncs(interceptor.Funcs{
			Create: func(ctx context.Context, underlying client.WithWatch, object client.Object, opts ...client.CreateOption) error {
				object.SetUID(types.UID(object.GetName()))
				return underlying.Create(ctx, object, opts...)
			},
		}).Build()

	reconcile := func(run *v1.WorkflowRun, passes int) {
		key := client.ObjectKeyFromObject(run)
		for range passes {
			r := &Reconciler{Client: kube} // Note: empty static Verifiers map!
			_, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: key})
			g.Expect(err).NotTo(HaveOccurred())
		}
		g.Expect(kube.Get(ctx, key, run)).To(Succeed())
	}

	reconcile(allowedRun, 4)
	g.Expect(allowedRun.Status.Steps[0].Verification).NotTo(BeNil())
	g.Expect(allowedRun.Status.Steps[0].Verification.Image).To(Equal(img))
	job := &batchv1.Job{}
	jobKey := client.ObjectKey{Namespace: "sre", Name: allowedRun.Status.Steps[0].Verification.Attempts[0].Job}
	g.Expect(kube.Get(ctx, jobKey, job)).To(Succeed())
	g.Expect(job.Spec.Template.Spec.Containers[0].Image).To(Equal(img))
	g.Expect(*job.Spec.ActiveDeadlineSeconds).To(Equal(int64(180)))

	reconcile(deniedRun, 4)
	g.Expect(deniedRun.Status.Phase).To(Equal(v1.WorkflowRunFailed))
	g.Expect(deniedRun.Status.Reason).To(Equal("VerifierUnavailable"))
	g.Expect(deniedRun.Status.Message).To(ContainSubstring("not allowed in namespace"))
}

func TestValidateVerifySpecRejectsCaseCollidingEnvNames(t *testing.T) {
	g := NewWithT(t)
	err := validateVerifySpec(&v1.WorkflowVerifyStep{
		Verifier: "unit",
		Params:   map[string]string{"foo": "1", "FOO": "2"},
	}, nil, nil)
	g.Expect(err).To(HaveOccurred())
	g.Expect(err.Error()).To(ContainSubstring("collide"))

	err = validateVerifySpec(&v1.WorkflowVerifyStep{
		Verifier: "unit",
	}, map[string]v1.WorkflowFieldRef{
		"sha": {Step: "build", Field: "commit"},
		"SHA": {Step: "build", Field: "commit"},
	}, nil)
	g.Expect(err).To(HaveOccurred())
	g.Expect(err.Error()).To(ContainSubstring("collide"))
}

func TestAgentPromptAllowsMaxInstructionsPlusContext(t *testing.T) {
	g := NewWithT(t)
	instructions := strings.Repeat("x", 48<<10)
	prompt, err := agentPrompt(instructions, "run-1", "uid-1", map[string]any{"k": "v"})
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(len(prompt)).To(BeNumerically(">", 48<<10))
	g.Expect(len(prompt)).To(BeNumerically("<=", maxPromptBytes))
}

func TestVerifierParamsApplyDefaultsAndRequireDeclaredParams(t *testing.T) {
	g := NewWithT(t)
	declared := []v1.VerifierParam{
		{Name: "mode", Default: "canary"},
		{Name: "target_env", Required: true},
	}

	// Missing required param fails cleanly.
	missingStep := v1.WorkflowStep{
		Name:   "check",
		Verify: &v1.WorkflowVerifyStep{Verifier: "slo-probe"},
	}
	_, _, _, err := resolveVerifyInputs(missingStep, nil, declared)
	g.Expect(err).To(HaveOccurred())
	g.Expect(err.Error()).To(ContainSubstring(`requires param "target_env"`))

	// Supplying required param gets merged with declared default.
	okStep := v1.WorkflowStep{
		Name: "check",
		Verify: &v1.WorkflowVerifyStep{
			Verifier: "slo-probe",
			Params:   map[string]string{"target_env": "prod"},
		},
	}
	params, merged, encoded, err := resolveVerifyInputs(okStep, nil, declared)
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(params).To(Equal(map[string]string{"mode": "canary", "target_env": "prod"}))
	g.Expect(merged).To(HaveKeyWithValue("mode", "canary"))
	g.Expect(merged).To(HaveKeyWithValue("target_env", "prod"))
	g.Expect(string(encoded)).To(ContainSubstring(`"mode":"canary"`))

	// Explicit step param overrides declared default.
	overrideStep := v1.WorkflowStep{
		Name: "check",
		Verify: &v1.WorkflowVerifyStep{
			Verifier: "slo-probe",
			Params:   map[string]string{"mode": "full", "target_env": "staging"},
		},
	}
	params, _, _, err = resolveVerifyInputs(overrideStep, nil, declared)
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(params["mode"]).To(Equal("full"))
}

type fakePodLogReader struct {
	logs  map[string][]byte
	err   error
	calls []string
}

func (f *fakePodLogReader) ReadPodLogs(
	_ context.Context, namespace, pod, container string, _, _ int64,
) ([]byte, error) {
	key := namespace + "/" + pod + "/" + container
	f.calls = append(f.calls, key)
	if f.err != nil {
		return nil, f.err
	}
	return f.logs[key], nil
}

func newVerifyTestClient(g Gomega, objs ...client.Object) client.Client {
	scheme := runtime.NewScheme()
	g.Expect(v1.AddToScheme(scheme)).To(Succeed())
	g.Expect(batchv1.AddToScheme(scheme)).To(Succeed())
	g.Expect(corev1.AddToScheme(scheme)).To(Succeed())
	return fake.NewClientBuilder().WithScheme(scheme).WithObjects(objs...).
		WithStatusSubresource(&v1.WorkflowRun{}, &batchv1.Job{}).
		WithIndex(&corev1.Event{}, "involvedObject.kind", func(obj client.Object) []string {
			return []string{obj.(*corev1.Event).InvolvedObject.Kind}
		}).
		WithIndex(&corev1.Event{}, "involvedObject.name", func(obj client.Object) []string {
			return []string{obj.(*corev1.Event).InvolvedObject.Name}
		}).
		WithInterceptorFuncs(interceptor.Funcs{
			Create: func(ctx context.Context, underlying client.WithWatch, object client.Object, opts ...client.CreateOption) error {
				if object.GetUID() == "" {
					object.SetUID(types.UID(object.GetName()))
				}
				return underlying.Create(ctx, object, opts...)
			},
		}).Build()
}

func newSingleVerifyRun(name string, retries int32) *v1.WorkflowRun {
	return &v1.WorkflowRun{
		Name: name, Namespace: "tenant-acme", UID: types.UID("uid-" + name), CreationTimestamp: metav1.Now(),
		Spec: v1.WorkflowRunSpec{
			AgentSet: "team",
			Steps: []v1.WorkflowStep{{
				Name:   "verify",
				Verify: &v1.WorkflowVerifyStep{Verifier: "skrov-verifier", InfrastructureRetries: retries},
			}},
			FinishBy: new(metav1.NewTime(time.Now().Add(10 * time.Minute))),
		},
	}
}

func TestVerifierJobSetsDefaultAndCustomTTL(t *testing.T) {
	for _, tc := range []struct {
		name    string
		ttl     *int32
		wantTTL int32
	}{
		{name: "default 300s", ttl: nil, wantTTL: DefaultVerifierJobTTLSeconds},
		{name: "zero immediate GC", ttl: new(int32(0)), wantTTL: 0},
		{name: "custom 120s", ttl: new(int32(120)), wantTTL: 120},
	} {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			ctx := t.Context()
			run := newSingleVerifyRun("ttl-run", 0)
			kube := newVerifyTestClient(g, run)
			key := client.ObjectKeyFromObject(run)
			r := &Reconciler{
				Client:       kube,
				Verifiers:    map[string]string{"skrov-verifier": testVerifierImagePrefix + strings.Repeat("1", 64)},
				VerifierPods: VerifierPodOptions{JobTTLSeconds: tc.ttl},
			}
			for range 4 {
				_, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: key})
				g.Expect(err).NotTo(HaveOccurred())
			}
			g.Expect(kube.Get(ctx, key, run)).To(Succeed())
			job := &batchv1.Job{}
			jobKey := client.ObjectKey{Namespace: run.Namespace, Name: run.Status.Steps[0].Verification.Attempts[0].Job}
			g.Expect(kube.Get(ctx, jobKey, job)).To(Succeed())
			g.Expect(job.Spec.TTLSecondsAfterFinished).To(HaveValue(Equal(tc.wantTTL)))
			g.Expect(job.Spec.BackoffLimit).To(HaveValue(Equal(int32(0))))
			g.Expect(job.Spec.ActiveDeadlineSeconds).NotTo(BeNil())
		})
	}
}

func TestVerifierRejectionSurfacesVerifyReportAndPodLogFallback(t *testing.T) {
	img := testVerifierImagePrefix + strings.Repeat("2", 64)
	cases := []struct {
		name            string
		termMsg         string
		podLogs         string
		logErr          error
		wantDiagContain []string
		wantDiagExclude []string
		wantNoLogCall   bool
	}{
		{
			name: "skrov verifyReport JSON with preamble logs",
			podLogs: strings.Join([]string{
				"\x1b[32mCloning candidate...\x1b[0m",
				"func broken() { // unmatched brace in compiler output",
				`{`,
				`  "ok": false,`,
				`  "profile": "go-unit",`,
				`  "mode": "strict",`,
				`  "checks": ["workspace-clone", "go-vet"],`,
				`  "failures": [`,
				`    "go test ./... failed: TestRounding expected 100 got 99",`,
				`    "coverage 72.1% below minimum 80%"`,
				`  ]`,
				`}`,
			}, "\n"),
			wantDiagContain: []string{
				"profile=go-unit (strict)",
				"TestRounding expected 100 got 99",
				"coverage 72.1% below minimum 80%",
			},
			wantDiagExclude: []string{"\x1b[32m", "unmatched brace"},
		},
		{
			name: "verifyReport with structured failure objects",
			podLogs: `{
				"ok": false,
				"profile": "e2e-web",
				"failures": [{"check": "lighthouse", "message": "a11y score 78 below 95"}]
			}`,
			wantDiagContain: []string{"profile=e2e-web", "lighthouse: a11y score 78 below 95"},
		},
		{
			name:            "verifyReport ok false with summary only",
			podLogs:         `{"ok":false,"profile":"policy-verify","summary":"missing SPDX header"}`,
			wantDiagContain: []string{"profile=policy-verify: missing SPDX header"},
		},
		{
			name: "plain text logs preserve tail and sanitize ANSI and auth headers",
			podLogs: strings.Repeat("verbose setup line that should be trimmed from head\n", 40) +
				"Authorization: Bearer super-secret-token-xyz\n" +
				"\x1b[31mFAIL\x1b[0m\tpkg/billing\t0.12s\n" +
				"billing_test.go:88: expected invoice total >= 0\n",
			wantDiagContain: []string{
				"Authorization: Bearer [REDACTED]",
				"FAIL pkg/billing 0.12s",
				"billing_test.go:88: expected invoice total >= 0",
			},
			wantDiagExclude: []string{"super-secret-token-xyz", "\x1b[31m"},
		},
		{
			name:            "termination message takes precedence over pod logs",
			termMsg:         "explicit termination diagnostic",
			podLogs:         `{"ok":false,"profile":"ignored","failures":["should not be used"]}`,
			wantDiagContain: []string{"explicit termination diagnostic"},
			wantDiagExclude: []string{"should not be used"},
			wantNoLogCall:   true,
		},
		{
			name:            "RBAC forbidden on pod logs degrades gracefully",
			logErr:          apierrors.NewForbidden(schema.GroupResource{Resource: "pods/log"}, "verify-pod", errors.New("forbidden")),
			wantDiagExclude: []string{"forbidden"},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			ctx := t.Context()
			run := newSingleVerifyRun("reject-run", 0)
			kube := newVerifyTestClient(g, run)
			key := client.ObjectKeyFromObject(run)
			podName := "verify-pod"
			reader := &fakePodLogReader{
				logs: map[string][]byte{run.Namespace + "/" + podName + "/" + verifierContainer: []byte(tc.podLogs)},
				err:  tc.logErr,
			}
			r := &Reconciler{
				Client:    kube,
				Verifiers: map[string]string{"skrov-verifier": img},
				PodLogs:   reader,
			}
			for range 4 {
				_, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: key})
				g.Expect(err).NotTo(HaveOccurred())
			}
			g.Expect(kube.Get(ctx, key, run)).To(Succeed())
			job := &batchv1.Job{}
			jobKey := client.ObjectKey{Namespace: run.Namespace, Name: run.Status.Steps[0].Verification.Attempts[0].Job}
			g.Expect(kube.Get(ctx, jobKey, job)).To(Succeed())

			pod := &corev1.Pod{
				Name:            podName,
				Namespace:       run.Namespace,
				Labels:          map[string]string{batchv1.ControllerUidLabel: string(job.UID)},
				OwnerReferences: []metav1.OwnerReference{*metav1.NewControllerRef(job, batchv1.SchemeGroupVersion.WithKind("Job"))},
				Status: corev1.PodStatus{
					ContainerStatuses: []corev1.ContainerStatus{{
						Name: verifierContainer,
						State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{
							ExitCode: 1, Message: tc.termMsg,
						}},
					}},
				},
			}
			g.Expect(kube.Create(ctx, pod)).To(Succeed())
			job.Status.Conditions = []batchv1.JobCondition{{Type: batchv1.JobFailed, Status: corev1.ConditionTrue}}
			g.Expect(kube.Status().Update(ctx, job)).To(Succeed())

			for range 3 {
				_, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: key})
				g.Expect(err).NotTo(HaveOccurred())
			}
			g.Expect(kube.Get(ctx, key, run)).To(Succeed())
			g.Expect(run.Status.Phase).To(Equal(v1.WorkflowRunFailed))
			g.Expect(run.Status.Reason).To(Equal("VerificationRejected"))
			attempt := run.Status.Steps[0].Verification.Attempts[0]
			g.Expect(attempt.Outcome).To(Equal(verificationRejected))
			g.Expect(utf8.ValidString(attempt.Diagnostic)).To(BeTrue())
			g.Expect(len(attempt.Diagnostic)).To(BeNumerically("<=", maxMessage+len("…")))
			for _, want := range tc.wantDiagContain {
				g.Expect(attempt.Diagnostic).To(ContainSubstring(want))
				g.Expect(run.Status.Steps[0].Message).To(ContainSubstring(want))
				g.Expect(run.Status.Message).To(ContainSubstring(want))
			}
			for _, exclude := range tc.wantDiagExclude {
				g.Expect(attempt.Diagnostic).NotTo(ContainSubstring(exclude))
				g.Expect(run.Status.Steps[0].Message).NotTo(ContainSubstring(exclude))
			}
			if tc.wantNoLogCall {
				g.Expect(reader.calls).To(BeEmpty())
			}
		})
	}
}

func TestVerifierQuotaFailedCreateAnnotatesRecoversAndFailsFast(t *testing.T) {
	img := testVerifierImagePrefix + strings.Repeat("3", 64)
	quotaMsg := `Error creating: pods "workflow-verify-1-1-abc" is forbidden: ` +
		`exceeded quota: vc-tenant-acme, requested: pods=1, used: pods=40, limited: pods=40`

	t.Run("annotates during grace period and recovers when pod starts", func(t *testing.T) {
		g := NewWithT(t)
		ctx := t.Context()
		run := newSingleVerifyRun("quota-recover", 0)
		kube := newVerifyTestClient(g, run)
		key := client.ObjectKeyFromObject(run)
		r := &Reconciler{Client: kube, Verifiers: map[string]string{"skrov-verifier": img}}

		for range 4 {
			_, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: key})
			g.Expect(err).NotTo(HaveOccurred())
		}
		g.Expect(kube.Get(ctx, key, run)).To(Succeed())
		job := &batchv1.Job{}
		jobKey := client.ObjectKey{Namespace: run.Namespace, Name: run.Status.Steps[0].Verification.Attempts[0].Job}
		g.Expect(kube.Get(ctx, jobKey, job)).To(Succeed())

		// Add both a stale event for another UID and the live quota event for this Job.
		stale := &corev1.Event{
			Name:           "ev-stale",
			Namespace:      run.Namespace,
			InvolvedObject: corev1.ObjectReference{Kind: "Job", Name: job.Name, Namespace: run.Namespace, UID: "different-uid"},
			Reason:         eventReasonFailedCreate,
			Type:           corev1.EventTypeWarning,
			Message:        "Error creating: pods is forbidden: violates PodSecurity",
			LastTimestamp:  metav1.NewTime(time.Now().Add(time.Minute)),
		}
		live := &corev1.Event{
			Name:           "ev-quota",
			Namespace:      run.Namespace,
			InvolvedObject: corev1.ObjectReference{Kind: "Job", Name: job.Name, Namespace: run.Namespace, UID: job.UID},
			Reason:         eventReasonFailedCreate,
			Type:           corev1.EventTypeWarning,
			Message:        quotaMsg,
			LastTimestamp:  metav1.Now(),
		}
		g.Expect(kube.Create(ctx, stale)).To(Succeed())
		g.Expect(kube.Create(ctx, live)).To(Succeed())

		// First reconcile surfaces the quota warning and stays Running.
		res, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: key})
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(res.RequeueAfter).To(Equal(reconcileSoon))
		g.Expect(kube.Get(ctx, key, run)).To(Succeed())
		g.Expect(run.Status.Phase).To(Equal(v1.WorkflowRunRunning))
		g.Expect(run.Status.Steps[0].Phase).To(Equal(v1.WorkflowStepRunning))
		g.Expect(run.Status.Steps[0].Message).To(ContainSubstring("exceeded quota: vc-tenant-acme"))
		g.Expect(run.Status.Steps[0].Verification.Attempts[0].Diagnostic).To(ContainSubstring("FailedCreate:"))

		// Second reconcile with identical event backs off to waitInterval (no hot spin).
		res, err = r.Reconcile(ctx, ctrl.Request{NamespacedName: key})
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(res.RequeueAfter).To(BeNumerically(">", reconcileSoon))

		// Once quota frees up and the pod becomes active, the warning clears.
		job.Status.Active = 1
		g.Expect(kube.Status().Update(ctx, job)).To(Succeed())
		_, err = r.Reconcile(ctx, ctrl.Request{NamespacedName: key})
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(kube.Get(ctx, key, run)).To(Succeed())
		g.Expect(run.Status.Steps[0].Message).To(BeEmpty())
		g.Expect(run.Status.Steps[0].Verification.Attempts[0].Diagnostic).To(BeEmpty())

		// Job completes cleanly.
		job.Status.Active = 0
		job.Status.Succeeded = 1
		job.Status.Conditions = []batchv1.JobCondition{{Type: batchv1.JobComplete, Status: corev1.ConditionTrue}}
		g.Expect(kube.Status().Update(ctx, job)).To(Succeed())
		for range 2 {
			_, err = r.Reconcile(ctx, ctrl.Request{NamespacedName: key})
			g.Expect(err).NotTo(HaveOccurred())
		}
		g.Expect(kube.Get(ctx, key, run)).To(Succeed())
		g.Expect(run.Status.Phase).To(Equal(v1.WorkflowRunSucceeded))
	})

	t.Run("fails fast and deletes stuck Job after quota grace period", func(t *testing.T) {
		g := NewWithT(t)
		ctx := t.Context()
		run := newSingleVerifyRun("quota-failfast", 2)
		kube := newVerifyTestClient(g, run)
		key := client.ObjectKeyFromObject(run)
		r := &Reconciler{Client: kube, Verifiers: map[string]string{"skrov-verifier": img}}

		for range 4 {
			_, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: key})
			g.Expect(err).NotTo(HaveOccurred())
		}
		g.Expect(kube.Get(ctx, key, run)).To(Succeed())
		job := &batchv1.Job{}
		jobKey := client.ObjectKey{Namespace: run.Namespace, Name: run.Status.Steps[0].Verification.Attempts[0].Job}
		g.Expect(kube.Get(ctx, jobKey, job)).To(Succeed())

		// Age the attempt beyond the quota grace period.
		run.Status.Steps[0].Verification.Attempts[0].StartedAt = new(metav1.NewTime(time.Now().Add(-verifierQuotaGracePeriod - time.Second)))
		g.Expect(kube.Status().Update(ctx, run)).To(Succeed())

		ev := &corev1.Event{
			Name:           "ev-quota-stuck",
			Namespace:      run.Namespace,
			InvolvedObject: corev1.ObjectReference{Kind: "Job", Name: job.Name, Namespace: run.Namespace, UID: job.UID},
			Reason:         eventReasonFailedCreate,
			Type:           corev1.EventTypeWarning,
			Message:        quotaMsg,
			LastTimestamp:  metav1.Now(),
		}
		g.Expect(kube.Create(ctx, ev)).To(Succeed())

		for range 3 {
			_, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: key})
			g.Expect(err).NotTo(HaveOccurred())
		}
		g.Expect(kube.Get(ctx, key, run)).To(Succeed())
		g.Expect(run.Status.Phase).To(Equal(v1.WorkflowRunFailed))
		g.Expect(run.Status.Reason).To(Equal("VerificationInfrastructureError"))
		g.Expect(run.Status.Steps[0].Message).To(ContainSubstring("exceeded quota: vc-tenant-acme"))
		g.Expect(run.Status.Message).To(ContainSubstring("FailedCreate:"))
		g.Expect(run.Status.Steps[0].Verification.Attempts).To(HaveLen(1))
		g.Expect(run.Status.Steps[0].Verification.Attempts[0].Outcome).To(Equal(verificationInfrastructureError))
		g.Expect(apierrors.IsNotFound(kube.Get(ctx, jobKey, &batchv1.Job{}))).To(BeTrue(), "stuck Job should be deleted")
	})

	t.Run("fails fast immediately on permanent admission FailedCreate", func(t *testing.T) {
		g := NewWithT(t)
		ctx := t.Context()
		run := newSingleVerifyRun("admission-failfast", 1)
		kube := newVerifyTestClient(g, run)
		key := client.ObjectKeyFromObject(run)
		r := &Reconciler{Client: kube, Verifiers: map[string]string{"skrov-verifier": img}}

		for range 4 {
			_, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: key})
			g.Expect(err).NotTo(HaveOccurred())
		}
		g.Expect(kube.Get(ctx, key, run)).To(Succeed())
		job := &batchv1.Job{}
		jobKey := client.ObjectKey{Namespace: run.Namespace, Name: run.Status.Steps[0].Verification.Attempts[0].Job}
		g.Expect(kube.Get(ctx, jobKey, job)).To(Succeed())

		ev := &corev1.Event{
			Name:           "ev-podsecurity",
			Namespace:      run.Namespace,
			InvolvedObject: corev1.ObjectReference{Kind: "Job", Name: job.Name, Namespace: run.Namespace, UID: job.UID},
			Reason:         eventReasonFailedCreate,
			Type:           corev1.EventTypeWarning,
			Message:        `Error creating: pods "verify-1" is forbidden: pod rejected: RuntimeClass "gvisor" not found`,
			LastTimestamp:  metav1.Now(),
		}
		g.Expect(kube.Create(ctx, ev)).To(Succeed())

		for range 3 {
			_, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: key})
			g.Expect(err).NotTo(HaveOccurred())
		}
		g.Expect(kube.Get(ctx, key, run)).To(Succeed())
		g.Expect(run.Status.Phase).To(Equal(v1.WorkflowRunFailed))
		g.Expect(run.Status.Reason).To(Equal("VerificationInfrastructureError"))
		g.Expect(run.Status.Steps[0].Message).To(ContainSubstring(`RuntimeClass "gvisor" not found`))
		g.Expect(apierrors.IsNotFound(kube.Get(ctx, jobKey, &batchv1.Job{}))).To(BeTrue())
	})
}

func TestVerifierInfrastructureErrorsSurfaceDiagnostics(t *testing.T) {
	img := testVerifierImagePrefix + strings.Repeat("4", 64)

	t.Run("DeadlineExceeded with exit code 1 is infrastructure error with pod logs", func(t *testing.T) {
		g := NewWithT(t)
		ctx := t.Context()
		run := newSingleVerifyRun("deadline-logs", 0)
		kube := newVerifyTestClient(g, run)
		key := client.ObjectKeyFromObject(run)
		podName := "deadline-pod"
		reader := &fakePodLogReader{
			logs: map[string][]byte{
				run.Namespace + "/" + podName + "/" + verifierContainer: []byte("navigating to /de/checkout\nwaiting for selector #pay-btn\n"),
			},
		}
		r := &Reconciler{Client: kube, Verifiers: map[string]string{"skrov-verifier": img}, PodLogs: reader}
		for range 4 {
			_, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: key})
			g.Expect(err).NotTo(HaveOccurred())
		}
		g.Expect(kube.Get(ctx, key, run)).To(Succeed())
		job := &batchv1.Job{}
		jobKey := client.ObjectKey{Namespace: run.Namespace, Name: run.Status.Steps[0].Verification.Attempts[0].Job}
		g.Expect(kube.Get(ctx, jobKey, job)).To(Succeed())

		pod := &corev1.Pod{
			Name: podName, Namespace: run.Namespace,
			Labels:          map[string]string{batchv1.ControllerUidLabel: string(job.UID)},
			OwnerReferences: []metav1.OwnerReference{*metav1.NewControllerRef(job, batchv1.SchemeGroupVersion.WithKind("Job"))},
			Status: corev1.PodStatus{
				ContainerStatuses: []corev1.ContainerStatus{{
					Name:  verifierContainer,
					State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{ExitCode: 1}},
				}},
			},
		}
		g.Expect(kube.Create(ctx, pod)).To(Succeed())
		job.Status.Conditions = []batchv1.JobCondition{{
			Type:    batchv1.JobFailed,
			Status:  corev1.ConditionTrue,
			Reason:  batchv1.JobReasonDeadlineExceeded,
			Message: "Job was active longer than specified deadline",
		}}
		g.Expect(kube.Status().Update(ctx, job)).To(Succeed())

		for range 3 {
			_, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: key})
			g.Expect(err).NotTo(HaveOccurred())
		}
		g.Expect(kube.Get(ctx, key, run)).To(Succeed())
		g.Expect(run.Status.Phase).To(Equal(v1.WorkflowRunFailed))
		g.Expect(run.Status.Reason).To(Equal("VerificationInfrastructureError"))
		g.Expect(run.Status.Steps[0].Message).To(ContainSubstring("DeadlineExceeded"))
		g.Expect(run.Status.Steps[0].Message).To(ContainSubstring("waiting for selector #pay-btn"))
	})

	t.Run("JobFailed DeadlineExceeded with zero pods surfaces FailedCreate quota event", func(t *testing.T) {
		g := NewWithT(t)
		ctx := t.Context()
		run := newSingleVerifyRun("deadline-quota", 0)
		kube := newVerifyTestClient(g, run)
		key := client.ObjectKeyFromObject(run)
		r := &Reconciler{Client: kube, Verifiers: map[string]string{"skrov-verifier": img}}
		for range 4 {
			_, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: key})
			g.Expect(err).NotTo(HaveOccurred())
		}
		g.Expect(kube.Get(ctx, key, run)).To(Succeed())
		job := &batchv1.Job{}
		jobKey := client.ObjectKey{Namespace: run.Namespace, Name: run.Status.Steps[0].Verification.Attempts[0].Job}
		g.Expect(kube.Get(ctx, jobKey, job)).To(Succeed())

		ev := &corev1.Event{
			Name:           "ev-deadline-quota",
			Namespace:      run.Namespace,
			InvolvedObject: corev1.ObjectReference{Kind: "Job", Name: job.Name, Namespace: run.Namespace, UID: job.UID},
			Reason:         eventReasonFailedCreate,
			Type:           corev1.EventTypeWarning,
			Message:        "Error creating: pods is forbidden: exceeded quota: vc-tenant-acme, used: pods=40, limited: pods=40",
			LastTimestamp:  metav1.Now(),
		}
		g.Expect(kube.Create(ctx, ev)).To(Succeed())
		job.Status.Conditions = []batchv1.JobCondition{{
			Type:    batchv1.JobFailed,
			Status:  corev1.ConditionTrue,
			Reason:  batchv1.JobReasonDeadlineExceeded,
			Message: "Job was active longer than specified deadline",
		}}
		g.Expect(kube.Status().Update(ctx, job)).To(Succeed())

		for range 3 {
			_, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: key})
			g.Expect(err).NotTo(HaveOccurred())
		}
		g.Expect(kube.Get(ctx, key, run)).To(Succeed())
		g.Expect(run.Status.Reason).To(Equal("VerificationInfrastructureError"))
		g.Expect(run.Status.Steps[0].Message).To(ContainSubstring("exceeded quota: vc-tenant-acme"))
	})

	t.Run("OOMKilled verifier container surfaces exit code and reason when logs unavailable", func(t *testing.T) {
		g := NewWithT(t)
		ctx := t.Context()
		run := newSingleVerifyRun("oom-run", 0)
		kube := newVerifyTestClient(g, run)
		key := client.ObjectKeyFromObject(run)
		r := &Reconciler{Client: kube, Verifiers: map[string]string{"skrov-verifier": img}}
		for range 4 {
			_, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: key})
			g.Expect(err).NotTo(HaveOccurred())
		}
		g.Expect(kube.Get(ctx, key, run)).To(Succeed())
		job := &batchv1.Job{}
		jobKey := client.ObjectKey{Namespace: run.Namespace, Name: run.Status.Steps[0].Verification.Attempts[0].Job}
		g.Expect(kube.Get(ctx, jobKey, job)).To(Succeed())

		pod := &corev1.Pod{
			Name: "oom-pod", Namespace: run.Namespace,
			Labels:          map[string]string{batchv1.ControllerUidLabel: string(job.UID)},
			OwnerReferences: []metav1.OwnerReference{*metav1.NewControllerRef(job, batchv1.SchemeGroupVersion.WithKind("Job"))},
			Status: corev1.PodStatus{
				ContainerStatuses: []corev1.ContainerStatus{{
					Name: verifierContainer,
					State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{
						ExitCode: 137, Reason: "OOMKilled",
					}},
				}},
			},
		}
		g.Expect(kube.Create(ctx, pod)).To(Succeed())
		job.Status.Conditions = []batchv1.JobCondition{{Type: batchv1.JobFailed, Status: corev1.ConditionTrue}}
		g.Expect(kube.Status().Update(ctx, job)).To(Succeed())

		for range 3 {
			_, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: key})
			g.Expect(err).NotTo(HaveOccurred())
		}
		g.Expect(kube.Get(ctx, key, run)).To(Succeed())
		g.Expect(run.Status.Reason).To(Equal("VerificationInfrastructureError"))
		g.Expect(run.Status.Steps[0].Message).To(ContainSubstring("exited with code 137 (OOMKilled)"))
	})

	t.Run("ImagePullBackOff waiting pod surfaces container waiting diagnostic", func(t *testing.T) {
		g := NewWithT(t)
		ctx := t.Context()
		run := newSingleVerifyRun("pull-err", 0)
		kube := newVerifyTestClient(g, run)
		key := client.ObjectKeyFromObject(run)
		r := &Reconciler{Client: kube, Verifiers: map[string]string{"skrov-verifier": img}}
		for range 4 {
			_, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: key})
			g.Expect(err).NotTo(HaveOccurred())
		}
		g.Expect(kube.Get(ctx, key, run)).To(Succeed())
		job := &batchv1.Job{}
		jobKey := client.ObjectKey{Namespace: run.Namespace, Name: run.Status.Steps[0].Verification.Attempts[0].Job}
		g.Expect(kube.Get(ctx, jobKey, job)).To(Succeed())

		pod := &corev1.Pod{
			Name: "pull-pod", Namespace: run.Namespace,
			Labels:          map[string]string{batchv1.ControllerUidLabel: string(job.UID)},
			OwnerReferences: []metav1.OwnerReference{*metav1.NewControllerRef(job, batchv1.SchemeGroupVersion.WithKind("Job"))},
			Status: corev1.PodStatus{
				ContainerStatuses: []corev1.ContainerStatus{{
					Name: verifierContainer,
					State: corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{
						Reason: "ImagePullBackOff", Message: "Back-off pulling image",
					}},
				}},
			},
		}
		g.Expect(kube.Create(ctx, pod)).To(Succeed())
		job.Status.Conditions = []batchv1.JobCondition{{
			Type: batchv1.JobFailed, Status: corev1.ConditionTrue, Reason: batchv1.JobReasonDeadlineExceeded,
		}}
		g.Expect(kube.Status().Update(ctx, job)).To(Succeed())

		for range 3 {
			_, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: key})
			g.Expect(err).NotTo(HaveOccurred())
		}
		g.Expect(kube.Get(ctx, key, run)).To(Succeed())
		g.Expect(run.Status.Reason).To(Equal("VerificationInfrastructureError"))
		g.Expect(run.Status.Steps[0].Message).To(ContainSubstring("DeadlineExceeded: ImagePullBackOff: Back-off pulling image"))
	})

	t.Run("init container failure reads init container logs", func(t *testing.T) {
		g := NewWithT(t)
		ctx := t.Context()
		run := newSingleVerifyRun("init-fail", 0)
		kube := newVerifyTestClient(g, run)
		key := client.ObjectKeyFromObject(run)
		podName := "init-pod"
		reader := &fakePodLogReader{
			logs: map[string][]byte{
				run.Namespace + "/" + podName + "/fetch-source": []byte("source server returned HTTP 403\n"),
			},
		}
		r := &Reconciler{Client: kube, Verifiers: map[string]string{"skrov-verifier": img}, PodLogs: reader}
		for range 4 {
			_, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: key})
			g.Expect(err).NotTo(HaveOccurred())
		}
		g.Expect(kube.Get(ctx, key, run)).To(Succeed())
		job := &batchv1.Job{}
		jobKey := client.ObjectKey{Namespace: run.Namespace, Name: run.Status.Steps[0].Verification.Attempts[0].Job}
		g.Expect(kube.Get(ctx, jobKey, job)).To(Succeed())

		pod := &corev1.Pod{
			Name: podName, Namespace: run.Namespace,
			Labels:          map[string]string{batchv1.ControllerUidLabel: string(job.UID)},
			OwnerReferences: []metav1.OwnerReference{*metav1.NewControllerRef(job, batchv1.SchemeGroupVersion.WithKind("Job"))},
			Status: corev1.PodStatus{
				InitContainerStatuses: []corev1.ContainerStatus{{
					Name:  "fetch-source",
					State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{ExitCode: 2}},
				}},
			},
		}
		g.Expect(kube.Create(ctx, pod)).To(Succeed())
		job.Status.Conditions = []batchv1.JobCondition{{Type: batchv1.JobFailed, Status: corev1.ConditionTrue}}
		g.Expect(kube.Status().Update(ctx, job)).To(Succeed())

		for range 3 {
			_, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: key})
			g.Expect(err).NotTo(HaveOccurred())
		}
		g.Expect(kube.Get(ctx, key, run)).To(Succeed())
		g.Expect(run.Status.Reason).To(Equal("VerificationInfrastructureError"))
		g.Expect(run.Status.Steps[0].Message).To(ContainSubstring("source server returned HTTP 403"))
	})
}

func TestStopVerificationPreservesFailureMessageWhileWaitingForJobDeletion(t *testing.T) {
	g := NewWithT(t)
	ctx := t.Context()
	run := newSingleVerifyRun("preserve-msg", 0)
	run.Finalizers = []string{runFinalizer}
	jobName := "workflow-uid-preserve-msg-verify-0-1"
	job := &batchv1.Job{
		Name:            jobName,
		Namespace:       run.Namespace,
		UID:             types.UID(jobName),
		Finalizers:      []string{"foregroundDeletion"},
		OwnerReferences: []metav1.OwnerReference{*metav1.NewControllerRef(run, v1.GroupVersion.WithKind("WorkflowRun"))},
	}
	wantMsg := "verifier Job " + jobName + " failed to create a Pod: FailedCreate: exceeded quota"
	run.Status = v1.WorkflowRunStatus{
		Phase:   v1.WorkflowRunStopping,
		Reason:  "VerificationInfrastructureError",
		Message: "step verify: " + wantMsg,
		Steps: []v1.WorkflowStepStatus{{
			Name:    "verify",
			Phase:   v1.WorkflowStepFailed,
			Reason:  "VerificationInfrastructureError",
			Message: wantMsg,
			Verification: &v1.WorkflowVerification{
				Image: testVerifierImagePrefix + strings.Repeat("5", 64),
				Attempts: []v1.WorkflowVerificationAttempt{{
					Job:        jobName,
					UID:        job.UID,
					Outcome:    verificationInfrastructureError,
					Diagnostic: "FailedCreate: exceeded quota",
				}},
			},
		}},
	}
	kube := newVerifyTestClient(g, run, job)
	r := &Reconciler{Client: kube}
	key := client.ObjectKeyFromObject(run)
	_, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: key})
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(kube.Get(ctx, key, run)).To(Succeed())
	g.Expect(run.Status.Phase).To(Equal(v1.WorkflowRunStopping))
	g.Expect(run.Status.Steps[0].Message).To(Equal(wantMsg))
	// Confirm the Job received deletion timestamp.
	liveJob := &batchv1.Job{}
	g.Expect(kube.Get(ctx, client.ObjectKeyFromObject(job), liveJob)).To(Succeed())
	g.Expect(liveJob.DeletionTimestamp).NotTo(BeNil())
}

func TestKubePodLogReaderQueriesPodLogEndpointWithBounds(t *testing.T) {
	g := NewWithT(t)
	var gotPath, gotContainer, gotTailLines, gotLimitBytes string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotPath = r.URL.Path
		gotContainer = r.URL.Query().Get("container")
		gotTailLines = r.URL.Query().Get("tailLines")
		gotLimitBytes = r.URL.Query().Get("limitBytes")
		_, _ = w.Write([]byte("0123456789abcdef"))
	}))
	t.Cleanup(server.Close)

	reader, err := newKubePodLogReader(&rest.Config{Host: server.URL})
	g.Expect(err).NotTo(HaveOccurred())
	data, err := reader.ReadPodLogs(t.Context(), "tenant-acme", "verify-pod", verifierContainer, 120, 8)
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(gotPath).To(Equal("/api/v1/namespaces/tenant-acme/pods/verify-pod/log"))
	g.Expect(gotContainer).To(Equal(verifierContainer))
	g.Expect(gotTailLines).To(Equal("120"))
	g.Expect(gotLimitBytes).To(Equal("8"))
	g.Expect(string(data)).To(Equal("01234567"))
}

func TestTailUTF8PreservesRuneBoundaries(t *testing.T) {
	g := NewWithT(t)
	// "é" is 2 bytes, "—" is 3 bytes.
	input := "prefix—café"
	for limit := 1; limit <= len(input)+2; limit++ {
		got := tailUTF8(input, limit)
		g.Expect(utf8.ValidString(got)).To(BeTrue(), "limit=%d", limit)
		g.Expect(len(got)).To(BeNumerically("<=", limit), "limit=%d", limit)
		g.Expect(strings.HasSuffix(input, got)).To(BeTrue(), "limit=%d", limit)
	}
}

func TestVerifierSuspendedTransientEventRunningDeadlineAndCreateForbidden(t *testing.T) {
	img := testVerifierImagePrefix + strings.Repeat("6", 64)

	t.Run("suspended Job annotates step message", func(t *testing.T) {
		g := NewWithT(t)
		ctx := t.Context()
		run := newSingleVerifyRun("suspended-job", 0)
		kube := newVerifyTestClient(g, run)
		key := client.ObjectKeyFromObject(run)
		r := &Reconciler{Client: kube, Verifiers: map[string]string{"skrov-verifier": img}}
		for range 4 {
			_, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: key})
			g.Expect(err).NotTo(HaveOccurred())
		}
		g.Expect(kube.Get(ctx, key, run)).To(Succeed())
		job := &batchv1.Job{}
		jobKey := client.ObjectKey{Namespace: run.Namespace, Name: run.Status.Steps[0].Verification.Attempts[0].Job}
		g.Expect(kube.Get(ctx, jobKey, job)).To(Succeed())
		job.Status.Conditions = []batchv1.JobCondition{{
			Type: batchv1.JobSuspended, Status: corev1.ConditionTrue, Reason: "JobSuspended", Message: "Job suspended",
		}}
		g.Expect(kube.Status().Update(ctx, job)).To(Succeed())

		_, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: key})
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(kube.Get(ctx, key, run)).To(Succeed())
		g.Expect(run.Status.Phase).To(Equal(v1.WorkflowRunRunning))
		g.Expect(run.Status.Steps[0].Message).To(ContainSubstring("Job suspended"))
	})

	t.Run("transient FailedCreate annotates without failing fast", func(t *testing.T) {
		g := NewWithT(t)
		ctx := t.Context()
		run := newSingleVerifyRun("transient-event", 0)
		kube := newVerifyTestClient(g, run)
		key := client.ObjectKeyFromObject(run)
		r := &Reconciler{Client: kube, Verifiers: map[string]string{"skrov-verifier": img}}
		for range 4 {
			_, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: key})
			g.Expect(err).NotTo(HaveOccurred())
		}
		g.Expect(kube.Get(ctx, key, run)).To(Succeed())
		job := &batchv1.Job{}
		jobKey := client.ObjectKey{Namespace: run.Namespace, Name: run.Status.Steps[0].Verification.Attempts[0].Job}
		g.Expect(kube.Get(ctx, jobKey, job)).To(Succeed())
		run.Status.Steps[0].Verification.Attempts[0].StartedAt = new(metav1.NewTime(time.Now().Add(-time.Minute)))
		g.Expect(kube.Status().Update(ctx, run)).To(Succeed())

		ev := &corev1.Event{
			Name:           "ev-transient",
			Namespace:      run.Namespace,
			InvolvedObject: corev1.ObjectReference{Kind: "Job", Name: job.Name, Namespace: run.Namespace, UID: job.UID},
			Reason:         eventReasonFailedCreate,
			Type:           corev1.EventTypeWarning,
			Message:        "Error creating: Internal error occurred: etcdserver: leader changed",
			LastTimestamp:  metav1.Now(),
		}
		g.Expect(kube.Create(ctx, ev)).To(Succeed())
		_, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: key})
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(kube.Get(ctx, key, run)).To(Succeed())
		g.Expect(run.Status.Phase).To(Equal(v1.WorkflowRunRunning))
		g.Expect(run.Status.Steps[0].Message).To(ContainSubstring("leader changed"))
	})

	t.Run("DeadlineExceeded while container still running reads logs", func(t *testing.T) {
		g := NewWithT(t)
		ctx := t.Context()
		run := newSingleVerifyRun("running-deadline", 0)
		kube := newVerifyTestClient(g, run)
		key := client.ObjectKeyFromObject(run)
		podName := "running-pod"
		reader := &fakePodLogReader{
			logs: map[string][]byte{
				run.Namespace + "/" + podName + "/" + verifierContainer: []byte("playwright hung waiting for page load\n"),
			},
		}
		r := &Reconciler{Client: kube, Verifiers: map[string]string{"skrov-verifier": img}, PodLogs: reader}
		for range 4 {
			_, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: key})
			g.Expect(err).NotTo(HaveOccurred())
		}
		g.Expect(kube.Get(ctx, key, run)).To(Succeed())
		job := &batchv1.Job{}
		jobKey := client.ObjectKey{Namespace: run.Namespace, Name: run.Status.Steps[0].Verification.Attempts[0].Job}
		g.Expect(kube.Get(ctx, jobKey, job)).To(Succeed())

		pod := &corev1.Pod{
			Name: podName, Namespace: run.Namespace,
			Labels:          map[string]string{batchv1.ControllerUidLabel: string(job.UID)},
			OwnerReferences: []metav1.OwnerReference{*metav1.NewControllerRef(job, batchv1.SchemeGroupVersion.WithKind("Job"))},
			Status: corev1.PodStatus{
				ContainerStatuses: []corev1.ContainerStatus{{
					Name:  verifierContainer,
					State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}},
				}},
			},
		}
		g.Expect(kube.Create(ctx, pod)).To(Succeed())
		job.Status.Conditions = []batchv1.JobCondition{{
			Type: batchv1.JobFailed, Status: corev1.ConditionTrue, Reason: batchv1.JobReasonDeadlineExceeded,
		}}
		g.Expect(kube.Status().Update(ctx, job)).To(Succeed())

		for range 3 {
			_, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: key})
			g.Expect(err).NotTo(HaveOccurred())
		}
		g.Expect(kube.Get(ctx, key, run)).To(Succeed())
		g.Expect(run.Status.Reason).To(Equal("VerificationInfrastructureError"))
		g.Expect(run.Status.Steps[0].Message).To(ContainSubstring("DeadlineExceeded: playwright hung waiting for page load"))
	})

	t.Run("Job creation forbidden surfaces API server reason", func(t *testing.T) {
		g := NewWithT(t)
		ctx := t.Context()
		run := newSingleVerifyRun("create-forbidden", 0)
		scheme := runtime.NewScheme()
		g.Expect(v1.AddToScheme(scheme)).To(Succeed())
		g.Expect(batchv1.AddToScheme(scheme)).To(Succeed())
		g.Expect(corev1.AddToScheme(scheme)).To(Succeed())
		kube := fake.NewClientBuilder().WithScheme(scheme).WithObjects(run).
			WithStatusSubresource(&v1.WorkflowRun{}, &batchv1.Job{}).
			WithInterceptorFuncs(interceptor.Funcs{
				Create: func(ctx context.Context, underlying client.WithWatch, object client.Object, opts ...client.CreateOption) error {
					if _, isJob := object.(*batchv1.Job); isJob {
						return apierrors.NewForbidden(
							schema.GroupResource{Group: "batch", Resource: "jobs"},
							object.GetName(),
							errors.New("exceeded quota: count/jobs.batch"),
						)
					}
					return underlying.Create(ctx, object, opts...)
				},
			}).Build()
		key := client.ObjectKeyFromObject(run)
		r := &Reconciler{Client: kube, Verifiers: map[string]string{"skrov-verifier": img}}
		for range 5 {
			_, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: key})
			g.Expect(err).NotTo(HaveOccurred())
		}
		g.Expect(kube.Get(ctx, key, run)).To(Succeed())
		g.Expect(run.Status.Phase).To(Equal(v1.WorkflowRunFailed))
		g.Expect(run.Status.Reason).To(Equal("VerifierUnavailable"))
		g.Expect(run.Status.Steps[0].Message).To(ContainSubstring("exceeded quota: count/jobs.batch"))
	})
}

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

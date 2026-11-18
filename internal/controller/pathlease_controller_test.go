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

package controller_test

import (
	"testing"
	"time"

	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/events"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	slipwayv1alpha1 "github.com/tflynn3/slipway/api/v1alpha1"
	"github.com/tflynn3/slipway/internal/controller"
)

const repository = "github.com/acme/checkout"

// ledger is one test's namespace of leases.
type ledger struct {
	t         *testing.T
	g         Gomega
	namespace string
}

func newLedger(t *testing.T) *ledger {
	t.Helper()
	g := NewWithT(t)
	g.SetDefaultEventuallyTimeout(wait)
	g.SetDefaultEventuallyPollingInterval(poll)
	g.SetDefaultConsistentlyDuration(settle)
	g.SetDefaultConsistentlyPollingInterval(poll)

	namespace := &corev1.Namespace{}
	namespace.GenerateName = "ledger-"
	g.Expect(kube.Create(ctx, namespace)).To(Succeed())
	return &ledger{t: t, g: g, namespace: namespace.Name}
}

// work describes a lease to create. Tests name leases in creation order so
// the order holds whether the controller first observes them together or apart.
type work struct {
	name       string
	repository string
	mode       slipwayv1alpha1.PathLeaseMode
	writes     []slipwayv1alpha1.PathPattern
	reads      []slipwayv1alpha1.PathPattern
	seconds    int32
}

// lease creates a lease for a piece of work.
func (l *ledger) lease(w work) {
	l.t.Helper()
	lease := &slipwayv1alpha1.PathLease{}
	lease.Namespace, lease.Name = l.namespace, w.name
	lease.Spec.Repository = w.repository
	if lease.Spec.Repository == "" {
		lease.Spec.Repository = repository
	}
	lease.Spec.Mode = w.mode
	lease.Spec.Writes = w.writes
	lease.Spec.Reads = w.reads
	lease.Spec.Holder = "change/" + w.name
	lease.Spec.LeaseDurationSeconds = w.seconds
	l.g.Expect(kube.Create(ctx, lease)).To(Succeed())
}

// read returns a lease as stored.
func (l *ledger) read(g Gomega, name string) *slipwayv1alpha1.PathLease {
	lease := &slipwayv1alpha1.PathLease{}
	g.Expect(kube.Get(ctx, types.NamespacedName{Namespace: l.namespace, Name: name}, lease)).To(Succeed())
	return lease
}

// standing is where a lease stands among the leases it conflicts with.
type standing struct {
	phase      slipwayv1alpha1.PathLeasePhase
	mergeReady bool
	waitingFor []string
	mergeAfter []string
}

func held() standing {
	return standing{phase: slipwayv1alpha1.PathLeaseHeld, mergeReady: true}
}

func heldAfter(earlier ...string) standing {
	return standing{phase: slipwayv1alpha1.PathLeaseHeld, mergeAfter: earlier}
}

func waitingFor(earlier ...string) standing {
	return standing{phase: slipwayv1alpha1.PathLeasePending, waitingFor: earlier}
}

func expired() standing {
	return standing{phase: slipwayv1alpha1.PathLeaseExpired}
}

// expect asserts where a lease stands.
func (l *ledger) expect(g Gomega, name string, want standing) {
	lease := l.read(g, name)
	g.Expect(lease.Status.Phase).To(Equal(want.phase), name)
	g.Expect(lease.Status.WaitingFor).To(Equal(want.waitingFor), name)
	g.Expect(lease.Status.MergeAfter).To(Equal(want.mergeAfter), name)
	g.Expect(lease.Status.ObservedGeneration).To(Equal(lease.Generation), name)
	g.Expect(meta.IsStatusConditionTrue(lease.Status.Conditions, slipwayv1alpha1.PathLeaseConditionHeld)).
		To(Equal(want.phase == slipwayv1alpha1.PathLeaseHeld), name)
	g.Expect(meta.IsStatusConditionTrue(lease.Status.Conditions, slipwayv1alpha1.PathLeaseConditionMergeReady)).
		To(Equal(want.mergeReady), name)
}

// stands waits until every named lease stands as given.
func (l *ledger) stands(want map[string]standing) {
	l.t.Helper()
	l.g.Eventually(func(g Gomega) {
		for name, standing := range want {
			l.expect(g, name, standing)
		}
	}).Should(Succeed())
}

// release deletes a lease.
func (l *ledger) release(name string) {
	l.t.Helper()
	lease := &slipwayv1alpha1.PathLease{}
	lease.Namespace, lease.Name = l.namespace, name
	l.g.Expect(kube.Delete(ctx, lease)).To(Succeed())
}

func patterns(values ...string) []slipwayv1alpha1.PathPattern {
	converted := make([]slipwayv1alpha1.PathPattern, 0, len(values))
	for _, value := range values {
		converted = append(converted, slipwayv1alpha1.PathPattern(value))
	}
	return converted
}

func TestLeaseWithoutConflictsIsHeld(t *testing.T) {
	l := newLedger(t)
	l.lease(work{name: "a", writes: patterns("internal/cart/**", "api/cart.proto")})

	l.stands(map[string]standing{"a": held()})
	lease := l.read(l.g, "a")
	l.g.Expect(lease.Spec.Mode).To(Equal(slipwayv1alpha1.PathLeaseOrdered), "the mode defaults to Ordered")
	l.g.Expect(lease.Spec.LeaseDurationSeconds).To(BeEquivalentTo(3600), "the duration defaults to an hour")
	ready := meta.FindStatusCondition(lease.Status.Conditions, slipwayv1alpha1.PathLeaseConditionMergeReady)
	l.g.Expect(ready.Reason).To(Equal(slipwayv1alpha1.ReasonNoEarlierConflicts))
}

func TestLeasesOnSeparatePathsAreIndependent(t *testing.T) {
	l := newLedger(t)
	l.lease(work{name: "a", writes: patterns("internal/cart/**"), mode: slipwayv1alpha1.PathLeaseExclusive})
	l.lease(work{name: "b", writes: patterns("internal/pricing/**"), mode: slipwayv1alpha1.PathLeaseExclusive})
	l.lease(work{name: "c", writes: patterns("docs/*.md")})

	l.stands(map[string]standing{"a": held(), "b": held(), "c": held()})
}

func TestOrderedLeasesMergeInOrder(t *testing.T) {
	l := newLedger(t)
	l.lease(work{name: "a", writes: patterns("internal/cart/**")})
	l.lease(work{name: "b", writes: patterns("internal/cart/cart.go")})
	l.lease(work{name: "c", writes: patterns("internal/**/cart.go")})

	// Each proceeds at once, and merges after the earlier leases it conflicts
	// with.
	l.stands(map[string]standing{"a": held(), "b": heldAfter("a"), "c": heldAfter("a", "b")})
	second := meta.FindStatusCondition(l.read(l.g, "b").Status.Conditions, slipwayv1alpha1.PathLeaseConditionMergeReady)
	l.g.Expect(second.Reason).To(Equal(slipwayv1alpha1.ReasonEarlierLeasesMergeFirst))
	l.g.Expect(second.Message).To(ContainSubstring("a"))

	l.release("a")
	l.stands(map[string]standing{"b": held(), "c": heldAfter("b")})

	l.release("b")
	l.stands(map[string]standing{"c": held()})
}

func TestExclusiveLeaseHoldsLaterWorkBack(t *testing.T) {
	l := newLedger(t)
	l.lease(work{name: "a", writes: patterns("go.mod", "go.sum"), mode: slipwayv1alpha1.PathLeaseExclusive})
	l.lease(work{name: "b", writes: patterns("**/go.mod")})

	l.stands(map[string]standing{"a": held(), "b": waitingFor("a")})
	waiting := meta.FindStatusCondition(l.read(l.g, "b").Status.Conditions, slipwayv1alpha1.PathLeaseConditionHeld)
	l.g.Expect(waiting.Reason).To(Equal(slipwayv1alpha1.ReasonWaitingForEarlierLeases))

	l.release("a")
	l.stands(map[string]standing{"b": held()})
}

func TestLaterExclusiveLeaseWaitsForOrderedWork(t *testing.T) {
	l := newLedger(t)
	l.lease(work{name: "a", writes: patterns("api/**")})
	l.lease(work{name: "b", writes: patterns("api/cart.proto"), mode: slipwayv1alpha1.PathLeaseExclusive})

	l.stands(map[string]standing{"a": held(), "b": waitingFor("a")})
	l.release("a")
	l.stands(map[string]standing{"b": held()})
}

func TestWaitingLeaseStillOrdersLaterWork(t *testing.T) {
	l := newLedger(t)
	l.lease(work{name: "a", writes: patterns("internal/cart/**"), mode: slipwayv1alpha1.PathLeaseExclusive})
	l.lease(work{name: "b", writes: patterns("internal/cart/cart.go", "docs/cart.md")})
	l.lease(work{name: "c", writes: patterns("docs/*.md")})

	// b waits for a. c does not touch a's paths, proceeds, and merges after b.
	l.stands(map[string]standing{"a": held(), "b": waitingFor("a"), "c": heldAfter("b")})
}

func TestPathLeaseSameSecondArrivalKeepsExistingOrder(t *testing.T) {
	for _, tc := range []struct {
		name   string
		mode   slipwayv1alpha1.PathLeaseMode
		legacy bool
		later  standing
	}{
		{name: "exclusive", mode: slipwayv1alpha1.PathLeaseExclusive, later: waitingFor("z-first")},
		{name: "ordered", mode: slipwayv1alpha1.PathLeaseOrdered, later: heldAfter("z-first")},
		{name: "existing grant without a queue position", mode: slipwayv1alpha1.PathLeaseExclusive, legacy: true, later: waitingFor("z-first")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			ctx := t.Context()
			scheme := runtime.NewScheme()
			g.Expect(slipwayv1alpha1.AddToScheme(scheme)).To(Succeed())
			created := metav1.NewTime(time.Now().Truncate(time.Second))
			newLease := func(name string) *slipwayv1alpha1.PathLease {
				lease := &slipwayv1alpha1.PathLease{
					Spec: slipwayv1alpha1.PathLeaseSpec{
						Repository: repository, Holder: name, Mode: tc.mode, Writes: patterns("go.mod"), LeaseDurationSeconds: 3600,
					},
				}
				lease.Name, lease.Namespace = name, "leases"
				lease.CreationTimestamp, lease.Generation = created, 1
				return lease
			}
			first := newLease("z-first")
			if tc.legacy {
				first.Status.Phase = slipwayv1alpha1.PathLeaseHeld
			}
			kube := fake.NewClientBuilder().WithScheme(scheme).WithObjects(first).
				WithStatusSubresource(&slipwayv1alpha1.PathLease{}).
				WithIndex(&slipwayv1alpha1.PathLease{}, "spec.repository", func(object client.Object) []string {
					return []string{object.(*slipwayv1alpha1.PathLease).Spec.Repository}
				}).Build()
			reconcile := func() {
				// A new reconciler has only the decisions persisted on the leases.
				r := &controller.PathLeaseReconciler{Client: kube, Recorder: events.NewFakeRecorder(8)}
				key := client.ObjectKey{Namespace: first.Namespace, Name: repository}
				_, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: key})
				g.Expect(err).NotTo(HaveOccurred())
			}
			check := func(lease *slipwayv1alpha1.PathLease, want standing) {
				g.Expect(kube.Get(ctx, client.ObjectKeyFromObject(lease), lease)).To(Succeed())
				g.Expect(lease.Status.Phase).To(Equal(want.phase), lease.Name)
				g.Expect(lease.Status.WaitingFor).To(Equal(want.waitingFor), lease.Name)
				g.Expect(lease.Status.MergeAfter).To(Equal(want.mergeAfter), lease.Name)
				g.Expect(meta.IsStatusConditionTrue(lease.Status.Conditions, slipwayv1alpha1.PathLeaseConditionMergeReady)).
					To(Equal(want.mergeReady), lease.Name)
			}
			if !tc.legacy {
				reconcile()
				check(first, held())
			}
			later := newLease("a-second")
			g.Expect(kube.Create(ctx, later)).To(Succeed())
			g.Expect(later.CreationTimestamp).To(Equal(created))
			reconcile()
			check(first, held())
			check(later, tc.later)
			g.Expect(first.Status.QueuePosition).To(BeNumerically(">", 0))
			g.Expect(later.Status.QueuePosition).To(BeNumerically(">", first.Status.QueuePosition))
			position := later.Status.QueuePosition
			g.Expect(kube.Delete(ctx, first)).To(Succeed())
			reconcile()
			check(later, held())
			g.Expect(later.Status.QueuePosition).To(Equal(position))
		})
	}
}

func TestDeletingLeaseReleasesQueueBeforeFinalization(t *testing.T) {
	l := newLedger(t)
	l.lease(work{name: "a", writes: patterns("go.mod"), mode: slipwayv1alpha1.PathLeaseExclusive})
	l.lease(work{name: "b", writes: patterns("go.mod")})
	l.stands(map[string]standing{"a": held(), "b": waitingFor("a")})

	first := l.read(l.g, "a")
	first.Finalizers = []string{"example.test/cleanup"}
	l.g.Expect(kube.Update(ctx, first)).To(Succeed())
	l.release("a")
	l.stands(map[string]standing{"b": held()})
	l.g.Expect(l.read(l.g, "a").DeletionTimestamp.IsZero()).To(BeFalse())
}

func TestReadsConflictWithWrites(t *testing.T) {
	l := newLedger(t)
	// a changes what b depends on, and c changes what a depends on.
	l.lease(work{name: "a", writes: patterns("internal/pricing/**"), reads: patterns("internal/tax/**")})
	l.lease(work{name: "b", writes: patterns("internal/cart/**"), reads: patterns("internal/pricing/price.go")})
	l.lease(work{name: "c", writes: patterns("internal/tax/rates.go")})
	// d depends on what b depends on, which is no conflict.
	l.lease(work{name: "d", writes: patterns("internal/orders/**"), reads: patterns("internal/pricing/**", "internal/tax/**")})

	l.stands(map[string]standing{
		"a": held(),
		"b": heldAfter("a"),
		"c": heldAfter("a"),
		"d": heldAfter("a", "c"),
	})
}

func TestLeasesAreComparedWithinARepositoryAndNamespace(t *testing.T) {
	l := newLedger(t)
	other := newLedger(t)
	l.lease(work{name: "a", writes: patterns("**"), mode: slipwayv1alpha1.PathLeaseExclusive})
	l.lease(work{name: "b", writes: patterns("**"), mode: slipwayv1alpha1.PathLeaseExclusive, repository: "github.com/acme/billing"})
	other.lease(work{name: "c", writes: patterns("**"), mode: slipwayv1alpha1.PathLeaseExclusive})

	l.stands(map[string]standing{"a": held(), "b": held()})
	other.stands(map[string]standing{"c": held()})
}

func TestLeaseExpires(t *testing.T) {
	l := newLedger(t)
	l.lease(work{name: "a", writes: patterns("internal/cart/**"), mode: slipwayv1alpha1.PathLeaseExclusive, seconds: 2})
	l.lease(work{name: "b", writes: patterns("internal/cart/cart.go")})

	// a is never renewed, so it expires and b goes ahead.
	l.stands(map[string]standing{"a": expired(), "b": held()})
	lapsed := meta.FindStatusCondition(l.read(l.g, "a").Status.Conditions, slipwayv1alpha1.PathLeaseConditionHeld)
	l.g.Expect(lapsed.Reason).To(Equal(slipwayv1alpha1.ReasonLeaseExpired))

	// Renewing an expired lease does not revive it: b was admitted since.
	lease := l.read(l.g, "a")
	now := metav1.NowMicro()
	lease.Spec.RenewTime = &now
	l.g.Expect(kube.Update(ctx, lease)).To(Succeed())
	l.stands(map[string]standing{"a": expired(), "b": held()})
	l.g.Consistently(func(g Gomega) {
		l.expect(g, "a", expired())
		l.expect(g, "b", held())
	}).Should(Succeed())
}

func TestRenewingKeepsALeaseHeld(t *testing.T) {
	l := newLedger(t)
	l.lease(work{name: "a", writes: patterns("internal/cart/**"), mode: slipwayv1alpha1.PathLeaseExclusive, seconds: 3})
	l.lease(work{name: "b", writes: patterns("internal/cart/cart.go")})
	l.stands(map[string]standing{"a": held(), "b": waitingFor("a")})

	// Renew for longer than the lease lasts.
	for range 5 {
		time.Sleep(time.Second)
		l.g.Eventually(func(g Gomega) {
			lease := l.read(g, "a")
			now := metav1.NowMicro()
			lease.Spec.RenewTime = &now
			g.Expect(kube.Update(ctx, lease)).To(Succeed())
		}).Should(Succeed())
		l.stands(map[string]standing{"a": held(), "b": waitingFor("a")})
	}

	// Once the renewals stop, the lease runs out.
	l.stands(map[string]standing{"a": expired(), "b": held()})
}

func TestOnlyRenewalChangesALease(t *testing.T) {
	l := newLedger(t)
	l.lease(work{name: "a", writes: patterns("internal/cart/**"), reads: patterns("api/**")})
	l.stands(map[string]standing{"a": held()})

	for name, mutate := range map[string]func(*slipwayv1alpha1.PathLeaseSpec){
		"repository": func(spec *slipwayv1alpha1.PathLeaseSpec) { spec.Repository = "github.com/acme/billing" },
		"writes":     func(spec *slipwayv1alpha1.PathLeaseSpec) { spec.Writes = patterns("internal/**") },
		"reads":      func(spec *slipwayv1alpha1.PathLeaseSpec) { spec.Reads = nil },
		"mode":       func(spec *slipwayv1alpha1.PathLeaseSpec) { spec.Mode = slipwayv1alpha1.PathLeaseExclusive },
		"holder":     func(spec *slipwayv1alpha1.PathLeaseSpec) { spec.Holder = "someone-else" },
	} {
		t.Run(name, func(t *testing.T) {
			g := NewWithT(t)
			lease := l.read(g, "a")
			mutate(&lease.Spec)
			err := kube.Update(ctx, lease)
			g.Expect(apierrors.IsInvalid(err)).To(BeTrue(), "%v", err)
			g.Expect(err.Error()).To(ContainSubstring(name + " is immutable"))
		})
	}

	lease := l.read(l.g, "a")
	now := metav1.NowMicro()
	lease.Spec.RenewTime = &now
	lease.Spec.LeaseDurationSeconds = 7200
	l.g.Expect(kube.Update(ctx, lease)).To(Succeed())
}

func TestLeaseValidation(t *testing.T) {
	l := newLedger(t)
	valid := func() *slipwayv1alpha1.PathLease {
		lease := &slipwayv1alpha1.PathLease{}
		lease.Namespace, lease.Name = l.namespace, "valid"
		lease.Spec.Repository = repository
		lease.Spec.Writes = patterns("internal/cart/**")
		lease.Spec.Holder = "change/1"
		return lease
	}
	l.g.Expect(kube.Create(ctx, valid(), client.DryRunAll)).To(Succeed())

	for name, mutate := range map[string]func(*slipwayv1alpha1.PathLeaseSpec){
		"repository with a scheme": func(spec *slipwayv1alpha1.PathLeaseSpec) {
			spec.Repository = "https://github.com/acme/checkout"
		},
		"repository without a path": func(spec *slipwayv1alpha1.PathLeaseSpec) { spec.Repository = "github.com" },
		"no writes":                 func(spec *slipwayv1alpha1.PathLeaseSpec) { spec.Writes = nil },
		"pattern with a leading slash": func(spec *slipwayv1alpha1.PathLeaseSpec) {
			spec.Writes = patterns("/internal/cart")
		},
		"pattern with a trailing slash": func(spec *slipwayv1alpha1.PathLeaseSpec) {
			spec.Writes = patterns("internal/cart/")
		},
		"pattern with an empty segment": func(spec *slipwayv1alpha1.PathLeaseSpec) {
			spec.Reads = patterns("internal//cart")
		},
		"empty pattern":     func(spec *slipwayv1alpha1.PathLeaseSpec) { spec.Writes = patterns("") },
		"unknown mode":      func(spec *slipwayv1alpha1.PathLeaseSpec) { spec.Mode = "Shared" },
		"empty holder":      func(spec *slipwayv1alpha1.PathLeaseSpec) { spec.Holder = "" },
		"negative duration": func(spec *slipwayv1alpha1.PathLeaseSpec) { spec.LeaseDurationSeconds = -1 },
	} {
		t.Run(name, func(t *testing.T) {
			g := NewWithT(t)
			lease := valid()
			mutate(&lease.Spec)
			err := kube.Create(ctx, lease, client.DryRunAll)
			g.Expect(apierrors.IsInvalid(err)).To(BeTrue(), "%v", err)
		})
	}
}

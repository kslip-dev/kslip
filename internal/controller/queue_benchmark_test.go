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
	"context"
	"fmt"
	"testing"

	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/tools/events"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	v1 "github.com/tflynn3/slipway/api/v1alpha1"
	"github.com/tflynn3/slipway/internal/controller"
	seatdispatch "github.com/tflynn3/slipway/internal/seat"
)

func BenchmarkSeatQueueScans(b *testing.B) {
	for _, size := range []int{1, 8, 32} {
		b.Run(fmt.Sprintf("seats_%d", size), func(b *testing.B) {
			g := NewWithT(b)
			ctx := b.Context()
			namespace := &corev1.Namespace{}
			namespace.GenerateName = "bench-seats-"
			g.Expect(kube.Create(ctx, namespace)).To(Succeed())

			claims := make([]*v1.AgentClaim, size)
			assignments := make([]client.Object, 0, size)
			for i := range claims {
				name := fmt.Sprintf("seat-%02d", i)
				key := metav1.ObjectMeta{Name: name, Namespace: namespace.Name}
				claims[i] = &v1.AgentClaim{ObjectMeta: key}
				work := &v1.Assignment{ObjectMeta: key, Spec: v1.AssignmentSpec{ClaimName: name, Text: "queued"}}
				g.Expect(kube.Create(ctx, work)).To(Succeed())
				assignments = append(assignments, work)
			}
			index := fake.NewClientBuilder().WithScheme(kube.Scheme()).
				WithIndex(&v1.Assignment{}, seatdispatch.AssignmentQueueIndex, seatdispatch.AssignmentQueueKey).
				WithObjects(assignments...).Build()
			b.Run("live", func(b *testing.B) { benchmarkSeatSelection(b, claims, nil) })
			b.Run("indexed", func(b *testing.B) { benchmarkSeatSelection(b, claims, index) })
		})
	}
}

func benchmarkSeatSelection(b *testing.B, claims []*v1.AgentClaim, cache client.Reader) {
	reader := &countingQueueReader{Reader: kube}
	for b.Loop() {
		name, err := seatdispatch.SelectIdle(b.Context(), reader, cache, claims, nil)
		if err != nil || name != "" {
			b.Fatalf("all %d seats have queued work, got %q, %v", len(claims), name, err)
		}
	}
	b.ReportMetric(float64(reader.lists)/float64(b.N), "live_lists/op")
}

type countingQueueReader struct {
	client.Reader
	lists int
}

func (r *countingQueueReader) List(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error {
	r.lists++
	return r.Reader.List(ctx, list, opts...)
}

func BenchmarkPathLeaseQueueScans(b *testing.B) {
	for _, size := range []int{8, 32, 128} {
		b.Run(fmt.Sprintf("leases_%d", size), func(b *testing.B) {
			g := NewWithT(b)
			ctx := b.Context()
			namespace := &corev1.Namespace{}
			namespace.GenerateName = "bench-leases-"
			g.Expect(kube.Create(ctx, namespace)).To(Succeed())

			for i := range size {
				name := fmt.Sprintf("lease-%03d", i)
				lease := &v1.PathLease{
					Spec: v1.PathLeaseSpec{Repository: repository, Holder: name, Writes: patterns(fmt.Sprintf("src/package-%03d/**", i))},
				}
				lease.Name, lease.Namespace = name, namespace.Name
				g.Expect(kube.Create(ctx, lease)).To(Succeed())
			}

			list := &v1.PathLeaseList{}
			g.Eventually(func(g Gomega) {
				g.Expect(kube.List(ctx, list, client.InNamespace(namespace.Name))).To(Succeed())
				g.Expect(list.Items).To(HaveLen(size))
				for _, lease := range list.Items {
					g.Expect(lease.Status.QueuePosition).To(BeNumerically(">", 0))
					g.Expect(lease.Status.Phase).To(Equal(v1.PathLeaseHeld))
				}
			}).WithTimeout(wait).Should(Succeed())

			r := &controller.PathLeaseReconciler{Client: kube, Recorder: events.NewFakeRecorder(1)}
			key := client.ObjectKey{Namespace: namespace.Name, Name: repository}
			req := ctrl.Request{NamespacedName: key}
			for b.Loop() {
				if _, err := r.Reconcile(ctx, req); err != nil {
					b.Fatal(err)
				}
			}
			b.ReportMetric(float64(size*(size-1)/2), "pairs/op")
		})
	}
}

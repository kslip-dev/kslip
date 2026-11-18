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

package app

import (
	"context"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/a2aproject/a2a-go/v2/a2a"
	kagentv1alpha3 "github.com/kagent-dev/kagent/go/api/v1alpha3"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1 "github.com/tflynn3/slipway/api/v1alpha1"
	"github.com/tflynn3/slipway/internal/kagent/fake"
	"github.com/tflynn3/slipway/internal/seat"
)

func BenchmarkWorkflowDispatch(b *testing.B) {
	for _, rate := range []int{16, 64, 128} {
		for _, burst := range []int{1, 4} {
			b.Run(fmt.Sprintf("%d_per_second/burst_%d", rate, burst), func(b *testing.B) {
				benchmarkWorkflowDispatch(b, rate, burst)
			})
		}
	}
}

func benchmarkWorkflowDispatch(b *testing.B, rate, burst int) {
	const batchSize = 16
	g := NewWithT(b)
	ctx := b.Context()
	kube, err := client.NewWithWatch(cfg, client.Options{Scheme: NewScheme()})
	g.Expect(err).NotTo(HaveOccurred())
	server, err := fake.Start()
	g.Expect(err).NotTo(HaveOccurred())
	b.Cleanup(server.Stop)
	set := createDispatchBenchmarkTeam(b, g, kube, server)

	var requests atomic.Uint64
	config := rest.CopyConfig(cfg)
	config.Wrap(func(next http.RoundTripper) http.RoundTripper {
		return dispatchBenchmarkTransport{RoundTripper: next, requests: &requests}
	})
	opts := testOptions()
	opts.Kagent.APIURL = server.URL()
	opts.CallbackBindAddress = freeAddress(b)
	opts.CallbackURL = "http://" + opts.CallbackBindAddress
	startWithConfig(b, config, opts)
	g.Eventually(func(g Gomega) {
		claims := &v1.AgentClaimList{}
		g.Expect(kube.List(ctx, claims, client.InNamespace(set.Namespace))).To(Succeed())
		g.Expect(claims.Items).To(HaveLen(4))
		for _, claim := range claims.Items {
			g.Expect(claim.Status.Phase).To(Equal(v1.AgentClaimBound))
		}
	}).WithTimeout(30 * time.Second).Should(Succeed())

	before := requests.Load()
	var samples []float64
	batch := 0
	for b.Loop() {
		prefix := fmt.Sprintf("dispatch-%d-", batch)
		batch++
		batchCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
		latencies, err := dispatchBenchmarkBatch(batchCtx, kube, server, set, prefix, batchSize, rate, burst)
		cancel()
		g.Expect(err).NotTo(HaveOccurred())
		samples = append(samples, latencies...)
	}
	slices.Sort(samples)
	b.ReportMetric(samples[(len(samples)*95-1)/100], "p95_dispatch_ms")
	b.ReportMetric(float64(requests.Load()-before)/float64(len(samples)), "controller_requests/run")
	b.ReportMetric(float64(len(samples))/b.Elapsed().Seconds(), "dispatches/s")
}

func createDispatchBenchmarkTeam(b *testing.B, g Gomega, kube client.Client, server *fake.Server) *v1.AgentSet {
	ctx := b.Context()
	namespace := &corev1.Namespace{}
	namespace.GenerateName = "workflow-dispatch-"
	createWorkflowTestObject(b, g, kube, namespace)

	agent := &kagentv1alpha3.Agent{}
	agent.Namespace, agent.Name = namespace.Name, "dispatch-agent"
	agent.Spec.Template.Ref = &corev1.LocalObjectReference{Name: "benchmark"}
	agent.Spec.HarnessRef = corev1.LocalObjectReference{Name: "default"}
	createWorkflowTestObject(b, g, kube, agent)
	server.SetAgent(client.ObjectKeyFromObject(agent), string(agent.UID), "benchmark")
	agent.Status.LatestSuccessfulRevision = "benchmark"
	g.Expect(kube.Status().Update(ctx, agent)).To(Succeed())

	group := v1.ClaimGroup{Name: "worker", Replicas: new(int32(4))}
	group.Template.Spec.AgentRef.Name = agent.Name
	set := &v1.AgentSet{Spec: v1.AgentSetSpec{Claims: []v1.ClaimGroup{group}}}
	set.Namespace, set.Name = namespace.Name, "workers"
	createWorkflowTestObject(b, g, kube, set)
	return set
}

func dispatchBenchmarkBatch(
	ctx context.Context, kube client.WithWatch, server *fake.Server, set *v1.AgentSet, prefix string, size, rate, burst int,
) ([]float64, error) {
	stream, err := kube.Watch(ctx, &v1.AssignmentList{}, client.InNamespace(set.Namespace))
	if err != nil {
		return nil, err
	}
	defer stream.Stop()
	submitted := make(chan error, 1)
	go func() { submitted <- submitDispatchBenchmarkRuns(ctx, kube, set, prefix, size, rate, burst) }()

	observed := make(map[string]struct{}, size)
	latencies := make([]float64, 0, size)
	for len(latencies) < size {
		select {
		case err := <-submitted:
			if err != nil {
				return nil, err
			}
			submitted = nil
		case event, open := <-stream.ResultChan():
			if !open {
				return nil, fmt.Errorf("Assignment watch closed after %d of %d dispatches", len(latencies), size)
			}
			work, ok := event.Object.(*v1.Assignment)
			if !ok || work.Status.TaskID == "" || len(work.OwnerReferences) != 1 ||
				!strings.HasPrefix(work.OwnerReferences[0].Name, prefix) {
				continue
			}
			if _, seen := observed[work.Status.TaskID]; seen {
				continue
			}
			readyAt, err := time.Parse(time.RFC3339Nano, work.Annotations[seat.WorkflowStepReadyAtAnnotation])
			if err != nil {
				return nil, fmt.Errorf("read step readiness: %w", err)
			}
			observed[work.Status.TaskID] = struct{}{}
			latencies = append(latencies, float64(time.Since(readyAt))/float64(time.Millisecond))
			server.Settle(work.Status.TaskID, a2a.TaskStateCompleted, "Finished")
		case <-ctx.Done():
			return nil, fmt.Errorf("observed %d of %d dispatches: %w", len(latencies), size, ctx.Err())
		}
	}
	return latencies, nil
}

func submitDispatchBenchmarkRuns(ctx context.Context, kube client.Client, set *v1.AgentSet, prefix string, size, rate, burst int) error {
	start := time.Now()
	for index := range size {
		if index%burst == 0 {
			interval := time.Duration(index) * time.Second / time.Duration(rate)
			timer := time.NewTimer(time.Until(start.Add(interval)))
			select {
			case <-timer.C:
			case <-ctx.Done():
				timer.Stop()
				return ctx.Err()
			}
		}
		run := &v1.WorkflowRun{Spec: v1.WorkflowRunSpec{AgentSet: set.Name, Steps: []v1.WorkflowStep{workflowAgentStep("build")}}}
		run.Namespace, run.Name = set.Namespace, fmt.Sprintf("%s%d", prefix, index)
		if err := kube.Create(ctx, run); err != nil {
			return err
		}
	}
	return nil
}

type dispatchBenchmarkTransport struct {
	http.RoundTripper
	requests *atomic.Uint64
}

func (t dispatchBenchmarkTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	t.requests.Add(1)
	return t.RoundTripper.RoundTrip(req)
}

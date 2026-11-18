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

package seat

import (
	"testing"
	"time"

	"github.com/a2aproject/a2a-go/v2/a2a"
	. "github.com/onsi/gomega"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"sigs.k8s.io/controller-runtime/pkg/metrics"

	v1 "github.com/tflynn3/slipway/api/v1alpha1"
)

func TestSeatMeasuresDispatchAndTaskReadOutcomes(t *testing.T) {
	b := newSeatBench(t)
	b.r.Notices = NewNoticeQueue()
	work := b.create("instrumented", time.Now(), false)
	b.update(work, func(work *v1.Assignment) {
		work.Annotations = map[string]string{WorkflowStepReadyAtAnnotation: time.Now().Add(-time.Second).Format(time.RFC3339Nano)}
	})

	const dispatchMetric = "slipway_assignment_dispatch_latency_seconds"
	const workflowMetric = "slipway_workflow_step_dispatch_latency_seconds"
	const sendMetric = "slipway_assignment_send_duration_seconds"
	beforeDispatch := histogramSamples(t, dispatchMetric, nil)
	beforeWorkflow := histogramSamples(t, workflowMetric, nil)
	openingSuccess := map[string]string{"kind": "opening", outcomeLabel: "success"}
	beforeSend := histogramSamples(t, sendMetric, openingSuccess)
	withoutHint := taskReads.WithLabelValues(readAfterWatchOrPoll, readUnchanged)
	noopHint := taskReads.WithLabelValues(readAfterNotification, readUnchanged)
	usefulHint := taskReads.WithLabelValues(readAfterNotification, readChanged)
	startWithoutHint, startNoopHint := testutil.ToFloat64(withoutHint), testutil.ToFloat64(noopHint)
	startUsefulHint, startConsumed := testutil.ToFloat64(usefulHint), testutil.ToFloat64(notificationReconciles)

	b.phase(work, v1.AssignmentRunning)
	b.g.Expect(histogramSamples(t, dispatchMetric, nil)).To(Equal(beforeDispatch + 1))
	b.g.Expect(histogramSamples(t, workflowMetric, nil)).To(Equal(beforeWorkflow + 1))
	b.g.Expect(histogramSamples(t, sendMetric, openingSuccess)).To(Equal(beforeSend + 1))
	b.g.Expect(b.reconcile()).To(Succeed())
	b.g.Expect(testutil.ToFloat64(withoutHint)).To(Equal(startWithoutHint + 1))

	b.g.Expect(b.r.Notices.offer(b.key)).To(Equal(noticeEnqueued))
	b.g.Expect(b.reconcile()).To(Succeed())
	b.g.Expect(testutil.ToFloat64(noopHint)).To(Equal(startNoopHint + 1))

	b.server.Settle(work.Status.TaskID, a2a.TaskStateCompleted, "Done.")
	b.g.Expect(b.r.Notices.offer(b.key)).To(Equal(noticeEnqueued))
	b.phase(work, v1.AssignmentSucceeded)
	b.g.Expect(testutil.ToFloat64(usefulHint)).To(Equal(startUsefulHint + 1))
	b.g.Expect(testutil.ToFloat64(notificationReconciles)).To(Equal(startConsumed + 2))
	b.g.Expect(histogramSamples(t, dispatchMetric, nil)).To(Equal(beforeDispatch + 1))
	b.g.Expect(histogramSamples(t, workflowMetric, nil)).To(Equal(beforeWorkflow + 1))
}

func histogramSamples(t *testing.T, name string, labels map[string]string) uint64 {
	t.Helper()
	families, err := metrics.Registry.Gather()
	if err != nil {
		t.Fatal(err)
	}
	for _, family := range families {
		if family.GetName() != name {
			continue
		}
		for _, metric := range family.GetMetric() {
			matched := 0
			for _, label := range metric.GetLabel() {
				if labels[label.GetName()] == label.GetValue() {
					matched++
				}
			}
			if matched == len(labels) && len(labels) == len(metric.GetLabel()) {
				return metric.GetHistogram().GetSampleCount()
			}
		}
	}
	return 0
}

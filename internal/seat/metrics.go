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
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"sigs.k8s.io/controller-runtime/pkg/metrics"

	v1 "github.com/tflynn3/slipway/api/v1alpha1"
)

const (
	readAfterNotification = "notification"
	readAfterWatchOrPoll  = "watch_or_poll"
	readChanged           = "changed"
	readUnchanged         = "unchanged"
	readLost              = "lost"
	outcomeError          = "error"
	outcomeLabel          = "outcome"

	noticeEnqueued  = "enqueued"
	noticeCoalesced = "coalesced"
	noticeDropped   = "dropped"
)

// WorkflowStepReadyAtAnnotation carries readiness from a WorkflowRun to its Assignment.
const WorkflowStepReadyAtAnnotation = "slipway.dev/workflow-step-ready-at"

var (
	notifications = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "slipway_seat_notifications_total",
		Help: "Valid kagent notifications by intake outcome.",
	}, []string{outcomeLabel})
	notificationReconciles = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "slipway_seat_notification_reconciles_total",
		Help: "Seat reconciliations that consumed a pending kagent notification.",
	})
	taskReads = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "slipway_seat_task_reads_total",
		Help: "Task observations by notification availability and their effect on Assignment status.",
	}, []string{"source", outcomeLabel})
	dispatchLatency = prometheus.NewHistogram(prometheus.HistogramOpts{
		Name:    "slipway_assignment_dispatch_latency_seconds",
		Help:    "Time from Assignment creation to the first observed kagent task recorded on the Assignment.",
		Buckets: []float64{0.1, 0.5, 1, 2, 5, 10, 30, 60, 120, 300, 600, 1800, 3600, 7200},
	})
	workflowDispatchLatency = prometheus.NewHistogram(prometheus.HistogramOpts{
		Name:    "slipway_workflow_step_dispatch_latency_seconds",
		Help:    "Time from an agent workflow step becoming runnable to its first kagent task ID being recorded.",
		Buckets: []float64{0.01, 0.05, 0.1, 0.25, 0.5, 1, 2, 5, 10, 30, 60, 120, 300, 600, 1800, 3600, 7200},
	})
	sendDuration = prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "slipway_assignment_send_duration_seconds",
		Help:    "Time spent sending an opening message or reply through the kagent gateway.",
		Buckets: []float64{0.01, 0.05, 0.1, 0.25, 0.5, 1, 2, 5, 10, 20, 30},
	}, []string{"kind", outcomeLabel})
)

func init() {
	metrics.Registry.MustRegister(notifications, notificationReconciles, taskReads, dispatchLatency, workflowDispatchLatency, sendDuration)
}

func recordTaskRead(source, outcome string, err error) {
	if source == "" {
		return
	}
	if err != nil {
		outcome = outcomeError
	}
	taskReads.WithLabelValues(source, outcome).Inc()
}

func recordSend(started time.Time, reply bool, err error) {
	kind, outcome := "opening", "success"
	if reply {
		kind = "reply"
	}
	if err != nil {
		outcome = outcomeError
	}
	sendDuration.WithLabelValues(kind, outcome).Observe(time.Since(started).Seconds())
}

func recordDispatch(work *v1.Assignment) {
	now := time.Now()
	if !work.CreationTimestamp.IsZero() {
		dispatchLatency.Observe(max(0, now.Sub(work.CreationTimestamp.Time).Seconds()))
	}
	if readyAt, err := time.Parse(time.RFC3339Nano, work.Annotations[WorkflowStepReadyAtAnnotation]); err == nil {
		workflowDispatchLatency.Observe(max(0, now.Sub(readyAt).Seconds()))
	}
}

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

package telemetry

import (
	"context"
	"flag"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	promclient "github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
	"go.opentelemetry.io/otel/attribute"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	v1 "github.com/kslip-dev/kslip/api/v1alpha1"
)

func TestInitPrometheusExportsAllControllerMetrics(t *testing.T) {
	t.Setenv("OTEL_SDK_DISABLED", "")
	t.Setenv("OTEL_METRICS_EXPORTER", "")
	t.Setenv("OTEL_EXPORTER_OTLP_ENDPOINT", "")
	t.Setenv("OTEL_EXPORTER_OTLP_METRICS_ENDPOINT", "")

	reg := promclient.NewRegistry()
	ctx := t.Context()

	// Verify sequential Init/Shutdown cycles reuse the collector without duplicate errors.
	first, err := Init(ctx, Config{ServiceVersion: "v0.0.1-test", EnablePrometheus: true}, reg)
	if err != nil {
		t.Fatalf("first Init failed: %v", err)
	}
	if !first.PrometheusEnabled() || first.OTLPEnabled() {
		t.Fatalf("got prom=%v otlp=%v, want prom=true otlp=false", first.PrometheusEnabled(), first.OTLPEnabled())
	}
	if err := first.Shutdown(ctx); err != nil {
		t.Fatalf("first Shutdown failed: %v", err)
	}

	provider, err := Init(ctx, Config{ServiceVersion: "v0.0.2-test", EnablePrometheus: true}, reg)
	if err != nil {
		t.Fatalf("second Init failed: %v", err)
	}
	t.Cleanup(func() { _ = provider.Shutdown(context.Background()) })

	RecordAgentClaimBinding(ctx, "bound")
	RecordAgentClaimRebind(ctx, "revision_update")
	RecordAgentClaimRecovery(ctx, "recovered")
	RecordAgentSetClaimOp(ctx, "created")
	RecordPathLeaseTransition(ctx, "Held", "Exclusive")
	RecordPathLeaseWait(ctx, "Exclusive", 2*time.Second)
	RecordAssignmentCompleted(ctx, "Succeeded", "COMPLETED", 5*time.Second)
	RecordChangeCompleted(ctx, "Succeeded", "Completed", 12*time.Second)
	RecordWorkflowRunCompleted(ctx, "Succeeded", "Completed", 20*time.Second)
	RecordWorkflowRunLeaseWait(ctx, "repository", 500*time.Millisecond)
	RecordWorkflowStepCompleted(ctx, "agent", "Succeeded", "Completed", 3*time.Second)
	RecordVerifierAttempt(ctx, "passed", "candidate", 4*time.Second)
	RecordWorkflowBacklogCompleted(ctx, "Succeeded", "Completed", 30*time.Second)
	RecordWorkflowBacklogRetry(ctx, "transient", "VerificationInfrastructureError")
	RecordWorkflowScheduleCycle(ctx, "Interval", "Succeeded", "Completed", 8*time.Second)
	RecordWorkflowDispatchRun(ctx, "processed")
	RecordWorkflowDispatchItem(ctx, "dispatched", "")
	RecordWorkflowDispatchItem(ctx, "skipped", "invalid_lease")
	RecordKagentSessionRequest(ctx, "create", "", 150*time.Millisecond)
	RecordKagentSessionRequest(ctx, "get", "not_found", 40*time.Millisecond)

	families, err := reg.Gather()
	if err != nil {
		t.Fatalf("Gather failed: %v", err)
	}
	got := map[string]bool{}
	for _, fam := range families {
		got[fam.GetName()] = true
	}

	want := []string{
		"kslip_agentclaim_bindings_total",
		"kslip_agentclaim_rebinds_total",
		"kslip_agentclaim_recoveries_total",
		"kslip_agentset_claim_operations_total",
		"kslip_pathlease_transitions_total",
		"kslip_pathlease_wait_duration_seconds",
		"kslip_assignment_completions_total",
		"kslip_assignment_duration_seconds",
		"kslip_change_completions_total",
		"kslip_change_duration_seconds",
		"kslip_workflow_run_completions_total",
		"kslip_workflow_run_duration_seconds",
		"kslip_workflow_run_lease_wait_duration_seconds",
		"kslip_workflow_step_completions_total",
		"kslip_workflow_step_duration_seconds",
		"kslip_verifier_attempts_total",
		"kslip_verifier_attempt_duration_seconds",
		"kslip_workflow_backlog_completions_total",
		"kslip_workflow_backlog_duration_seconds",
		"kslip_workflow_backlog_retries_total",
		"kslip_workflow_schedule_cycles_total",
		"kslip_workflow_schedule_cycle_duration_seconds",
		"kslip_workflow_dispatch_runs_total",
		"kslip_workflow_dispatch_items_total",
		"kslip_kagent_session_request_duration_seconds",
	}
	for _, name := range want {
		if !got[name] {
			t.Errorf("missing expected Prometheus metric %q (gathered %d families)", name, len(families))
		}
	}
}

func TestInventoryMetricsObserveAllClusterCRDs(t *testing.T) {
	scheme := runtime.NewScheme()
	if err := v1.AddToScheme(scheme); err != nil {
		t.Fatalf("AddToScheme: %v", err)
	}
	client := fake.NewClientBuilder().WithScheme(scheme).WithObjects(
		&v1.AgentClaim{
			Name: "c1", Namespace: "ns",
			Status: v1.AgentClaimStatus{Phase: v1.AgentClaimBound},
		},
		&v1.AgentClaim{
			Name: "c2", Namespace: "ns",
			Status: v1.AgentClaimStatus{Phase: v1.AgentClaimPending},
		},
		&v1.AgentSet{
			Name: "team", Namespace: "ns",
			Status: v1.AgentSetStatus{Replicas: 4, BoundReplicas: 3},
		},
		&v1.Assignment{
			Name: "a1", Namespace: "ns",
			Status: v1.AssignmentStatus{Phase: v1.AssignmentRunning},
		},
		&v1.PathLease{
			Name: "l1", Namespace: "ns",
			Spec:   v1.PathLeaseSpec{Mode: v1.PathLeaseExclusive},
			Status: v1.PathLeaseStatus{Phase: v1.PathLeaseHeld},
		},
		&v1.Change{
			Name: "ch1", Namespace: "ns",
			Status: v1.ChangeStatus{Phase: v1.ChangeBuilding},
		},
		&v1.WorkflowRun{
			Name: "r1", Namespace: "ns",
			Status: v1.WorkflowRunStatus{Phase: v1.WorkflowRunRunning},
		},
		&v1.WorkflowBacklog{
			Name: "b1", Namespace: "ns",
			Status: v1.WorkflowBacklogStatus{Phase: v1.BacklogPaused},
		},
		&v1.WorkflowSchedule{
			Name: "s1", Namespace: "ns",
			Spec: v1.WorkflowScheduleSpec{Suspend: true},
		},
		&v1.WorkflowDispatch{
			Name: "d1", Namespace: "ns",
		},
	).Build()

	reader := sdkmetric.NewManualReader()
	mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	t.Cleanup(func() { _ = mp.Shutdown(context.Background()) })

	reg, err := RegisterInventoryMetrics(mp, client)
	if err != nil {
		t.Fatalf("RegisterInventoryMetrics: %v", err)
	}
	t.Cleanup(func() { _ = reg.Unregister() })

	var rm metricdata.ResourceMetrics
	if err := reader.Collect(t.Context(), &rm); err != nil {
		t.Fatalf("Collect: %v", err)
	}
	metricsByName := map[string]metricdata.Metrics{}
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			metricsByName[m.Name] = m
		}
	}

	assertGaugePoint := func(metricName string, want int64, attrs ...attribute.KeyValue) {
		t.Helper()
		m, ok := metricsByName[metricName]
		if !ok {
			t.Fatalf("missing inventory metric %q", metricName)
		}
		gauge, ok := m.Data.(metricdata.Gauge[int64])
		if !ok {
			t.Fatalf("metric %q has type %T, want Gauge[int64]", metricName, m.Data)
		}
		for _, dp := range gauge.DataPoints {
			matched := true
			for _, kv := range attrs {
				val, exists := dp.Attributes.Value(kv.Key)
				if !exists || val != kv.Value {
					matched = false
					break
				}
			}
			if matched {
				if dp.Value != want {
					t.Errorf("%s%v = %d, want %d", metricName, attrs, dp.Value, want)
				}
				return
			}
		}
		t.Errorf("missing datapoint %s%v", metricName, attrs)
	}

	assertGaugePoint("kslip.agentclaims", 1, attribute.String("phase", "Bound"))
	assertGaugePoint("kslip.agentclaims", 1, attribute.String("phase", "Pending"))
	assertGaugePoint("kslip.agentset.replicas", 4, attribute.String("state", "desired"))
	assertGaugePoint("kslip.agentset.replicas", 3, attribute.String("state", "bound"))
	assertGaugePoint("kslip.assignments", 1, attribute.String("phase", "Running"))
	assertGaugePoint("kslip.pathleases", 1, attribute.String("phase", "Held"), attribute.String("mode", "Exclusive"))
	assertGaugePoint("kslip.pathleases", 0, attribute.String("phase", "Held"), attribute.String("mode", "Ordered"))
	assertGaugePoint("kslip.changes", 1, attribute.String("phase", "Building"))
	assertGaugePoint("kslip.workflow.runs", 1, attribute.String("phase", "Running"))
	assertGaugePoint("kslip.workflow.backlogs", 1, attribute.String("phase", "Paused"))
	assertGaugePoint("kslip.workflow.schedules", 1, attribute.String("state", "suspended"))
	assertGaugePoint("kslip.workflow.dispatches", 1, attribute.String("state", "active"))
}

func TestConfigValidationAndExporterResolution(t *testing.T) {
	t.Setenv("OTEL_METRICS_EXPORTER", "")
	t.Setenv("OTEL_EXPORTER_OTLP_ENDPOINT", "")
	t.Setenv("OTEL_EXPORTER_OTLP_METRICS_ENDPOINT", "")
	t.Setenv("OTEL_EXPORTER_OTLP_PROTOCOL", "")
	t.Setenv("OTEL_EXPORTER_OTLP_METRICS_PROTOCOL", "")

	exporters, err := resolveExporters(Config{EnablePrometheus: true})
	if err != nil || !exporters["prometheus"] || exporters["otlp"] {
		t.Fatalf("default exporters = %v, err=%v; want prometheus only", exporters, err)
	}

	exporters, err = resolveExporters(Config{EnablePrometheus: true, OTLPEndpoint: "http://otel:4317"})
	if err != nil || !exporters["prometheus"] || !exporters["otlp"] {
		t.Fatalf("endpoint exporters = %v, err=%v; want prometheus+otlp", exporters, err)
	}

	exporters, err = resolveExporters(Config{MetricsExporter: "none"})
	if err != nil || len(exporters) != 0 {
		t.Fatalf("none exporters = %v, err=%v; want empty", exporters, err)
	}

	for _, bad := range []Config{
		{MetricsExporter: "prometheus,none"},
		{MetricsExporter: "console"},
		{OTLPProtocol: "thrift"},
		{ExportInterval: -time.Second},
	} {
		if err := bad.Validate(); err == nil {
			t.Errorf("Validate(%+v) succeeded, want error", bad)
		}
	}
}

func TestNormalizeReasonBoundsCardinality(t *testing.T) {
	if got := normalizeReason("VerificationRejected"); got != "VerificationRejected" {
		t.Fatalf("got %q, want VerificationRejected", got)
	}
	if got := normalizeReason(""); got != "Unknown" {
		t.Fatalf("got %q, want Unknown", got)
	}
	if got := normalizeReason("arbitrary-user-string-12345"); got != "Other" {
		t.Fatalf("got %q, want Other", got)
	}
}

type staticProducer struct {
	scopes []metricdata.ScopeMetrics
}

func (s staticProducer) Produce(context.Context) ([]metricdata.ScopeMetrics, error) {
	return s.scopes, nil
}

func TestSkipFamiliesAndPadEmptyExponentialHistograms(t *testing.T) {
	own := promclient.NewRegistry()
	ownCounter := promclient.NewCounter(promclient.CounterOpts{Name: "kslip_native_total", Help: "native"})
	ownCounter.Inc()
	own.MustRegister(ownCounter)

	inner := staticProducer{scopes: []metricdata.ScopeMetrics{{
		Metrics: []metricdata.Metrics{
			{Name: "kslip_native_total", Data: metricdata.Sum[float64]{}},
			{
				Name: "workqueue_queue_duration_seconds",
				Data: metricdata.ExponentialHistogram[float64]{
					DataPoints: []metricdata.ExponentialHistogramDataPoint[float64]{{}},
				},
			},
		},
	}}}

	wrapped := padEmptyExponentialHistograms(skipFamilies{inner: inner, skip: own})
	got, err := wrapped.Produce(t.Context())
	if err != nil {
		t.Fatalf("Produce: %v", err)
	}
	if len(got) != 1 || len(got[0].Metrics) != 1 {
		t.Fatalf("expected 1 remaining metric after skipping native family, got %+v", got)
	}
	if got[0].Metrics[0].Name != "workqueue_queue_duration_seconds" {
		t.Fatalf("remaining metric = %q, want workqueue_queue_duration_seconds", got[0].Metrics[0].Name)
	}
	hist := got[0].Metrics[0].Data.(metricdata.ExponentialHistogram[float64])
	if len(hist.DataPoints[0].PositiveBucket.Counts) != 1 || hist.DataPoints[0].PositiveBucket.Counts[0] != 0 {
		t.Fatalf("expected 1 zero-count positive bucket, got %+v", hist.DataPoints[0].PositiveBucket.Counts)
	}

	// Gather error from skip Gatherer must be surfaced, not swallowed as nil.
	failing := skipFamilies{
		inner: inner,
		skip: promclient.GathererFunc(func() ([]*dto.MetricFamily, error) {
			return nil, context.DeadlineExceeded
		}),
	}
	if _, err := failing.Produce(t.Context()); err == nil {
		t.Fatal("expected skipFamilies.Produce to surface skip Gatherer error")
	}
}

func TestOTLPHTTPDefaultPathAndFlagPrecedence(t *testing.T) {
	var gotPath atomic.Value
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotPath.Store(r.URL.Path)
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(srv.Close)

	t.Setenv("OTEL_SDK_DISABLED", "")
	t.Setenv("OTEL_METRICS_EXPORTER", "")
	// Explicit Config.OTLPEndpoint must override env vars.
	t.Setenv("OTEL_EXPORTER_OTLP_ENDPOINT", "http://127.0.0.1:1")
	t.Setenv("OTEL_EXPORTER_OTLP_METRICS_ENDPOINT", "http://127.0.0.1:1/wrong")

	reg := promclient.NewRegistry()
	ctx := t.Context()
	p, err := Init(ctx, Config{
		ServiceVersion:  "v0.0.1-test",
		MetricsExporter: "otlp",
		OTLPEndpoint:    srv.URL,
		OTLPProtocol:    "http/protobuf",
		ExportInterval:  time.Hour,
	}, reg)
	if err != nil {
		t.Fatalf("Init OTLP HTTP: %v", err)
	}
	if !p.OTLPEnabled() || p.PrometheusEnabled() {
		t.Fatalf("got prom=%v otlp=%v, want prom=false otlp=true", p.PrometheusEnabled(), p.OTLPEnabled())
	}
	RecordAgentClaimBinding(ctx, "bound")
	if err := p.Shutdown(ctx); err != nil {
		t.Fatalf("Shutdown: %v", err)
	}
	if path, _ := gotPath.Load().(string); path != "/v1/metrics" {
		t.Fatalf("OTLP HTTP request path = %q, want /v1/metrics", path)
	}
}

func TestOTLPHTTPCustomPathPreserved(t *testing.T) {
	var gotPath atomic.Value
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotPath.Store(r.URL.Path)
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(srv.Close)

	t.Setenv("OTEL_SDK_DISABLED", "")
	t.Setenv("OTEL_METRICS_EXPORTER", "")
	t.Setenv("OTEL_EXPORTER_OTLP_ENDPOINT", "")
	t.Setenv("OTEL_EXPORTER_OTLP_METRICS_ENDPOINT", "")

	reg := promclient.NewRegistry()
	ctx := t.Context()
	p, err := Init(ctx, Config{
		MetricsExporter: "otlp",
		OTLPEndpoint:    srv.URL + "/custom/otlp",
		OTLPProtocol:    "http/protobuf",
		ExportInterval:  time.Hour,
	}, reg)
	if err != nil {
		t.Fatalf("Init OTLP HTTP custom path: %v", err)
	}
	RecordAgentClaimBinding(ctx, "bound")
	if err := p.Shutdown(ctx); err != nil {
		t.Fatalf("Shutdown: %v", err)
	}
	if path, _ := gotPath.Load().(string); path != "/custom/otlp" {
		t.Fatalf("OTLP HTTP custom path = %q, want /custom/otlp", path)
	}
}

func TestInitDisabledAndGRPCAndFlags(t *testing.T) {
	var cfg Config
	fs := flag.NewFlagSet("telemetry", flag.ContinueOnError)
	cfg.AddFlags(fs)
	if err := fs.Parse([]string{
		"--otel-metrics-exporter=none",
		"--otel-exporter-otlp-endpoint=localhost:4317",
		"--otel-exporter-otlp-protocol=grpc",
		"--otel-metric-export-interval=15s",
	}); err != nil {
		t.Fatalf("Parse flags: %v", err)
	}
	if cfg.MetricsExporter != "none" || cfg.OTLPEndpoint != "localhost:4317" ||
		cfg.OTLPProtocol != "grpc" || cfg.ExportInterval != 15*time.Second {
		t.Fatalf("unexpected parsed config: %+v", cfg)
	}

	t.Setenv("OTEL_SDK_DISABLED", "true")
	p, err := Init(t.Context(), Config{EnablePrometheus: true}, promclient.NewRegistry())
	if err != nil {
		t.Fatalf("Init disabled: %v", err)
	}
	if p.PrometheusEnabled() || p.OTLPEnabled() || p.MeterProvider() != nil {
		t.Fatalf("disabled provider state: prom=%v otlp=%v mp=%v", p.PrometheusEnabled(), p.OTLPEnabled(), p.MeterProvider())
	}
	if err := p.Shutdown(t.Context()); err != nil {
		t.Fatalf("Shutdown disabled: %v", err)
	}

	t.Setenv("OTEL_SDK_DISABLED", "")
	t.Setenv("OTEL_METRICS_EXPORTER", "")
	t.Setenv("OTEL_EXPORTER_OTLP_ENDPOINT", "")
	t.Setenv("OTEL_EXPORTER_OTLP_METRICS_ENDPOINT", "")
	grpcProvider, err := Init(t.Context(), Config{
		MetricsExporter: "otlp",
		OTLPEndpoint:    "http://127.0.0.1:4317",
		OTLPProtocol:    "grpc",
		ExportInterval:  time.Hour,
	}, promclient.NewRegistry())
	if err != nil {
		t.Fatalf("Init OTLP gRPC: %v", err)
	}
	if !grpcProvider.OTLPEnabled() {
		t.Fatal("expected OTLP gRPC enabled")
	}
	cancelCtx, cancel := context.WithTimeout(t.Context(), 200*time.Millisecond)
	defer cancel()
	_ = grpcProvider.Shutdown(cancelCtx)
}

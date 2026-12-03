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

// Package telemetry configures OpenTelemetry metrics and provides bounded-cardinality
// instruments across every kslip controller.
package telemetry

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"net/url"
	"os"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	promclient "github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
	prombridge "go.opentelemetry.io/contrib/bridges/prometheus"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/exporters/otlp/otlpmetric/otlpmetricgrpc"
	"go.opentelemetry.io/otel/exporters/otlp/otlpmetric/otlpmetrichttp"
	"go.opentelemetry.io/otel/exporters/prometheus"
	"go.opentelemetry.io/otel/metric"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	"go.opentelemetry.io/otel/sdk/resource"
	semconv "go.opentelemetry.io/otel/semconv/v1.43.0"
	ctrl "sigs.k8s.io/controller-runtime"
)

const (
	// DefaultServiceName is the default OpenTelemetry service.name resource attribute.
	DefaultServiceName = "kslip-controller"

	exporterPrometheus = "prometheus"
	exporterOTLP       = "otlp"
	exporterNone       = "none"

	protocolGRPC         = "grpc"
	protocolHTTPProtobuf = "http/protobuf"
)

var serviceInstanceID = uuid.NewString()

// PrometheusRegistry is the subset of a Prometheus registry used to bridge
// OpenTelemetry and controller-runtime metrics without duplicate series.
type PrometheusRegistry interface {
	promclient.Registerer
	promclient.Gatherer
}

// Config controls OpenTelemetry metrics export alongside the Prometheus scrape endpoint.
// Empty values defer to standard OTEL_* environment variables.
type Config struct {
	// ServiceName sets the service.name resource attribute unless OTEL_SERVICE_NAME overrides it.
	ServiceName string
	// ServiceVersion sets the service.version resource attribute.
	ServiceVersion string
	// MetricsExporter selects comma-separated metric exporters: "prometheus", "otlp", or "none".
	// Empty defaults to OTEL_METRICS_EXPORTER, or "prometheus" (plus "otlp" when an OTLP
	// endpoint is configured).
	MetricsExporter string
	// OTLPEndpoint configures the OTLP metrics destination when OTEL_EXPORTER_OTLP_* is unset.
	OTLPEndpoint string
	// OTLPProtocol selects "grpc" or "http/protobuf" when OTEL_EXPORTER_OTLP_*_PROTOCOL is unset.
	OTLPProtocol string
	// ExportInterval overrides the OTLP periodic export interval when positive.
	ExportInterval time.Duration
	// EnablePrometheus reports whether the manager exposes a Prometheus /metrics endpoint.
	EnablePrometheus bool
}

// AddFlags registers OpenTelemetry configuration flags using current field values as defaults.
func (c *Config) AddFlags(fs *flag.FlagSet) {
	fs.StringVar(&c.MetricsExporter, "otel-metrics-exporter", c.MetricsExporter,
		"Comma-separated OpenTelemetry metric exporters: prometheus, otlp, or none. Defaults to OTEL_METRICS_EXPORTER.")
	fs.StringVar(&c.OTLPEndpoint, "otel-exporter-otlp-endpoint", c.OTLPEndpoint,
		"OTLP collector endpoint for metrics export. Defaults to OTEL_EXPORTER_OTLP_METRICS_ENDPOINT or OTEL_EXPORTER_OTLP_ENDPOINT.")
	fs.StringVar(&c.OTLPProtocol, "otel-exporter-otlp-protocol", c.OTLPProtocol,
		"OTLP transport protocol for metrics export: grpc or http/protobuf. Defaults to OTEL_EXPORTER_OTLP_METRICS_PROTOCOL.")
	fs.DurationVar(&c.ExportInterval, "otel-metric-export-interval", c.ExportInterval,
		"Interval between OTLP metric exports. Zero uses OTEL_METRIC_EXPORT_INTERVAL or the SDK default (60s).")
}

// Validate checks explicit OpenTelemetry configuration values.
func (c Config) Validate() error {
	if c.ExportInterval < 0 {
		return errors.New("otel-metric-export-interval must not be negative")
	}
	if _, err := resolveExporters(c); err != nil {
		return err
	}
	if _, err := resolveProtocol(c); err != nil {
		return err
	}
	return nil
}

// Provider owns the OpenTelemetry MeterProvider and any Prometheus bridge registration.
type Provider struct {
	meterProvider     *sdkmetric.MeterProvider
	prometheusEnabled bool
	otlpEnabled       bool
	cleanup           func()
	registrations     []metric.Registration
	mu                sync.Mutex
}

// MeterProvider returns the configured SDK MeterProvider, or nil when metrics export is disabled.
func (p *Provider) MeterProvider() metric.MeterProvider {
	if p == nil || p.meterProvider == nil {
		return nil
	}
	return p.meterProvider
}

// PrometheusEnabled reports whether OpenTelemetry metrics are exposed on the Prometheus registry.
func (p *Provider) PrometheusEnabled() bool {
	return p != nil && p.prometheusEnabled
}

// OTLPEnabled reports whether periodic OTLP metric export is active.
func (p *Provider) OTLPEnabled() bool {
	return p != nil && p.otlpEnabled
}

// TrackRegistration attaches an asynchronous instrument registration to be unregistered on Shutdown.
func (p *Provider) TrackRegistration(reg metric.Registration) {
	if p == nil || reg == nil {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	p.registrations = append(p.registrations, reg)
}

// Shutdown flushes buffered metrics, unregisters asynchronous callbacks, and detaches the collector.
func (p *Provider) Shutdown(ctx context.Context) error {
	if p == nil {
		return nil
	}
	p.mu.Lock()
	regs := p.registrations
	p.registrations = nil
	p.mu.Unlock()

	var err error
	for _, reg := range regs {
		err = errors.Join(err, reg.Unregister())
	}
	if p.meterProvider != nil {
		err = errors.Join(err, p.meterProvider.Shutdown(ctx))
	}
	if p.cleanup != nil {
		p.cleanup()
	}
	return err
}

// Init builds and installs the global OpenTelemetry MeterProvider according to cfg and
// standard OTEL_* environment variables. When Prometheus pull and OTLP push are both active,
// controller-runtime's registry is bridged onto OTLP while skipping the OTel instruments
// already pushed natively so no series is exported twice.
func Init(ctx context.Context, cfg Config, reg PrometheusRegistry) (*Provider, error) {
	otel.SetErrorHandler(otel.ErrorHandlerFunc(func(err error) {
		ctrl.Log.WithName("telemetry").Error(err, "OpenTelemetry SDK error")
	}))
	if strings.EqualFold(strings.TrimSpace(os.Getenv("OTEL_SDK_DISABLED")), "true") {
		return &Provider{}, nil
	}
	exporters, err := resolveExporters(cfg)
	if err != nil {
		return nil, err
	}
	servePull := exporters[exporterPrometheus] && reg != nil
	pushOTLP := exporters[exporterOTLP]
	if !servePull && !pushOTLP {
		return &Provider{}, nil
	}

	res, err := buildResource(ctx, cfg)
	if err != nil {
		return nil, fmt.Errorf("build telemetry resource: %w", err)
	}

	var (
		readers   []sdkmetric.Reader
		producers []sdkmetric.Producer
		own       *promclient.Registry
		cleanup   func()
	)
	if servePull {
		own = promclient.NewRegistry()
		promReader, err := prometheus.New(prometheus.WithRegisterer(own))
		if err != nil {
			return nil, fmt.Errorf("create Prometheus metric exporter: %w", err)
		}
		cleanup, err = attachGatherer(reg, own)
		if err != nil {
			return nil, fmt.Errorf("attach OpenTelemetry collector to Prometheus registry: %w", err)
		}
		readers = append(readers, promReader)
	}
	if pushOTLP {
		otlpExp, err := newOTLPExporter(ctx, cfg)
		if err != nil {
			if cleanup != nil {
				cleanup()
			}
			return nil, err
		}
		if reg != nil {
			bridge := prombridge.NewMetricProducer(prombridge.WithGatherer(reg))
			if own != nil {
				bridge = skipFamilies{inner: bridge, skip: own}
			}
			producers = append(producers, padEmptyExponentialHistograms(bridge))
		}
		readerOpts := make([]sdkmetric.PeriodicReaderOption, 0, len(producers)+1)
		for _, prod := range producers {
			readerOpts = append(readerOpts, sdkmetric.WithProducer(prod))
		}
		if cfg.ExportInterval > 0 {
			readerOpts = append(readerOpts, sdkmetric.WithInterval(cfg.ExportInterval))
		}
		readers = append(readers, sdkmetric.NewPeriodicReader(otlpExp, readerOpts...))
	}

	mpOpts := make([]sdkmetric.Option, 0, len(readers)+1)
	mpOpts = append(mpOpts, sdkmetric.WithResource(res))
	for _, reader := range readers {
		mpOpts = append(mpOpts, sdkmetric.WithReader(reader))
	}
	mp := sdkmetric.NewMeterProvider(mpOpts...)
	otel.SetMeterProvider(mp)
	SetMeterProvider(mp)

	return &Provider{
		meterProvider:     mp,
		prometheusEnabled: servePull,
		otlpEnabled:       pushOTLP,
		cleanup:           cleanup,
	}, nil
}

func buildResource(ctx context.Context, cfg Config) (*resource.Resource, error) {
	serviceName := strings.TrimSpace(cfg.ServiceName)
	if serviceName == "" {
		serviceName = DefaultServiceName
	}
	attrs := []attribute.KeyValue{
		semconv.ServiceName(serviceName),
		semconv.ServiceInstanceID(serviceInstanceID),
	}
	if version := strings.TrimSpace(cfg.ServiceVersion); version != "" {
		attrs = append(attrs, semconv.ServiceVersion(version))
	}
	res, err := resource.New(ctx,
		resource.WithTelemetrySDK(),
		resource.WithSchemaURL(semconv.SchemaURL),
		resource.WithAttributes(attrs...),
		resource.WithFromEnv(),
	)
	if errors.Is(err, resource.ErrPartialResource) || errors.Is(err, resource.ErrSchemaURLConflict) {
		return res, nil
	}
	return res, err
}

func resolveExporters(cfg Config) (map[string]bool, error) {
	raw := strings.TrimSpace(cfg.MetricsExporter)
	if raw == "" {
		raw = strings.TrimSpace(os.Getenv("OTEL_METRICS_EXPORTER"))
	}
	if raw == "" {
		selected := map[string]bool{}
		if cfg.EnablePrometheus {
			selected[exporterPrometheus] = true
		}
		if hasOTLPEndpoint(cfg) {
			selected[exporterOTLP] = true
		}
		return selected, nil
	}
	selected := map[string]bool{}
	var hasNone bool
	for item := range strings.SplitSeq(raw, ",") {
		name := strings.ToLower(strings.TrimSpace(item))
		if name == "" {
			continue
		}
		switch name {
		case exporterNone:
			hasNone = true
		case exporterPrometheus, exporterOTLP:
			selected[name] = true
		default:
			return nil, fmt.Errorf("unsupported OpenTelemetry metrics exporter %q (want prometheus, otlp, or none)", name)
		}
	}
	if hasNone && len(selected) > 0 {
		return nil, fmt.Errorf("metrics exporter list %q cannot combine none with other exporters", raw)
	}
	if hasNone {
		return map[string]bool{}, nil
	}
	if len(selected) == 0 {
		return nil, fmt.Errorf("metrics exporter list %q names no exporter", raw)
	}
	return selected, nil
}

func hasOTLPEndpoint(cfg Config) bool {
	return strings.TrimSpace(cfg.OTLPEndpoint) != "" ||
		strings.TrimSpace(os.Getenv("OTEL_EXPORTER_OTLP_METRICS_ENDPOINT")) != "" ||
		strings.TrimSpace(os.Getenv("OTEL_EXPORTER_OTLP_ENDPOINT")) != ""
}

func resolveProtocol(cfg Config) (string, error) {
	raw := strings.TrimSpace(cfg.OTLPProtocol)
	if raw == "" {
		raw = strings.TrimSpace(os.Getenv("OTEL_EXPORTER_OTLP_METRICS_PROTOCOL"))
	}
	if raw == "" {
		raw = strings.TrimSpace(os.Getenv("OTEL_EXPORTER_OTLP_PROTOCOL"))
	}
	if raw == "" {
		return protocolGRPC, nil
	}
	switch strings.ToLower(raw) {
	case protocolGRPC:
		return protocolGRPC, nil
	case protocolHTTPProtobuf:
		return protocolHTTPProtobuf, nil
	default:
		return "", fmt.Errorf("unsupported OTLP protocol %q (want grpc or http/protobuf)", raw)
	}
}

func newOTLPExporter(ctx context.Context, cfg Config) (sdkmetric.Exporter, error) {
	protocol, err := resolveProtocol(cfg)
	if err != nil {
		return nil, err
	}
	endpoint := strings.TrimSpace(cfg.OTLPEndpoint)
	hasEnvEndpoint := strings.TrimSpace(os.Getenv("OTEL_EXPORTER_OTLP_METRICS_ENDPOINT")) != "" ||
		strings.TrimSpace(os.Getenv("OTEL_EXPORTER_OTLP_ENDPOINT")) != ""

	switch protocol {
	case protocolHTTPProtobuf:
		var opts []otlpmetrichttp.Option
		if endpoint != "" && !hasEnvEndpoint {
			opts = append(opts, otlpHTTPOptions(endpoint)...)
		}
		exp, err := otlpmetrichttp.New(ctx, opts...)
		if err != nil {
			return nil, fmt.Errorf("create OTLP HTTP metric exporter: %w", err)
		}
		return exp, nil
	default:
		var opts []otlpmetricgrpc.Option
		if endpoint != "" && !hasEnvEndpoint {
			opts = append(opts, otlpGRPCOptions(endpoint)...)
		}
		exp, err := otlpmetricgrpc.New(ctx, opts...)
		if err != nil {
			return nil, fmt.Errorf("create OTLP gRPC metric exporter: %w", err)
		}
		return exp, nil
	}
}

func otlpGRPCOptions(endpoint string) []otlpmetricgrpc.Option {
	if strings.Contains(endpoint, "://") {
		return []otlpmetricgrpc.Option{otlpmetricgrpc.WithEndpointURL(endpoint)}
	}
	return []otlpmetricgrpc.Option{otlpmetricgrpc.WithEndpoint(endpoint)}
}

func otlpHTTPOptions(endpoint string) []otlpmetrichttp.Option {
	if parsed, err := url.Parse(endpoint); err == nil && (parsed.Scheme == "http" || parsed.Scheme == "https") {
		return []otlpmetrichttp.Option{otlpmetrichttp.WithEndpointURL(endpoint)}
	}
	return []otlpmetrichttp.Option{otlpmetrichttp.WithEndpoint(endpoint)}
}

// dynamicCollector lets a single registered Prometheus Collector swap its active
// Gatherer cleanly across manager lifecycles (including multi-manager test runs).
type dynamicCollector struct {
	gatherer atomic.Pointer[promclient.Registry]
}

func (c *dynamicCollector) Describe(chan<- *promclient.Desc) {}

func (c *dynamicCollector) Collect(ch chan<- promclient.Metric) {
	reg := c.gatherer.Load()
	if reg == nil {
		return
	}
	reg.Collect(ch)
}

var (
	registryCollectorsMu sync.Mutex
	registryCollectors   = map[PrometheusRegistry]*dynamicCollector{}
)

func attachGatherer(reg PrometheusRegistry, own *promclient.Registry) (func(), error) {
	registryCollectorsMu.Lock()
	defer registryCollectorsMu.Unlock()

	holder := registryCollectors[reg]
	if holder == nil {
		holder = &dynamicCollector{}
		if err := reg.Register(holder); err != nil {
			return nil, err
		}
		registryCollectors[reg] = holder
	}
	holder.gatherer.Store(own)
	return func() {
		holder.gatherer.CompareAndSwap(own, nil)
	}, nil
}

// skipFamilies removes metric families owned by skip from inner's bridged batch
// so OTel instruments served on Prometheus are pushed natively once and never duplicated.
type skipFamilies struct {
	inner sdkmetric.Producer
	skip  promclient.Gatherer
}

func (p skipFamilies) Produce(ctx context.Context) ([]metricdata.ScopeMetrics, error) {
	scopes, err := p.inner.Produce(ctx)
	families, gerr := p.skip.Gather()
	if gerr != nil {
		otel.Handle(fmt.Errorf("gather OpenTelemetry metric families to skip: %w", gerr))
		return nil, err
	}
	skip := familyNames(families)
	for i := range scopes {
		scopes[i].Metrics = slices.DeleteFunc(scopes[i].Metrics, func(m metricdata.Metrics) bool {
			return skip[m.Name]
		})
	}
	return scopes, err
}

func familyNames(families []*dto.MetricFamily) map[string]bool {
	names := make(map[string]bool, len(families))
	for _, f := range families {
		names[f.GetName()] = true
	}
	return names
}

// padEmptyExponentialHistograms ensures bridged controller-runtime native histograms
// with zero positive buckets include one zero-count bucket so strict OTLP backends accept them.
func padEmptyExponentialHistograms(inner sdkmetric.Producer) sdkmetric.Producer {
	return paddingProducer{inner: inner}
}

type paddingProducer struct {
	inner sdkmetric.Producer
}

func (p paddingProducer) Produce(ctx context.Context) ([]metricdata.ScopeMetrics, error) {
	scopes, err := p.inner.Produce(ctx)
	for _, scope := range scopes {
		for _, m := range scope.Metrics {
			hist, ok := m.Data.(metricdata.ExponentialHistogram[float64])
			if !ok {
				continue
			}
			for i := range hist.DataPoints {
				if len(hist.DataPoints[i].PositiveBucket.Counts) == 0 {
					hist.DataPoints[i].PositiveBucket = metricdata.ExponentialBucket{Counts: []uint64{0}}
				}
			}
		}
	}
	return scopes, err
}

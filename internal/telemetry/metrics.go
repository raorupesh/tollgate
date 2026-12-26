// Package telemetry holds Tollgate's self-observability: Prometheus metrics
// and structured logging.
//
// Label cardinality is bounded on purpose: no label is ever derived from
// untrusted span data (service.name, attribute values). Tenant labels come
// only from the operator-defined token list.
package telemetry

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
)

const ns = "tollgate"

// Metrics groups every metric Tollgate exports.
type Metrics struct {
	Registry *prometheus.Registry

	// Receivers.
	SpansReceived *prometheus.CounterVec // transport
	SpansAccepted *prometheus.CounterVec // transport
	SpansRejected *prometheus.CounterVec // transport, reason
	Requests      *prometheus.CounterVec // transport, outcome
	TenantSpans   *prometheus.CounterVec // tenant, outcome

	// Queue.
	QueueSpans       prometheus.Gauge
	QueueRequests    prometheus.Gauge
	QueueCapacity    prometheus.Gauge
	QueueSpanLimit   prometheus.Gauge
	ProcessedSpans   prometheus.Counter
	ProcessingErrors prometheus.Counter

	// Redaction.
	Redactions *prometheus.CounterVec // rule, action

	// Sampler.
	SamplerTraces     *prometheus.CounterVec // decision, reason
	SamplerSpans      *prometheus.CounterVec // decision
	SamplerLateSpans  *prometheus.CounterVec // decision
	SamplerBuffered   prometheus.Gauge
	SamplerTraceCount prometheus.Gauge
	SamplerEvictions  prometheus.Counter
	SamplerOverrides  *prometheus.CounterVec // reason
	SamplerAwaitRoot  prometheus.Gauge
	FloorKeptTraces   prometheus.Counter

	// Batcher.
	BatchesFlushed *prometheus.CounterVec // trigger
	BatchSpans     prometheus.Histogram

	// Exporters.
	ExportedSpans   *prometheus.CounterVec // exporter
	ExportFailed    *prometheus.CounterVec // exporter, reason
	ExportRetries   *prometheus.CounterVec // exporter
	ExportLatency   *prometheus.HistogramVec
	ExportQueueLen  *prometheus.GaugeVec // exporter
	ExporterHealthy *prometheus.GaugeVec // exporter

	// Disk queue.
	DiskQueueBytes   *prometheus.GaugeVec   // exporter
	DiskQueueFiles   *prometheus.GaugeVec   // exporter
	DiskQueueSpilled *prometheus.CounterVec // exporter
	DiskQueueReplay  *prometheus.CounterVec // exporter
	DiskQueueDropped *prometheus.CounterVec // exporter, reason

	// Config.
	ConfigReloads *prometheus.CounterVec // result
	BuildInfo     *prometheus.GaugeVec
}

// NewMetrics registers all metrics (plus Go and process collectors) on a
// fresh registry. Using a private registry keeps tests isolated.
func NewMetrics() *Metrics {
	reg := prometheus.NewRegistry()
	f := factory{reg}
	m := &Metrics{
		Registry: reg,

		SpansReceived: f.counterVec("receiver_spans_received_total", "Spans received, before admission checks.", "transport"),
		SpansAccepted: f.counterVec("receiver_spans_accepted_total", "Spans accepted into the ingest queue.", "transport"),
		SpansRejected: f.counterVec("receiver_spans_rejected_total", "Spans rejected at admission.", "transport", "reason"),
		Requests:      f.counterVec("receiver_requests_total", "Export requests by outcome.", "transport", "outcome"),
		TenantSpans:   f.counterVec("tenant_spans_total", "Spans per tenant by admission outcome.", "tenant", "outcome"),

		QueueSpans:       f.gauge("queue_spans", "Spans currently in the ingest queue."),
		QueueRequests:    f.gauge("queue_requests", "Requests currently in the ingest queue."),
		QueueCapacity:    f.gauge("queue_capacity_requests", "Ingest queue capacity in requests."),
		QueueSpanLimit:   f.gauge("queue_capacity_spans", "Ingest queue capacity in spans."),
		ProcessedSpans:   f.counter("pipeline_processed_spans_total", "Spans processed by pipeline workers."),
		ProcessingErrors: f.counter("pipeline_errors_total", "Pipeline worker errors (spans dropped)."),

		Redactions: f.counterVec("redactions_total", "Redaction actions applied.", "rule", "action"),

		SamplerTraces:     f.counterVec("sampler_traces_total", "Tail-sampling decisions.", "decision", "reason"),
		SamplerSpans:      f.counterVec("sampler_spans_total", "Spans by tail-sampling decision.", "decision"),
		SamplerLateSpans:  f.counterVec("sampler_late_spans_total", "Spans that arrived after their trace was decided.", "decision"),
		SamplerBuffered:   f.gauge("sampler_buffered_spans", "Spans buffered awaiting a decision."),
		SamplerTraceCount: f.gauge("sampler_buffered_traces", "Traces buffered awaiting a decision."),
		SamplerEvictions:  f.counter("sampler_evictions_total", "Traces decided early because the buffer hit its memory cap."),
		SamplerOverrides:  f.counterVec("sampler_decision_overrides_total", "Cached drop decisions overridden by a late error, slow root or debug span.", "reason"),
		SamplerAwaitRoot:  f.gauge("sampler_awaiting_root_traces", "Traces past decision_wait still waiting (up to max_decision_wait) for their root span."),
		FloorKeptTraces:   f.counter("sampler_floor_kept_traces_total", "Traces kept only because of the Causeway floor policy."),

		BatchesFlushed: f.counterVec("batches_flushed_total", "Batches flushed by trigger.", "trigger"),
		BatchSpans: f.histogram("batch_spans", "Spans per flushed batch.",
			prometheus.ExponentialBuckets(1, 4, 9)),

		ExportedSpans:   f.counterVec("exporter_spans_exported_total", "Spans exported successfully.", "exporter"),
		ExportFailed:    f.counterVec("exporter_spans_failed_total", "Spans that could not be exported.", "exporter", "reason"),
		ExportRetries:   f.counterVec("exporter_retries_total", "Export retry attempts.", "exporter"),
		ExportLatency:   f.histogramVec("exporter_request_duration_seconds", "Export request latency.", prometheus.DefBuckets, "exporter", "result"),
		ExportQueueLen:  f.gaugeVec("exporter_queue_batches", "Batches waiting for an export worker.", "exporter"),
		ExporterHealthy: f.gaugeVec("exporter_healthy", "1 if the last export attempt succeeded.", "exporter"),

		DiskQueueBytes:   f.gaugeVec("diskqueue_bytes", "Bytes stored in the on-disk queue.", "exporter"),
		DiskQueueFiles:   f.gaugeVec("diskqueue_batches", "Batches stored in the on-disk queue.", "exporter"),
		DiskQueueSpilled: f.counterVec("diskqueue_spilled_total", "Batches written to the on-disk queue.", "exporter"),
		DiskQueueReplay:  f.counterVec("diskqueue_replayed_total", "Batches replayed from disk successfully.", "exporter"),
		DiskQueueDropped: f.counterVec("diskqueue_dropped_total", "Batches dropped by the on-disk queue.", "exporter", "reason"),

		ConfigReloads: f.counterVec("config_reloads_total", "Config reload attempts.", "result"),
		BuildInfo:     f.gaugeVec("build_info", "Build information.", "version", "goversion"),
	}
	reg.MustRegister(
		collectors.NewGoCollector(collectors.WithGoCollectorRuntimeMetrics(collectors.MetricsGC, collectors.MetricsMemory, collectors.MetricsScheduler)),
		collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}),
	)
	return m
}

type factory struct{ reg *prometheus.Registry }

func (f factory) counter(name, help string) prometheus.Counter {
	c := prometheus.NewCounter(prometheus.CounterOpts{Namespace: ns, Name: name, Help: help})
	f.reg.MustRegister(c)
	return c
}

func (f factory) counterVec(name, help string, labels ...string) *prometheus.CounterVec {
	c := prometheus.NewCounterVec(prometheus.CounterOpts{Namespace: ns, Name: name, Help: help}, labels)
	f.reg.MustRegister(c)
	return c
}

func (f factory) gauge(name, help string) prometheus.Gauge {
	g := prometheus.NewGauge(prometheus.GaugeOpts{Namespace: ns, Name: name, Help: help})
	f.reg.MustRegister(g)
	return g
}

func (f factory) gaugeVec(name, help string, labels ...string) *prometheus.GaugeVec {
	g := prometheus.NewGaugeVec(prometheus.GaugeOpts{Namespace: ns, Name: name, Help: help}, labels)
	f.reg.MustRegister(g)
	return g
}

func (f factory) histogram(name, help string, buckets []float64) prometheus.Histogram {
	h := prometheus.NewHistogram(prometheus.HistogramOpts{Namespace: ns, Name: name, Help: help, Buckets: buckets})
	f.reg.MustRegister(h)
	return h
}

func (f factory) histogramVec(name, help string, buckets []float64, labels ...string) *prometheus.HistogramVec {
	h := prometheus.NewHistogramVec(prometheus.HistogramOpts{Namespace: ns, Name: name, Help: help, Buckets: buckets}, labels)
	f.reg.MustRegister(h)
	return h
}

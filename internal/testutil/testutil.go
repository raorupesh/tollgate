// Package testutil builds OTLP test data.
package testutil

import (
	"encoding/binary"
	"time"

	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	resourcepb "go.opentelemetry.io/proto/otlp/resource/v1"
	tracepb "go.opentelemetry.io/proto/otlp/trace/v1"
)

// TraceID returns a deterministic 16-byte trace ID for n.
func TraceID(n uint64) []byte {
	b := make([]byte, 16)
	binary.BigEndian.PutUint64(b[:8], n*0x9e3779b97f4a7c15+1)
	binary.BigEndian.PutUint64(b[8:], n)
	return b
}

// SpanID returns a deterministic 8-byte span ID for n.
func SpanID(n uint64) []byte {
	b := make([]byte, 8)
	binary.BigEndian.PutUint64(b, n+1)
	return b
}

// Str builds a string attribute.
func Str(k, v string) *commonpb.KeyValue {
	return &commonpb.KeyValue{Key: k, Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: v}}}
}

// SpanOpt customises a span.
type SpanOpt func(*tracepb.Span)

// WithError marks the span status as ERROR.
func WithError() SpanOpt {
	return func(s *tracepb.Span) {
		s.Status = &tracepb.Status{Code: tracepb.Status_STATUS_CODE_ERROR, Message: "boom"}
	}
}

// WithParent sets the parent span ID.
func WithParent(id []byte) SpanOpt { return func(s *tracepb.Span) { s.ParentSpanId = id } }

// WithKind sets the span kind.
func WithKind(k tracepb.Span_SpanKind) SpanOpt { return func(s *tracepb.Span) { s.Kind = k } }

// WithAttrs appends attributes.
func WithAttrs(kv ...*commonpb.KeyValue) SpanOpt {
	return func(s *tracepb.Span) { s.Attributes = append(s.Attributes, kv...) }
}

// WithTiming sets start time and duration.
func WithTiming(start time.Time, d time.Duration) SpanOpt {
	return func(s *tracepb.Span) {
		s.StartTimeUnixNano = uint64(start.UnixNano())      //nolint:gosec // test data
		s.EndTimeUnixNano = uint64(start.Add(d).UnixNano()) //nolint:gosec // test data
	}
}

// Span builds a span; by default a 10ms SERVER root span starting now.
func Span(traceID []byte, spanID uint64, name string, opts ...SpanOpt) *tracepb.Span {
	now := time.Now()
	s := &tracepb.Span{
		TraceId:           traceID,
		SpanId:            SpanID(spanID),
		Name:              name,
		Kind:              tracepb.Span_SPAN_KIND_SERVER,
		StartTimeUnixNano: uint64(now.UnixNano()),                            //nolint:gosec // test data
		EndTimeUnixNano:   uint64(now.Add(10 * time.Millisecond).UnixNano()), //nolint:gosec // test data
	}
	for _, o := range opts {
		o(s)
	}
	return s
}

// Resource wraps spans for one service.
func Resource(service string, spans ...*tracepb.Span) *tracepb.ResourceSpans {
	return &tracepb.ResourceSpans{
		Resource: &resourcepb.Resource{Attributes: []*commonpb.KeyValue{Str("service.name", service)}},
		ScopeSpans: []*tracepb.ScopeSpans{{
			Scope: &commonpb.InstrumentationScope{Name: "test"},
			Spans: spans,
		}},
	}
}

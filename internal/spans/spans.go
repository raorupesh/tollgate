// Package spans defines Tollgate's in-pipeline span representation.
//
// OTLP nests spans as ResourceSpans → ScopeSpans → Span. The tail sampler
// needs spans grouped by trace instead, so requests are flattened into
// Span values that keep pointers to their (shared, immutable after
// redaction) Resource and Scope, and are regrouped by Group before export.
package spans

import (
	"encoding/hex"
	"unicode/utf8"

	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	resourcepb "go.opentelemetry.io/proto/otlp/resource/v1"
	tracepb "go.opentelemetry.io/proto/otlp/trace/v1"
)

// UnknownService is used when a resource has no service.name.
const UnknownService = "unknown_service"

// maxServiceNameLen bounds service names used as map keys.
const maxServiceNameLen = 256

// TraceID is a 16-byte OTLP trace ID usable as a map key.
type TraceID [16]byte

// String returns the lowercase hex form.
func (t TraceID) String() string { return hex.EncodeToString(t[:]) }

// Resource is a shared resource with its derived service name.
type Resource struct {
	Proto     *resourcepb.Resource
	SchemaURL string
	Service   string
}

// Scope is a shared instrumentation scope.
type Scope struct {
	Proto     *commonpb.InstrumentationScope
	SchemaURL string
}

// Span is one span plus pointers to its resource and scope.
type Span struct {
	Resource *Resource
	Scope    *Scope
	Span     *tracepb.Span
}

// TraceID returns the span's trace ID. Invalid lengths map to the zero ID.
func (s Span) TraceID() TraceID {
	var id TraceID
	if len(s.Span.GetTraceId()) == len(id) {
		copy(id[:], s.Span.GetTraceId())
	}
	return id
}

// Count returns the number of spans in a request.
func Count(rss []*tracepb.ResourceSpans) int {
	n := 0
	for _, rs := range rss {
		for _, ss := range rs.GetScopeSpans() {
			n += len(ss.GetSpans())
		}
	}
	return n
}

// CountByService returns span counts keyed by resource service.name.
func CountByService(rss []*tracepb.ResourceSpans) map[string]int {
	out := make(map[string]int, len(rss))
	for _, rs := range rss {
		n := 0
		for _, ss := range rs.GetScopeSpans() {
			n += len(ss.GetSpans())
		}
		if n > 0 {
			out[ServiceName(rs.GetResource())] += n
		}
	}
	return out
}

// ServiceName returns the resource's service.name attribute, bounded in length.
func ServiceName(r *resourcepb.Resource) string {
	for _, kv := range r.GetAttributes() {
		if kv.GetKey() == "service.name" {
			if s := kv.GetValue().GetStringValue(); s != "" {
				return truncateRunes(s, maxServiceNameLen)
			}
		}
	}
	return UnknownService
}

// truncateRunes cuts s to at most n bytes without splitting a UTF-8
// sequence, so a truncated name is still valid UTF-8.
func truncateRunes(s string, n int) string {
	if len(s) <= n {
		return s
	}
	for n > 0 && !utf8.RuneStart(s[n]) {
		n--
	}
	return s[:n]
}

// Flatten converts a request into Spans. Resources and scopes are shared
// between spans of the same group, never copied.
func Flatten(rss []*tracepb.ResourceSpans) []Span {
	out := make([]Span, 0, Count(rss))
	for _, rs := range rss {
		res := &Resource{Proto: rs.GetResource(), SchemaURL: rs.GetSchemaUrl(), Service: ServiceName(rs.GetResource())}
		for _, ss := range rs.GetScopeSpans() {
			sc := &Scope{Proto: ss.GetScope(), SchemaURL: ss.GetSchemaUrl()}
			for _, sp := range ss.GetSpans() {
				if sp == nil {
					continue
				}
				out = append(out, Span{Resource: res, Scope: sc, Span: sp})
			}
		}
	}
	return out
}

// Group rebuilds OTLP ResourceSpans from Spans, preserving first-seen order
// of resources, scopes and spans.
func Group(in []Span) []*tracepb.ResourceSpans {
	type scopeKey struct {
		res   *Resource
		scope *Scope
	}
	resIdx := map[*Resource]*tracepb.ResourceSpans{}
	scopeIdx := map[scopeKey]*tracepb.ScopeSpans{}
	var out []*tracepb.ResourceSpans
	for _, s := range in {
		rs, ok := resIdx[s.Resource]
		if !ok {
			rs = &tracepb.ResourceSpans{Resource: s.Resource.Proto, SchemaUrl: s.Resource.SchemaURL}
			resIdx[s.Resource] = rs
			out = append(out, rs)
		}
		k := scopeKey{s.Resource, s.Scope}
		ss, ok := scopeIdx[k]
		if !ok {
			ss = &tracepb.ScopeSpans{Scope: s.Scope.Proto, SchemaUrl: s.Scope.SchemaURL}
			scopeIdx[k] = ss
			rs.ScopeSpans = append(rs.ScopeSpans, ss)
		}
		ss.Spans = append(ss.Spans, s.Span)
	}
	return out
}

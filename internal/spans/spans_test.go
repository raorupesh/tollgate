package spans

import (
	"strings"
	"testing"
	"unicode/utf8"

	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	resourcepb "go.opentelemetry.io/proto/otlp/resource/v1"
	tracepb "go.opentelemetry.io/proto/otlp/trace/v1"
)

func resource(service string) *resourcepb.Resource {
	return &resourcepb.Resource{Attributes: []*commonpb.KeyValue{{
		Key:   "service.name",
		Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: service}},
	}}}
}

func TestServiceNameBoundsAndStaysValidUTF8(t *testing.T) {
	if got := ServiceName(nil); got != UnknownService {
		t.Errorf("nil resource: got %q", got)
	}
	if got := ServiceName(resource("checkout")); got != "checkout" {
		t.Errorf("got %q", got)
	}
	// 255 ASCII bytes followed by a 3-byte rune: a byte cut at 256 would
	// split the rune.
	long := strings.Repeat("a", maxServiceNameLen-1) + "€" + strings.Repeat("b", 10)
	got := ServiceName(resource(long))
	if len(got) > maxServiceNameLen || !utf8.ValidString(got) {
		t.Fatalf("len=%d valid=%t", len(got), utf8.ValidString(got))
	}
	if got != strings.Repeat("a", maxServiceNameLen-1) {
		t.Errorf("expected the cut before the multi-byte rune, got len %d", len(got))
	}
}

func TestFlattenGroupRoundTrip(t *testing.T) {
	sp := func(n byte) *tracepb.Span { return &tracepb.Span{TraceId: make([]byte, 16), SpanId: []byte{n}} }
	in := []*tracepb.ResourceSpans{
		{Resource: resource("a"), ScopeSpans: []*tracepb.ScopeSpans{
			{Scope: &commonpb.InstrumentationScope{Name: "s1"}, Spans: []*tracepb.Span{sp(1), nil, sp(2)}},
			{Scope: &commonpb.InstrumentationScope{Name: "s2"}, Spans: []*tracepb.Span{sp(3)}},
		}},
		{Resource: resource("b"), ScopeSpans: []*tracepb.ScopeSpans{{Spans: []*tracepb.Span{sp(4)}}}},
	}
	flat := Flatten(in)
	if len(flat) != 4 || Count(in) != 5 {
		t.Fatalf("flatten: got %d spans (nil skipped), count %d", len(flat), Count(in))
	}
	if flat[0].Resource.Service != "a" || flat[3].Resource.Service != "b" {
		t.Error("service names not derived")
	}
	out := Group(flat)
	if len(out) != 2 || len(out[0].ScopeSpans) != 2 || len(out[0].ScopeSpans[0].Spans) != 2 || len(out[1].ScopeSpans[0].Spans) != 1 {
		t.Fatalf("regrouping lost structure: %v", out)
	}
	// CountByService agrees with Count (raw entries, as used for admission).
	if by := CountByService(in); by["a"] != 4 || by["b"] != 1 {
		t.Errorf("CountByService = %v", by)
	}
}

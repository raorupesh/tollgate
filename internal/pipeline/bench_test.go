package pipeline

import (
	"context"
	"sync/atomic"
	"testing"

	coltracepb "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	tracepb "go.opentelemetry.io/proto/otlp/trace/v1"
	"google.golang.org/protobuf/proto"

	"github.com/raorupesh/tollgate/internal/config"
	"github.com/raorupesh/tollgate/internal/spans"
	"github.com/raorupesh/tollgate/internal/telemetry"
	"github.com/raorupesh/tollgate/internal/testutil"
)

// benchRequest builds an encoded request of n spans with realistic
// attributes (a few strings, one email to redact every 10th span).
func benchRequest(n int) []byte {
	rs := testutil.Resource("checkout")
	for i := range n {
		attrs := []testutil.SpanOpt{testutil.WithAttrs(
			testutil.Str("http.request.method", "GET"),
			testutil.Str("http.route", "/api/v1/cart/{id}"),
			testutil.Str("url.full", "https://shop.example/api/v1/cart/12345?ref=home"),
			testutil.Str("user_agent.original", "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36"),
		)}
		if i%10 == 0 {
			attrs = append(attrs, testutil.WithAttrs(testutil.Str("note", "contact alice@example.com")))
		}
		id := uint64(i / 5) // 5 spans per trace
		rs.ScopeSpans[0].Spans = append(rs.ScopeSpans[0].Spans, testutil.Span(testutil.TraceID(id), uint64(i), "GET /cart", attrs...))
	}
	b, _ := proto.Marshal(&coltracepb.ExportTraceServiceRequest{ResourceSpans: []*tracepb.ResourceSpans{rs}})
	return b
}

// BenchmarkDecodeProcessEncode measures the full per-request CPU path:
// protobuf decode → redaction → flatten → regroup → protobuf encode.
func BenchmarkDecodeProcessEncode(b *testing.B) {
	data := benchRequest(500)
	r := newTestRedactor(b)
	b.SetBytes(int64(len(data)))
	b.ReportAllocs()
	for b.Loop() {
		req := &coltracepb.ExportTraceServiceRequest{}
		if err := proto.Unmarshal(data, req); err != nil {
			b.Fatal(err)
		}
		r.Process(req.ResourceSpans)
		out := &coltracepb.ExportTraceServiceRequest{ResourceSpans: spans.Group(spans.Flatten(req.ResourceSpans))}
		if _, err := proto.Marshal(out); err != nil {
			b.Fatal(err)
		}
	}
	b.ReportMetric(float64(b.N*500)/b.Elapsed().Seconds(), "spans/s")
}

// BenchmarkRedactString measures value scanning on a typical string.
func BenchmarkRedactString(b *testing.B) {
	r := newTestRedactor(b)
	s := "GET https://shop.example/api/v1/cart/12345?ref=home completed for user 42 in 13ms"
	b.ReportAllocs()
	for b.Loop() {
		_ = r.String(s)
	}
}

// BenchmarkTailSamplerAdd measures buffering cost per span.
func BenchmarkTailSamplerAdd(b *testing.B) {
	cfg := testSamplingConfig()
	cfg.MaxSpans = 1 << 30
	cfg.MaxTraces = 1 << 30
	s := NewTailSampler(cfg, func(context.Context, []spans.Span) error { return nil }, telemetry.NewMetrics())
	req := &coltracepb.ExportTraceServiceRequest{}
	_ = proto.Unmarshal(benchRequest(500), req)
	in := spans.Flatten(req.ResourceSpans)
	b.ReportAllocs()
	for b.Loop() {
		_ = s.Add(context.Background(), in)
		_ = s.Flush(context.Background())
		// Forget decisions so the next iteration buffers again instead of
		// taking the (much cheaper) late-span cache-hit path.
		b.StopTimer()
		for _, sh := range s.shards {
			sh.cache = newDecisionCache(sh.cfg.DecisionCacheSize, sh.cfg.DecisionCacheTTL)
		}
		b.StartTimer()
	}
	b.ReportMetric(float64(b.N*len(in))/b.Elapsed().Seconds(), "spans/s")
}

// BenchmarkTailSamplerAddParallel measures the sampler under concurrent
// workers. Run with -cpu=1,2,4,8; compare shards=1 with the default.
func BenchmarkTailSamplerAddParallel(b *testing.B) {
	for _, shards := range []int{1, 0} {
		name := "shards=auto"
		if shards == 1 {
			name = "shards=1"
		}
		b.Run(name, func(b *testing.B) {
			cfg := config.Default().Sampling
			cfg.Shards = shards
			s := NewTailSampler(cfg, func(context.Context, []spans.Span) error { return nil }, telemetry.NewMetrics())
			var ctr atomic.Uint64
			b.ReportAllocs()
			b.RunParallel(func(pb *testing.PB) {
				for pb.Next() {
					id := testutil.TraceID(ctr.Add(1))
					rs := testutil.Resource("svc", testutil.Span(id, 0, "root", testutil.WithKind(tracepb.Span_SPAN_KIND_SERVER)))
					_ = s.Add(context.Background(), spans.Flatten([]*tracepb.ResourceSpans{rs}))
				}
			})
			b.ReportMetric(float64(b.N)/b.Elapsed().Seconds(), "spans/s")
		})
	}
}

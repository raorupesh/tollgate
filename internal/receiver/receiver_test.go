package receiver

import (
	"bytes"
	"compress/gzip"
	"context"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	coltracepb "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	tracepb "go.opentelemetry.io/proto/otlp/trace/v1"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	spb "google.golang.org/genproto/googleapis/rpc/status"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/raorupesh/tollgate/internal/auth"
	"github.com/raorupesh/tollgate/internal/config"
	"github.com/raorupesh/tollgate/internal/otlpjson"
	"github.com/raorupesh/tollgate/internal/pipeline"
	"github.com/raorupesh/tollgate/internal/telemetry"
	tu "github.com/raorupesh/tollgate/internal/testutil"
)

const token = "s3cret-token"

type fixture struct {
	queue *pipeline.Queue
	ad    *Admitter
	http  *HTTPReceiver
}

func newFixture(t *testing.T, queueSize, maxBytes int, rl config.RateLimitConfig) *fixture {
	t.Helper()
	t.Setenv("TG_TEST_TOKEN", token)
	a, err := auth.New(config.AuthConfig{Enabled: true, Tokens: []config.TokenConfig{{Tenant: "team-a", TokenEnv: "TG_TEST_TOKEN"}}})
	if err != nil {
		t.Fatal(err)
	}
	m := telemetry.NewMetrics()
	q := pipeline.NewQueue(queueSize, 1_000_000, m)
	ad := NewAdmitter(a, pipeline.NewRateLimiter(rl), q, m, 3*time.Second)
	cfg := config.Default().Receivers.HTTP
	cfg.Endpoint = "127.0.0.1:0"
	h, err := NewHTTP(cfg, int64(maxBytes), ad, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = h.ln.Close() })
	return &fixture{queue: q, ad: ad, http: h}
}

func body(t *testing.T, n int) []byte {
	t.Helper()
	rs := tu.Resource("svc")
	for i := range n {
		rs.ScopeSpans[0].Spans = append(rs.ScopeSpans[0].Spans, tu.Span(tu.TraceID(uint64(i)), uint64(i), "op"))
	}
	b, err := proto.Marshal(&coltracepb.ExportTraceServiceRequest{ResourceSpans: []*tracepb.ResourceSpans{rs}})
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func gz(b []byte) []byte {
	var buf bytes.Buffer
	w := gzip.NewWriter(&buf)
	_, _ = w.Write(b)
	_ = w.Close()
	return buf.Bytes()
}

func (f *fixture) post(method, ct, enc, authz string, b []byte) *httptest.ResponseRecorder {
	req := httptest.NewRequest(method, TracesPath, bytes.NewReader(b))
	if ct != "" {
		req.Header.Set("Content-Type", ct)
	}
	if enc != "" {
		req.Header.Set("Content-Encoding", enc)
	}
	if authz != "" {
		req.Header.Set("Authorization", authz)
	}
	rec := httptest.NewRecorder()
	f.http.Handler().ServeHTTP(rec, req)
	return rec
}

var noLimit = config.RateLimitConfig{Enabled: false, Key: "tenant"}

func TestHTTPAcceptsProtoJSONAndGzip(t *testing.T) {
	f := newFixture(t, 10, 1<<20, noLimit)
	pb := body(t, 3)
	req := &coltracepb.ExportTraceServiceRequest{}
	_ = proto.Unmarshal(pb, req)
	js, _ := otlpjson.Marshal(req)

	for name, tc := range map[string]struct {
		ct, enc string
		b       []byte
	}{
		"proto":      {ctProto, "", pb},
		"json":       {ctJSON + "; charset=utf-8", "", js},
		"proto+gzip": {ctProto, "gzip", gz(pb)},
		"json+gzip":  {ctJSON, "GZIP", gz(js)},
	} {
		rec := f.post(http.MethodPost, tc.ct, tc.enc, "Bearer "+token, tc.b)
		if rec.Code != http.StatusOK {
			t.Errorf("%s: status %d body %q", name, rec.Code, rec.Body.String())
			continue
		}
		wantCT := ctProto
		if strings.HasPrefix(tc.ct, ctJSON) {
			wantCT = ctJSON
		}
		if got := rec.Header().Get("Content-Type"); got != wantCT {
			t.Errorf("%s: response Content-Type %q, want %q", name, got, wantCT)
		}
		r, ok := f.queue.Get()
		if !ok || r.SpanCount != 3 || r.Tenant != "team-a" {
			t.Errorf("%s: queued request = %+v", name, r)
		}
	}
}

func TestHTTPRejections(t *testing.T) {
	f := newFixture(t, 10, 2048, noLimit)
	big := body(t, 200)
	bomb := gz(bytes.Repeat([]byte{0}, 10<<20)) // 10 MiB of zeros, tiny compressed
	cases := []struct {
		name               string
		method, ct, enc, a string
		b                  []byte
		code               int
	}{
		{"no token", http.MethodPost, ctProto, "", "", body(t, 1), http.StatusUnauthorized},
		{"wrong token", http.MethodPost, ctProto, "", "Bearer nope", body(t, 1), http.StatusUnauthorized},
		{"GET", http.MethodGet, ctProto, "", "Bearer " + token, nil, http.StatusMethodNotAllowed},
		{"bad content type", http.MethodPost, "text/plain", "", "Bearer " + token, body(t, 1), http.StatusUnsupportedMediaType},
		{"bad encoding", http.MethodPost, ctProto, "br", "Bearer " + token, body(t, 1), http.StatusUnsupportedMediaType},
		{"garbage proto", http.MethodPost, ctProto, "", "Bearer " + token, []byte{0xff, 0xff, 0xff}, http.StatusBadRequest},
		{"garbage gzip", http.MethodPost, ctProto, "gzip", "Bearer " + token, []byte("not gzip"), http.StatusBadRequest},
		{"too large", http.MethodPost, ctProto, "", "Bearer " + token, big, http.StatusRequestEntityTooLarge},
		{"zip bomb", http.MethodPost, ctProto, "gzip", "Bearer " + token, bomb, http.StatusRequestEntityTooLarge},
	}
	for _, c := range cases {
		rec := f.post(c.method, c.ct, c.enc, c.a, c.b)
		if rec.Code != c.code {
			t.Errorf("%s: status %d, want %d (%q)", c.name, rec.Code, c.code, rec.Body.String())
		}
	}
	if f.queue.Spans() != 0 {
		t.Error("rejected requests must not be enqueued")
	}
	rec := f.post(http.MethodPost, ctProto, "", "", body(t, 1))
	if rec.Header().Get("WWW-Authenticate") == "" {
		t.Error("401 must carry WWW-Authenticate")
	}
}

func TestHTTPQueueFullReturns429WithRetryAfter(t *testing.T) {
	f := newFixture(t, 1, 1<<20, noLimit)
	if rec := f.post(http.MethodPost, ctProto, "", "Bearer "+token, body(t, 1)); rec.Code != 200 {
		t.Fatal(rec.Code)
	}
	rec := f.post(http.MethodPost, ctProto, "", "Bearer "+token, body(t, 1))
	if rec.Code != http.StatusTooManyRequests || rec.Header().Get("Retry-After") != "3" {
		t.Fatalf("status %d Retry-After %q", rec.Code, rec.Header().Get("Retry-After"))
	}
	st := &spb.Status{}
	if err := proto.Unmarshal(rec.Body.Bytes(), st); err != nil || st.Code != int32(codes.ResourceExhausted) {
		t.Fatalf("error body should be a google.rpc.Status: %v %v", st, err)
	}
}

func TestHTTPRateLimitReturns429(t *testing.T) {
	f := newFixture(t, 100, 1<<20, config.RateLimitConfig{Enabled: true, Key: "tenant", SpansPerSecond: 1, Burst: 5, MaxKeys: 10})
	if rec := f.post(http.MethodPost, ctProto, "", "Bearer "+token, body(t, 5)); rec.Code != 200 {
		t.Fatal(rec.Code)
	}
	rec := f.post(http.MethodPost, ctProto, "", "Bearer "+token, body(t, 5))
	if rec.Code != http.StatusTooManyRequests {
		t.Fatalf("status %d", rec.Code)
	}
	if ra := rec.Header().Get("Retry-After"); ra == "" || ra == "0" {
		t.Fatalf("Retry-After = %q", ra)
	}
}

func TestHTTPDrainingReturns503(t *testing.T) {
	f := newFixture(t, 10, 1<<20, noLimit)
	f.ad.StartDraining()
	rec := f.post(http.MethodPost, ctProto, "", "Bearer "+token, body(t, 1))
	if rec.Code != http.StatusServiceUnavailable || rec.Header().Get("Retry-After") == "" {
		t.Fatalf("status %d Retry-After %q", rec.Code, rec.Header().Get("Retry-After"))
	}
}

func startGRPC(t *testing.T, f *fixture) coltracepb.TraceServiceClient {
	t.Helper()
	cfg := config.Default().Receivers.GRPC
	cfg.Endpoint = "127.0.0.1:0"
	g, err := NewGRPC(cfg, 1<<20, f.ad, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatal(err)
	}
	g.Start()
	t.Cleanup(func() { g.Shutdown(context.Background()) })
	conn, err := grpc.NewClient(g.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return coltracepb.NewTraceServiceClient(conn)
}

func grpcReq(t *testing.T, n int) *coltracepb.ExportTraceServiceRequest {
	r := &coltracepb.ExportTraceServiceRequest{}
	_ = proto.Unmarshal(body(t, n), r)
	return r
}

func TestGRPCAuthAndAccept(t *testing.T) {
	f := newFixture(t, 1, 1<<20, noLimit)
	c := startGRPC(t, f)
	ctx := context.Background()

	_, err := c.Export(ctx, grpcReq(t, 1))
	if status.Code(err) != codes.Unauthenticated {
		t.Fatalf("no token: %v", err)
	}
	authed := metadata.AppendToOutgoingContext(ctx, "authorization", "Bearer "+token)
	if _, err := c.Export(authed, grpcReq(t, 2), grpc.UseCompressor("gzip")); err != nil {
		t.Fatalf("authed export: %v", err)
	}
	if r, _ := f.queue.Get(); r.SpanCount != 2 || r.Tenant != "team-a" {
		t.Fatalf("queued = %+v", r)
	}

	// Fill the queue, then expect RESOURCE_EXHAUSTED with RetryInfo.
	_, _ = c.Export(authed, grpcReq(t, 1))
	_, err = c.Export(authed, grpcReq(t, 1))
	st := status.Convert(err)
	if st.Code() != codes.ResourceExhausted {
		t.Fatalf("queue full: %v", err)
	}
	var ri *errdetails.RetryInfo
	for _, d := range st.Details() {
		if x, ok := d.(*errdetails.RetryInfo); ok {
			ri = x
		}
	}
	if ri == nil || ri.RetryDelay.AsDuration() != 3*time.Second {
		t.Fatalf("RetryInfo missing or wrong: %v", st.Details())
	}
}

func TestGRPCMessageTooLarge(t *testing.T) {
	f := newFixture(t, 10, 1<<20, noLimit)
	c := startGRPC(t, f)
	ctx := metadata.AppendToOutgoingContext(context.Background(), "authorization", "Bearer "+token)
	_, err := c.Export(ctx, grpcReq(t, 20000))
	if status.Code(err) != codes.ResourceExhausted {
		t.Fatalf("oversized message: %v", err)
	}
}

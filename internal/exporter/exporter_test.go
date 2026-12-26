package exporter

import (
	"compress/gzip"
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/prometheus/client_golang/prometheus/testutil"
	coltracepb "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	tracepb "go.opentelemetry.io/proto/otlp/trace/v1"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"

	"github.com/raorupesh/tollgate/internal/config"
	"github.com/raorupesh/tollgate/internal/otlpjson"
	"github.com/raorupesh/tollgate/internal/telemetry"
	tu "github.com/raorupesh/tollgate/internal/testutil"
)

func logger() *slog.Logger { return slog.New(slog.NewTextHandler(io.Discard, nil)) }

func sampleReq(n int) *coltracepb.ExportTraceServiceRequest {
	rs := tu.Resource("svc")
	for i := range n {
		rs.ScopeSpans[0].Spans = append(rs.ScopeSpans[0].Spans, tu.Span(tu.TraceID(uint64(i)), uint64(i), "op"))
	}
	return &coltracepb.ExportTraceServiceRequest{ResourceSpans: []*tracepb.ResourceSpans{rs}}
}

func exporterConfig(endpoint string) config.ExporterConfig {
	// Start from production defaults, then speed retries up for tests.
	cfg, err := config.Parse([]byte("exporters:\n  - name: test\n    endpoint: " + endpoint + "\n"))
	if err != nil {
		panic(err)
	}
	e := cfg.Exporters[0]
	e.Retry.InitialInterval = 5 * time.Millisecond
	e.Retry.MaxInterval = 20 * time.Millisecond
	e.Retry.MaxElapsedTime = 2 * time.Second
	e.Workers = 1
	return e
}

// backend is a fake OTLP/HTTP server whose behaviour tests can switch.
type backend struct {
	mu       sync.Mutex
	status   int
	retryHdr string
	calls    atomic.Int32
	received []*coltracepb.ExportTraceServiceRequest
	srv      *httptest.Server
}

func newBackend(t *testing.T) *backend {
	b := &backend{status: http.StatusOK}
	b.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b.calls.Add(1)
		var body io.Reader = r.Body
		if r.Header.Get("Content-Encoding") == "gzip" {
			zr, err := gzip.NewReader(r.Body)
			if err != nil {
				http.Error(w, "bad gzip", http.StatusBadRequest)
				return
			}
			body = zr
		}
		data, _ := io.ReadAll(body)
		req := &coltracepb.ExportTraceServiceRequest{}
		var err error
		if r.Header.Get("Content-Type") == "application/json" {
			err = otlpjson.Unmarshal(data, req)
		} else {
			err = proto.Unmarshal(data, req)
		}
		if err != nil {
			http.Error(w, "bad body", http.StatusBadRequest)
			return
		}
		b.mu.Lock()
		st, hdr := b.status, b.retryHdr
		if st == http.StatusOK {
			b.received = append(b.received, req)
		}
		b.mu.Unlock()
		if hdr != "" {
			w.Header().Set("Retry-After", hdr)
		}
		w.WriteHeader(st)
	}))
	t.Cleanup(b.srv.Close)
	return b
}

func (b *backend) set(status int, retryAfter string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.status, b.retryHdr = status, retryAfter
}

func (b *backend) spans() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	n := 0
	for _, r := range b.received {
		for _, rs := range r.ResourceSpans {
			for _, ss := range rs.ScopeSpans {
				n += len(ss.Spans)
			}
		}
	}
	return n
}

func eventually(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", what)
}

func TestHTTPExportSuccessProtoAndJSON(t *testing.T) {
	for _, enc := range []string{"proto", "json"} {
		t.Run(enc, func(t *testing.T) {
			b := newBackend(t)
			cfg := exporterConfig(b.srv.URL + "/v1/traces")
			cfg.Encoding = enc
			m := telemetry.NewMetrics()
			e, err := New(cfg, "test", m, logger())
			if err != nil {
				t.Fatal(err)
			}
			e.Start(context.Background())
			e.Submit(context.Background(), sampleReq(5), 5)
			if err := e.Shutdown(); err != nil {
				t.Fatal(err)
			}
			if b.spans() != 5 {
				t.Fatalf("backend got %d spans", b.spans())
			}
			if got := testutil.ToFloat64(m.ExportedSpans.WithLabelValues("test")); got != 5 {
				t.Errorf("exported metric = %v", got)
			}
		})
	}
}

func TestHTTPRetryOn503ThenSuccess(t *testing.T) {
	b := newBackend(t)
	b.set(http.StatusServiceUnavailable, "")
	m := telemetry.NewMetrics()
	e, _ := New(exporterConfig(b.srv.URL+"/v1/traces"), "test", m, logger())
	e.Start(context.Background())
	e.Submit(context.Background(), sampleReq(3), 3)
	eventually(t, "a few failed attempts", func() bool { return b.calls.Load() >= 3 })
	b.set(http.StatusOK, "")
	eventually(t, "delivery after recovery", func() bool { return b.spans() == 3 })
	_ = e.Shutdown()
	if testutil.ToFloat64(m.ExportRetries.WithLabelValues("test")) < 2 {
		t.Error("expected retries to be counted")
	}
}

func TestHTTPNonRetryableIsNotRetried(t *testing.T) {
	b := newBackend(t)
	b.set(http.StatusBadRequest, "")
	m := telemetry.NewMetrics()
	e, _ := New(exporterConfig(b.srv.URL+"/v1/traces"), "test", m, logger())
	e.Start(context.Background())
	e.Submit(context.Background(), sampleReq(2), 2)
	_ = e.Shutdown()
	if c := b.calls.Load(); c != 1 {
		t.Fatalf("400 must not be retried, got %d calls", c)
	}
	if got := testutil.ToFloat64(m.ExportFailed.WithLabelValues("test", "http_4xx")); got != 2 {
		t.Errorf("failed metric = %v", got)
	}
}

func TestRetryAfterIsHonoured(t *testing.T) {
	b := newBackend(t)
	b.set(http.StatusTooManyRequests, "1")
	e, _ := New(exporterConfig(b.srv.URL+"/v1/traces"), "test", telemetry.NewMetrics(), logger())
	e.Start(context.Background())
	start := time.Now()
	e.Submit(context.Background(), sampleReq(1), 1)
	eventually(t, "first attempt", func() bool { return b.calls.Load() >= 1 })
	b.set(http.StatusOK, "")
	eventually(t, "delivery", func() bool { return b.spans() == 1 })
	_ = e.Shutdown()
	if d := time.Since(start); d < 900*time.Millisecond {
		t.Fatalf("retried after %v, server asked for 1s", d)
	}
}

func TestRetryExhaustionDrops(t *testing.T) {
	b := newBackend(t)
	b.set(http.StatusServiceUnavailable, "")
	cfg := exporterConfig(b.srv.URL + "/v1/traces")
	cfg.Retry.MaxElapsedTime = 100 * time.Millisecond
	m := telemetry.NewMetrics()
	e, _ := New(cfg, "test", m, logger())
	e.Start(context.Background())
	e.Submit(context.Background(), sampleReq(4), 4)
	_ = e.Shutdown()
	if got := testutil.ToFloat64(m.ExportFailed.WithLabelValues("test", "retry_exhausted")); got != 4 {
		t.Fatalf("retry_exhausted = %v", got)
	}
}

func TestDiskQueueSpillAndReplay(t *testing.T) {
	b := newBackend(t)
	b.set(http.StatusServiceUnavailable, "")
	cfg := exporterConfig(b.srv.URL + "/v1/traces")
	cfg.Retry.MaxElapsedTime = 50 * time.Millisecond
	cfg.DiskQueue = config.DiskQueueConfig{Enabled: true, Dir: t.TempDir(), MaxBytes: 1 << 20, ReplayInterval: 20 * time.Millisecond}
	m := telemetry.NewMetrics()
	e, err := New(cfg, "test", m, logger())
	if err != nil {
		t.Fatal(err)
	}
	e.Start(context.Background())
	for range 5 {
		e.Submit(context.Background(), sampleReq(10), 10)
	}
	eventually(t, "spill to disk", func() bool { return e.disk.Len() == 5 })
	if e.Healthy() {
		t.Fatal("exporter should be unhealthy during the outage")
	}
	b.set(http.StatusOK, "")
	eventually(t, "replay after recovery", func() bool { return b.spans() == 50 && e.disk.Len() == 0 })
	if !e.Healthy() {
		t.Error("exporter should be healthy after replay")
	}
	_ = e.Shutdown()
	if got := testutil.ToFloat64(m.DiskQueueReplay.WithLabelValues("test")); got != 5 {
		t.Errorf("replayed = %v", got)
	}
}

func TestDiskQueueSurvivesRestart(t *testing.T) {
	dir := t.TempDir()
	b := newBackend(t)
	b.set(http.StatusServiceUnavailable, "")
	cfg := exporterConfig(b.srv.URL + "/v1/traces")
	cfg.Retry.MaxElapsedTime = 20 * time.Millisecond
	cfg.DiskQueue = config.DiskQueueConfig{Enabled: true, Dir: dir, MaxBytes: 1 << 20, ReplayInterval: 20 * time.Millisecond}
	e1, _ := New(cfg, "test", telemetry.NewMetrics(), logger())
	e1.Start(context.Background())
	e1.Submit(context.Background(), sampleReq(7), 7)
	eventually(t, "spill", func() bool { return e1.disk.Len() == 1 })
	_ = e1.Shutdown()

	b.set(http.StatusOK, "")
	e2, _ := New(cfg, "test", telemetry.NewMetrics(), logger())
	e2.Start(context.Background())
	eventually(t, "replay after restart", func() bool { return b.spans() == 7 })
	_ = e2.Shutdown()
}

func TestShutdownDeadlineSpillsInFlight(t *testing.T) {
	b := newBackend(t)
	b.set(http.StatusServiceUnavailable, "")
	cfg := exporterConfig(b.srv.URL + "/v1/traces")
	cfg.Retry.MaxElapsedTime = time.Hour // would retry forever
	cfg.DiskQueue = config.DiskQueueConfig{Enabled: true, Dir: t.TempDir(), MaxBytes: 1 << 20, ReplayInterval: time.Hour}
	e, _ := New(cfg, "test", telemetry.NewMetrics(), logger())
	ctx, cancel := context.WithCancel(context.Background())
	e.Start(ctx)
	e.Submit(context.Background(), sampleReq(3), 3)
	eventually(t, "attempt", func() bool { return b.calls.Load() >= 1 })
	cancel() // shutdown deadline
	_ = e.Shutdown()
	if e.disk.Len() != 1 {
		t.Fatalf("in-flight batch should be spilled at the deadline, disk has %d", e.disk.Len())
	}
}

func TestDiskQueueFullDrops(t *testing.T) {
	q, err := OpenDiskQueue(t.TempDir(), 100)
	if err != nil {
		t.Fatal(err)
	}
	if err := q.Put(make([]byte, 60)); err != nil {
		t.Fatal(err)
	}
	if err := q.Put(make([]byte, 60)); !errors.Is(err, ErrDiskQueueFull) {
		t.Fatalf("got %v, want ErrDiskQueueFull", err)
	}
}

func TestDiskQueueOrderPermissionsAndTornWrites(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "q")
	q, err := OpenDiskQueue(dir, 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	for _, s := range []string{"a", "b", "c"} {
		if err := q.Put([]byte(s)); err != nil {
			t.Fatal(err)
		}
	}
	// Simulate a crash mid-write and an unrelated file.
	_ = os.WriteFile(filepath.Join(dir, "batch-123.tmp"), []byte("torn"), 0o600)
	_ = os.WriteFile(filepath.Join(dir, "README"), []byte("x"), 0o600)

	q2, err := OpenDiskQueue(dir, 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(dir, "batch-123.tmp")); !os.IsNotExist(err) {
		t.Error("torn temp file should be removed on open")
	}
	var got []string
	for {
		name, data, ok, err := q2.Peek()
		if err != nil {
			t.Fatal(err)
		}
		if !ok {
			break
		}
		got = append(got, string(data))
		_ = q2.Remove(name)
	}
	if len(got) != 3 || got[0] != "a" || got[2] != "c" {
		t.Fatalf("order = %v", got)
	}
	if err := q2.Put([]byte("d")); err != nil {
		t.Fatal(err)
	}
	if q2.Bytes() != 1 {
		t.Errorf("bytes = %d", q2.Bytes())
	}
}

func TestParseRetryAfter(t *testing.T) {
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	for in, want := range map[string]time.Duration{
		"":                              0,
		"3":                             3 * time.Second,
		"-1":                            0,
		"junk":                          0,
		"99999":                         maxServerRetryAfter,
		"Thu, 01 Jan 2026 00:00:10 GMT": 10 * time.Second,
		"Wed, 31 Dec 2025 00:00:00 GMT": 0,
	} {
		if got := parseRetryAfter(in, now); got != want {
			t.Errorf("parseRetryAfter(%q) = %v, want %v", in, got, want)
		}
	}
}

func TestClassifyGRPC(t *testing.T) {
	withInfo, _ := status.New(codes.ResourceExhausted, "slow down").WithDetails(&errdetails.RetryInfo{RetryDelay: durationpb.New(2 * time.Second)})
	cases := []struct {
		err   error
		retry bool
		after time.Duration
	}{
		{status.Error(codes.Unavailable, ""), true, 0},
		{status.Error(codes.DeadlineExceeded, ""), true, 0},
		{status.Error(codes.ResourceExhausted, ""), false, 0},
		{withInfo.Err(), true, 2 * time.Second},
		{status.Error(codes.InvalidArgument, ""), false, 0},
		{status.Error(codes.Unauthenticated, ""), false, 0},
		{status.Error(codes.DataLoss, ""), true, 0},
	}
	for _, c := range cases {
		retry, after, _ := classify(classifyGRPC(c.err))
		if retry != c.retry || after != c.after {
			t.Errorf("%v: retry=%v after=%v, want %v %v", c.err, retry, after, c.retry, c.after)
		}
	}
}

func TestBackoffGrowsAndCaps(t *testing.T) {
	b := newBackoff(config.RetryConfig{InitialInterval: 100 * time.Millisecond, MaxInterval: time.Second, Multiplier: 2})
	want := []time.Duration{100, 200, 400, 800, 1000, 1000}
	for i, w := range want {
		if got := b.next(0); got != w*time.Millisecond {
			t.Errorf("attempt %d: %v, want %v", i, got, w*time.Millisecond)
		}
	}
	if got := b.next(3 * time.Second); got != 3*time.Second {
		t.Errorf("server delay should win, got %v", got)
	}
}

func TestMissingHeaderEnvFails(t *testing.T) {
	cfg := exporterConfig("http://127.0.0.1:1/v1/traces")
	cfg.HeadersFromEnv = map[string]string{"Authorization": "TOLLGATE_TEST_UNSET"}
	if _, err := New(cfg, "test", telemetry.NewMetrics(), logger()); err == nil {
		t.Fatal("expected error for unset header env var")
	}
}

func TestRedirectsAreNotFollowed(t *testing.T) {
	var hit atomic.Bool
	target := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { hit.Store(true) }))
	defer target.Close()
	redir := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, target.URL, http.StatusTemporaryRedirect)
	}))
	defer redir.Close()
	s, err := newHTTPSender(exporterConfig(redir.URL+"/v1/traces"), "t")
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Send(context.Background(), sampleReq(1)); err == nil {
		t.Fatal("a redirect should be reported as a failure")
	}
	if hit.Load() {
		t.Fatal("redirect was followed")
	}
}

func TestTruncateForLogKeepsValidUTF8(t *testing.T) {
	in := []byte(strings.Repeat("x", 255) + "€€\nline2")
	got := truncateForLog(in)
	if !utf8.ValidString(got) || strings.ContainsAny(got, "\r\n") {
		t.Fatalf("invalid log string %q", got)
	}
	if !strings.HasSuffix(got, "…") || len(got) > 256+len("…") {
		t.Errorf("not truncated as expected: len %d", len(got))
	}
}

// With queue_full_policy "drop", a dead backend cannot slow the others;
// with "block" (the default) it applies backpressure instead.
func TestQueueFullPolicyIsolatesExporters(t *testing.T) {
	run := func(t *testing.T, policy string) (healthy int, dropped float64) {
		dead, ok := newBackend(t), newBackend(t)
		dead.set(http.StatusServiceUnavailable, "")
		cd := exporterConfig(dead.srv.URL + "/v1/traces")
		cd.Name, cd.QueueSize, cd.QueueFullPolicy = "dead", 1, policy
		cd.Retry.MaxElapsedTime = time.Minute
		co := exporterConfig(ok.srv.URL + "/v1/traces")
		co.Name = "healthy"
		m := telemetry.NewMetrics()
		ed, err := New(cd, "t", m, logger())
		if err != nil {
			t.Fatal(err)
		}
		eo, err := New(co, "t", m, logger())
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithCancel(context.Background())
		ed.Start(ctx)
		eo.Start(ctx)
		fan := Fanout([]*Exporter{ed, eo})
		done := make(chan struct{})
		go func() {
			defer close(done)
			for range 10 {
				fan(ctx, sampleReq(1), 1)
			}
		}()
		if policy == "drop" {
			eventually(t, "healthy backend to receive every batch", func() bool { return ok.spans() == 10 })
		} else {
			time.Sleep(500 * time.Millisecond)
		}
		healthy = ok.spans()
		dropped = testutil.ToFloat64(m.ExportFailed.WithLabelValues("dead", "queue_full"))
		cancel()
		<-done
		_ = ed.Shutdown()
		_ = eo.Shutdown()
		return healthy, dropped
	}
	t.Run("drop", func(t *testing.T) {
		healthy, dropped := run(t, "drop")
		if healthy != 10 {
			t.Errorf("healthy backend received %d/10 batches", healthy)
		}
		if dropped < 1 {
			t.Error("batches the dead exporter could not queue must be counted as queue_full")
		}
	})
	t.Run("block", func(t *testing.T) {
		healthy, dropped := run(t, "block")
		if healthy >= 10 {
			t.Error("with block, a dead backend is expected to apply backpressure")
		}
		if dropped != 0 {
			t.Errorf("block must never drop, dropped %v", dropped)
		}
	})
}

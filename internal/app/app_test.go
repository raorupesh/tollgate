package app

import (
	"bytes"
	"compress/gzip"
	"context"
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

	coltracepb "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	tracepb "go.opentelemetry.io/proto/otlp/trace/v1"
	"go.uber.org/goleak"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/proto"

	"github.com/raorupesh/tollgate/internal/config"
	tu "github.com/raorupesh/tollgate/internal/testutil"
)

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m,
		// net/http keeps idle client connections alive in the background.
		goleak.IgnoreTopFunction("net/http.(*persistConn).readLoop"),
		goleak.IgnoreTopFunction("net/http.(*persistConn).writeLoop"),
		goleak.IgnoreTopFunction("internal/poll.runtime_pollWait"),
	)
}

const token = "e2e-token"

// fakeBackend records spans and can simulate an outage.
type fakeBackend struct {
	mu    sync.Mutex
	down  bool
	spans []*tracepb.Span
	calls atomic.Int64
	srv   *httptest.Server
}

func newFakeBackend(t *testing.T) *fakeBackend {
	b := &fakeBackend{}
	b.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b.calls.Add(1)
		b.mu.Lock()
		down := b.down
		b.mu.Unlock()
		if down {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		var rd io.Reader = r.Body
		if r.Header.Get("Content-Encoding") == "gzip" {
			zr, err := gzip.NewReader(r.Body)
			if err != nil {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			rd = zr
		}
		data, _ := io.ReadAll(rd)
		req := &coltracepb.ExportTraceServiceRequest{}
		if err := proto.Unmarshal(data, req); err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		b.mu.Lock()
		for _, rs := range req.ResourceSpans {
			for _, ss := range rs.ScopeSpans {
				b.spans = append(b.spans, ss.Spans...)
			}
		}
		b.mu.Unlock()
		w.Header().Set("Content-Type", "application/x-protobuf")
	}))
	t.Cleanup(func() {
		b.srv.CloseClientConnections()
		b.srv.Close()
	})
	return b
}

func (b *fakeBackend) setDown(d bool) { b.mu.Lock(); b.down = d; b.mu.Unlock() }

func (b *fakeBackend) received() []*tracepb.Span {
	b.mu.Lock()
	defer b.mu.Unlock()
	return append([]*tracepb.Span(nil), b.spans...)
}

func baseConfig(t *testing.T, backendURL, extra string) *config.Config {
	t.Helper()
	t.Setenv("TG_E2E_TOKEN", token)
	y := `
auth:
  enabled: true
  tokens:
    - tenant: team-a
      token_env: TG_E2E_TOKEN
sampling:
  decision_wait: 200ms
  tick_interval: 50ms
  probability: 0
  latency: {enabled: false}
  floor: {enabled: false}
batch:
  max_wait: 50ms
log:
  level: error
shutdown_timeout: 10s
exporters:
  - name: backend
    endpoint: ` + backendURL + `/v1/traces
    retry:
      initial_interval: 10ms
      max_interval: 50ms
      max_elapsed_time: 500ms
` + extra
	cfg, err := config.Parse([]byte(y))
	if err != nil {
		t.Fatalf("config: %v", err)
	}
	cfg.Receivers.GRPC.Endpoint = "127.0.0.1:0"
	cfg.Receivers.HTTP.Endpoint = "127.0.0.1:0"
	cfg.Admin.Endpoint = "127.0.0.1:0"
	return cfg
}

func startApp(t *testing.T, cfg *config.Config, cfgPath string) *App {
	t.Helper()
	a, err := New(cfg, Options{Logger: slog.New(slog.NewTextHandler(io.Discard, nil)), ConfigPath: cfgPath, Version: "test"})
	if err != nil {
		t.Fatal(err)
	}
	a.Start()
	return a
}

func stopApp(t *testing.T, a *App) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	if err := a.Shutdown(ctx); err != nil {
		t.Fatalf("shutdown: %v", err)
	}
}

func payload(service string, first uint64, n int, errorEvery int) *coltracepb.ExportTraceServiceRequest {
	rs := tu.Resource(service)
	for i := range n {
		id := first + uint64(i)
		opts := []tu.SpanOpt{tu.WithAttrs(tu.Str("note", "contact alice@example.com"))}
		if errorEvery > 0 && i%errorEvery == 0 {
			opts = append(opts, tu.WithError())
		}
		rs.ScopeSpans[0].Spans = append(rs.ScopeSpans[0].Spans, tu.Span(tu.TraceID(id), id, "GET /x", opts...))
	}
	return &coltracepb.ExportTraceServiceRequest{ResourceSpans: []*tracepb.ResourceSpans{rs}}
}

func postHTTP(t *testing.T, a *App, req *coltracepb.ExportTraceServiceRequest) *http.Response {
	t.Helper()
	b, _ := proto.Marshal(req)
	var buf bytes.Buffer
	zw := gzip.NewWriter(&buf)
	_, _ = zw.Write(b)
	_ = zw.Close()
	hreq, _ := http.NewRequest(http.MethodPost, "http://"+a.HTTPAddr().String()+"/v1/traces", &buf)
	hreq.Header.Set("Content-Type", "application/x-protobuf")
	hreq.Header.Set("Content-Encoding", "gzip")
	hreq.Header.Set("Authorization", "Bearer "+token)
	resp, err := http.DefaultClient.Do(hreq)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	_ = resp.Body.Close()
	return resp
}

func waitFor(t *testing.T, what string, timeout time.Duration, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", what)
}

func httpGet(t *testing.T, url string) (int, string) {
	t.Helper()
	resp, err := http.Get(url) //nolint:gosec,noctx // test
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, string(b)
}

// Full path over both transports: auth → decode → redaction → tail
// sampling (errors only at p=0) → batching → OTLP/HTTP export.
func TestEndToEndBothTransports(t *testing.T) {
	be := newFakeBackend(t)
	a := startApp(t, baseConfig(t, be.srv.URL, ""), "")

	// HTTP: 20 traces, every 4th has an error → 5 kept.
	if resp := postHTTP(t, a, payload("web", 0, 20, 4)); resp.StatusCode != http.StatusOK {
		t.Fatalf("http status %d", resp.StatusCode)
	}
	// gRPC: 10 traces, every 5th has an error → 2 kept.
	conn, err := grpc.NewClient(a.GRPCAddr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	ctx := metadata.AppendToOutgoingContext(context.Background(), "authorization", "Bearer "+token)
	if _, err := coltracepb.NewTraceServiceClient(conn).Export(ctx, payload("api", 100, 10, 5), grpc.UseCompressor("gzip")); err != nil {
		t.Fatalf("grpc export: %v", err)
	}
	_ = conn.Close()

	waitFor(t, "7 error spans at the backend", 5*time.Second, func() bool { return len(be.received()) == 7 })
	time.Sleep(300 * time.Millisecond) // nothing else should arrive
	got := be.received()
	if len(got) != 7 {
		t.Fatalf("backend received %d spans, want 7", len(got))
	}
	for _, s := range got {
		if s.Status.GetCode() != tracepb.Status_STATUS_CODE_ERROR {
			t.Error("non-error trace leaked through p=0 sampling")
		}
		if strings.Contains(s.String(), "alice@example.com") {
			t.Fatal("PII reached the backend")
		}
	}

	admin := "http://" + a.AdminAddr().String()
	if code, _ := httpGet(t, admin+"/healthz"); code != 200 {
		t.Errorf("/healthz = %d", code)
	}
	if code, _ := httpGet(t, admin+"/readyz"); code != 200 {
		t.Errorf("/readyz = %d", code)
	}
	_, metrics := httpGet(t, admin+"/metrics")
	for _, m := range []string{
		`tollgate_receiver_spans_accepted_total{transport="http"} 20`,
		`tollgate_receiver_spans_accepted_total{transport="grpc"} 10`,
		`tollgate_exporter_spans_exported_total{exporter="backend"} 7`,
		`tollgate_sampler_traces_total{decision="keep",reason="error"} 7`,
		`tollgate_redactions_total{action="mask",rule="value:email"} 30`,
	} {
		if !strings.Contains(metrics, m) {
			t.Errorf("metrics missing %q", m)
		}
	}
	if code, _ := httpGet(t, admin+"/debug/pprof/"); code != 404 {
		t.Errorf("pprof must be off by default, got %d", code)
	}
	stopApp(t, a)
}

// Weekend 2 "done when": with the backend down, Tollgate rejects with
// Retry-After (memory bounded), and recovers on its own.
func TestBackendOutageBackpressureAndRecovery(t *testing.T) {
	be := newFakeBackend(t)
	be.setDown(true)
	cfg := baseConfig(t, be.srv.URL, `
pipeline:
  queue_size: 4
  queue_max_spans: 400
  workers: 1
  retry_after: 1s
`)
	cfg.Sampling.Enabled = false
	cfg.Exporters[0].QueueSize = 1
	cfg.Exporters[0].Workers = 1
	retryForever := time.Hour
	cfg.Exporters[0].Retry.MaxElapsedTime = retryForever
	a := startApp(t, cfg, "")

	// Keep sending until the pipeline's bounded buffers fill. A fixed
	// request count made this timing-dependent: on a fast machine all
	// requests could finish before the batcher had flushed enough to block.
	rejected := false
	deadline := time.Now().Add(15 * time.Second)
	for i := 0; time.Now().Before(deadline); i++ {
		resp := postHTTP(t, a, payload("web", uint64(i*100), 50, 0))
		if resp.StatusCode == http.StatusTooManyRequests {
			if resp.Header.Get("Retry-After") != "1" {
				t.Fatalf("429 without Retry-After")
			}
			rejected = true
			break
		}
		if q := a.queue.Spans(); q > int64(cfg.Pipeline.QueueMaxSpans) {
			t.Fatalf("queue grew past its bound: %d", q)
		}
	}
	if !rejected {
		t.Fatal("gateway never pushed back while the backend was down")
	}
	_, readiness := httpGet(t, "http://"+a.AdminAddr().String()+"/readyz")
	if !strings.Contains(readiness, "not ready") {
		t.Errorf("readyz should report the full queue, got %q", readiness)
	}

	be.setDown(false)
	waitFor(t, "recovery", 10*time.Second, func() bool {
		return postHTTP(t, a, payload("web", 1_000_000, 1, 0)).StatusCode == http.StatusOK
	})
	stopApp(t, a)
	if len(be.received()) == 0 {
		t.Fatal("nothing delivered after recovery")
	}
}

// Weekend 2 alternative: with a disk queue, an outage is absorbed on disk
// (no rejections) and replayed when the backend comes back.
func TestBackendOutageDiskQueue(t *testing.T) {
	be := newFakeBackend(t)
	be.setDown(true)
	cfg := baseConfig(t, be.srv.URL, "")
	cfg.Sampling.Enabled = false
	cfg.Exporters[0].Retry.MaxElapsedTime = 50 * time.Millisecond
	cfg.Exporters[0].DiskQueue = config.DiskQueueConfig{Enabled: true, Dir: t.TempDir(), MaxBytes: 64 << 20, ReplayInterval: 50 * time.Millisecond}
	a := startApp(t, cfg, "")

	const requests, per = 30, 20
	for i := range requests {
		if resp := postHTTP(t, a, payload("web", uint64(i*per), per, 0)); resp.StatusCode != http.StatusOK {
			t.Fatalf("request %d rejected (%d) although a disk queue is configured", i, resp.StatusCode)
		}
	}
	waitFor(t, "batches on disk", 5*time.Second, func() bool { return a.exporters[0].Healthy() == false })
	be.setDown(false)
	waitFor(t, "all spans replayed", 15*time.Second, func() bool { return len(be.received()) == requests*per })
	stopApp(t, a)
}

// Graceful shutdown drains everything that was accepted.
func TestGracefulShutdownDrains(t *testing.T) {
	be := newFakeBackend(t)
	cfg := baseConfig(t, be.srv.URL, "")
	cfg.Sampling.DecisionWait = time.Hour // only the shutdown flush can decide
	cfg.Sampling.Probability = 1
	a := startApp(t, cfg, "")
	for i := range 10 {
		if resp := postHTTP(t, a, payload("web", uint64(i*10), 10, 0)); resp.StatusCode != http.StatusOK {
			t.Fatal(resp.StatusCode)
		}
	}
	stopApp(t, a)
	if n := len(be.received()); n != 100 {
		t.Fatalf("backend received %d of 100 accepted spans after shutdown", n)
	}
}

// Hot reload changes the sampling rate without a restart.
func TestHotReloadSampling(t *testing.T) {
	be := newFakeBackend(t)
	dir := t.TempDir()
	path := filepath.Join(dir, "tollgate.yaml")
	t.Setenv("TG_E2E_TOKEN", token)
	write := func(p string) {
		y := `
receivers:
  grpc: {endpoint: "127.0.0.1:0"}
  http: {endpoint: "localhost:0"}
admin: {endpoint: "127.0.0.1:0"}
auth: {enabled: true, tokens: [{tenant: a, token_env: TG_E2E_TOKEN}]}
sampling: {decision_wait: 100ms, tick_interval: 20ms, probability: ` + p + `, latency: {enabled: false}, floor: {enabled: false}}
batch: {max_wait: 20ms}
log: {level: error}
exporters: [{name: backend, endpoint: "` + be.srv.URL + `/v1/traces"}]
`
		if err := os.WriteFile(path, []byte(y), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	write("0")
	cfg, err := config.Load(path)
	if err != nil {
		t.Fatal(err)
	}
	a := startApp(t, cfg, path)
	time.Sleep(200 * time.Millisecond)

	postHTTP(t, a, payload("web", 0, 10, 0))
	time.Sleep(400 * time.Millisecond)
	if n := len(be.received()); n != 0 {
		t.Fatalf("p=0 kept %d spans", n)
	}
	write("1")
	waitFor(t, "reload", 5*time.Second, func() bool {
		a.cfgMu.Lock()
		defer a.cfgMu.Unlock()
		return a.cfg.Sampling.Probability == 1
	})
	postHTTP(t, a, payload("web", 1000, 10, 0))
	waitFor(t, "spans after reload", 5*time.Second, func() bool { return len(be.received()) == 10 })
	stopApp(t, a)
}

func TestStartupFailsOnBusyPort(t *testing.T) {
	be := newFakeBackend(t)
	cfg := baseConfig(t, be.srv.URL, "")
	a := startApp(t, cfg, "")
	defer stopApp(t, a)
	cfg2 := baseConfig(t, be.srv.URL, "")
	cfg2.Receivers.HTTP.Endpoint = a.HTTPAddr().String()
	if _, err := New(cfg2, Options{Logger: slog.New(slog.NewTextHandler(io.Discard, nil))}); err == nil {
		t.Fatal("expected bind error")
	}
}

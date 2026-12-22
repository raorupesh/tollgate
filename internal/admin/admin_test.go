package admin

import (
	"context"
	"io"
	"log/slog"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	"github.com/raorupesh/tollgate/internal/config"
	"github.com/raorupesh/tollgate/internal/telemetry"
)

func start(t *testing.T, cfg config.AdminConfig, ready ReadyFunc) string {
	t.Helper()
	cfg.Endpoint = "127.0.0.1:0"
	s, err := New(cfg, telemetry.NewMetrics(), ready, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatal(err)
	}
	s.Start()
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		_ = s.Shutdown(ctx)
	})
	return "http://" + s.Addr().String()
}

func status(t *testing.T, url, token string) int {
	t.Helper()
	req, _ := http.NewRequest(http.MethodGet, url, nil)
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if resp.Header.Get("X-Content-Type-Options") != "nosniff" {
		t.Errorf("%s: missing nosniff header", url)
	}
	return resp.StatusCode
}

func TestEndpointsAndReadiness(t *testing.T) {
	var ready atomic.Bool // read by the server goroutine
	ready.Store(true)
	base := start(t, config.AdminConfig{}, func() (bool, string) { return ready.Load(), "queue full" })
	for path, want := range map[string]int{"/healthz": 200, "/readyz": 200, "/metrics": 200, "/debug/pprof/": 404} {
		if got := status(t, base+path, ""); got != want {
			t.Errorf("%s = %d, want %d", path, got, want)
		}
	}
	ready.Store(false)
	if got := status(t, base+"/readyz", ""); got != http.StatusServiceUnavailable {
		t.Errorf("/readyz when not ready = %d", got)
	}
}

func TestAdminTokenProtectsSensitivePaths(t *testing.T) {
	t.Setenv("TG_ADMIN_TOKEN", "admin-secret")
	base := start(t, config.AdminConfig{AuthTokenEnv: "TG_ADMIN_TOKEN", Pprof: true}, func() (bool, string) { return true, "" })
	for _, p := range []string{"/metrics", "/debug/pprof/"} {
		if got := status(t, base+p, ""); got != http.StatusUnauthorized {
			t.Errorf("%s without token = %d", p, got)
		}
		if got := status(t, base+p, "wrong"); got != http.StatusUnauthorized {
			t.Errorf("%s with wrong token = %d", p, got)
		}
		if got := status(t, base+p, "admin-secret"); got != http.StatusOK {
			t.Errorf("%s with token = %d", p, got)
		}
	}
	// Probes stay open for the orchestrator.
	if got := status(t, base+"/healthz", ""); got != 200 {
		t.Errorf("/healthz must not require a token, got %d", got)
	}
}

func TestMissingAdminTokenEnvFails(t *testing.T) {
	_, err := New(config.AdminConfig{Endpoint: "127.0.0.1:0", AuthTokenEnv: "TG_UNSET_ADMIN"}, telemetry.NewMetrics(), nil, slog.Default())
	if err == nil {
		t.Fatal("expected error")
	}
}

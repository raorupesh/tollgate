package exporter

import (
	"bytes"
	"compress/gzip"
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	coltracepb "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	"google.golang.org/protobuf/proto"

	"github.com/raorupesh/tollgate/internal/config"
	"github.com/raorupesh/tollgate/internal/otlpjson"
	"github.com/raorupesh/tollgate/internal/tlsutil"
)

// maxResponseBody bounds how much of a backend response we read.
const maxResponseBody = 64 << 10

type httpSender struct {
	url      string
	json     bool
	gzip     bool
	headers  http.Header
	client   *http.Client
	ua       string
	gzipPool sync.Pool
}

func newHTTPSender(cfg config.ExporterConfig, version string) (*httpSender, error) {
	tlsCfg, err := tlsutil.ClientConfig(cfg.TLS)
	if err != nil {
		return nil, err
	}
	headers, err := buildHeaders(cfg)
	if err != nil {
		return nil, err
	}
	tr := &http.Transport{
		Proxy:                 http.ProxyFromEnvironment,
		DialContext:           (&net.Dialer{Timeout: 10 * time.Second, KeepAlive: 30 * time.Second}).DialContext,
		TLSClientConfig:       tlsCfg,
		TLSHandshakeTimeout:   10 * time.Second,
		MaxIdleConns:          100,
		MaxIdleConnsPerHost:   max(cfg.Workers*2, 4),
		IdleConnTimeout:       90 * time.Second,
		ResponseHeaderTimeout: cfg.Timeout,
		ForceAttemptHTTP2:     true,
	}
	return &httpSender{
		url:     cfg.Endpoint,
		json:    cfg.Encoding == "json",
		gzip:    cfg.Compression == "gzip",
		headers: headers,
		ua:      "tollgate/" + version,
		client: &http.Client{
			Transport: tr,
			Timeout:   cfg.Timeout,
			// Never follow redirects: they could forward trace data (and
			// auth headers) to an unexpected host.
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		},
	}, nil
}

func buildHeaders(cfg config.ExporterConfig) (http.Header, error) {
	h := http.Header{}
	for k, v := range cfg.Headers {
		h.Set(k, v)
	}
	for k, env := range cfg.HeadersFromEnv {
		v, ok := os.LookupEnv(env)
		if !ok || v == "" {
			return nil, fmt.Errorf("exporter %s: header %s: environment variable %s is empty or unset", cfg.Name, k, env)
		}
		if !config.ValidHeaderValue(v) {
			return nil, fmt.Errorf("exporter %s: header %s: environment variable %s contains control characters", cfg.Name, k, env)
		}
		h.Set(k, v)
	}
	return h, nil
}

func (s *httpSender) Send(ctx context.Context, req *coltracepb.ExportTraceServiceRequest) error {
	var body []byte
	var err error
	ctype := "application/x-protobuf"
	if s.json {
		ctype = "application/json"
		body, err = otlpjson.Marshal(req)
	} else {
		body, err = proto.Marshal(req)
	}
	if err != nil {
		return permanent("marshal", err)
	}
	if s.gzip {
		body, err = s.compress(body)
		if err != nil {
			return permanent("compress", err)
		}
	}
	hreq, err := http.NewRequestWithContext(ctx, http.MethodPost, s.url, bytes.NewReader(body))
	if err != nil {
		return permanent("request", err)
	}
	for k, v := range s.headers {
		hreq.Header[k] = v
	}
	hreq.Header.Set("Content-Type", ctype)
	hreq.Header.Set("User-Agent", s.ua)
	if s.gzip {
		hreq.Header.Set("Content-Encoding", "gzip")
	}
	resp, err := s.client.Do(hreq)
	if err != nil {
		if ctx.Err() != nil {
			return retryable("canceled", 0, err)
		}
		return retryable("network", 0, err)
	}
	defer resp.Body.Close()
	respBody, _ := io.ReadAll(io.LimitReader(resp.Body, maxResponseBody))

	if resp.StatusCode >= 200 && resp.StatusCode < 300 {
		return nil
	}
	msg := fmt.Errorf("HTTP %d: %s", resp.StatusCode, truncateForLog(respBody))
	switch resp.StatusCode {
	case http.StatusTooManyRequests, http.StatusBadGateway, http.StatusServiceUnavailable, http.StatusGatewayTimeout:
		return retryable("http_"+strconv.Itoa(resp.StatusCode), parseRetryAfter(resp.Header.Get("Retry-After"), time.Now()), msg)
	}
	return permanent("http_"+strconv.Itoa(resp.StatusCode/100)+"xx", msg)
}

func (s *httpSender) compress(b []byte) ([]byte, error) {
	var buf bytes.Buffer
	buf.Grow(len(b) / 4)
	zw, _ := s.gzipPool.Get().(*gzip.Writer)
	if zw == nil {
		zw = gzip.NewWriter(&buf)
	} else {
		zw.Reset(&buf)
	}
	defer s.gzipPool.Put(zw)
	if _, err := zw.Write(b); err != nil {
		return nil, err
	}
	if err := zw.Close(); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

func (s *httpSender) Close() error {
	s.client.CloseIdleConnections()
	return nil
}

// parseRetryAfter accepts delta-seconds or an HTTP-date (RFC 9110 §10.2.3).
func parseRetryAfter(v string, now time.Time) time.Duration {
	v = strings.TrimSpace(v)
	if v == "" {
		return 0
	}
	if secs, err := strconv.Atoi(v); err == nil {
		if secs < 0 {
			return 0
		}
		return min(time.Duration(secs)*time.Second, maxServerRetryAfter)
	}
	if t, err := http.ParseTime(v); err == nil {
		if d := t.Sub(now); d > 0 {
			return min(d, maxServerRetryAfter)
		}
	}
	return 0
}

// truncateForLog keeps error messages bounded and single-line.
func truncateForLog(b []byte) string {
	const n = 256
	s := strings.ToValidUTF8(string(b), "?")
	s = strings.Map(func(r rune) rune {
		if r == '\n' || r == '\r' {
			return ' '
		}
		return r
	}, s)
	if len(s) > n {
		cut := n
		for cut > 0 && !utf8.RuneStart(s[cut]) {
			cut-- // never split a multi-byte character
		}
		s = s[:cut] + "…"
	}
	return s
}

package config

import (
	"encoding/hex"
	"errors"
	"fmt"
	"net"
	"net/url"
	"regexp"
	"slices"
	"strconv"
	"strings"
)

// Validate checks every field and returns all problems at once.
func (c *Config) Validate() error {
	var errs []error
	add := func(format string, args ...any) { errs = append(errs, fmt.Errorf(format, args...)) }

	// Receivers.
	r := c.Receivers
	if !r.GRPC.Enabled && !r.HTTP.Enabled {
		add("receivers: at least one of grpc or http must be enabled")
	}
	if r.GRPC.Enabled {
		if err := validateHostPort(r.GRPC.Endpoint); err != nil {
			add("receivers.grpc.endpoint: %v", err)
		}
		errs = append(errs, validateTLSServer("receivers.grpc.tls", r.GRPC.TLS)...)
	}
	if r.HTTP.Enabled {
		if err := validateHostPort(r.HTTP.Endpoint); err != nil {
			add("receivers.http.endpoint: %v", err)
		}
		errs = append(errs, validateTLSServer("receivers.http.tls", r.HTTP.TLS)...)
		if r.HTTP.ReadHeaderTimeout <= 0 || r.HTTP.ReadTimeout <= 0 || r.HTTP.WriteTimeout <= 0 || r.HTTP.IdleTimeout <= 0 {
			add("receivers.http: all timeouts must be > 0 (slowloris protection)")
		}
	}
	if r.GRPC.Enabled && r.HTTP.Enabled && r.GRPC.Endpoint == r.HTTP.Endpoint {
		add("receivers: grpc and http endpoints must differ")
	}
	if r.MaxRequestBytes < 1024 || r.MaxRequestBytes > 256<<20 {
		add("receivers.max_request_bytes must be between 1KiB and 256MiB")
	}

	// Auth.
	if c.Auth.Enabled {
		if len(c.Auth.Tokens) == 0 {
			add("auth.tokens: at least one token is required when auth is enabled")
		}
		for i, t := range c.Auth.Tokens {
			p := fmt.Sprintf("auth.tokens[%d]", i)
			if strings.TrimSpace(t.Tenant) == "" {
				add("%s.tenant is required", p)
			}
			n := 0
			for _, s := range []string{t.TokenEnv, t.TokenFile, t.TokenSHA256} {
				if s != "" {
					n++
				}
			}
			if n != 1 {
				add("%s: exactly one of token_env, token_file, token_sha256 must be set", p)
			}
			if t.TokenSHA256 != "" {
				if b, err := hex.DecodeString(t.TokenSHA256); err != nil || len(b) != 32 {
					add("%s.token_sha256 must be 64 hex characters", p)
				}
			}
		}
	}

	// Admin.
	if err := validateHostPort(c.Admin.Endpoint); err != nil {
		add("admin.endpoint: %v", err)
	}

	// Pipeline.
	p := c.Pipeline
	if p.QueueSize < 1 {
		add("pipeline.queue_size must be >= 1")
	}
	if p.QueueMaxSpans < 1 {
		add("pipeline.queue_max_spans must be >= 1")
	}
	if p.Workers < 0 || p.Workers > 1024 {
		add("pipeline.workers must be between 0 (auto) and 1024")
	}
	if p.RetryAfter <= 0 {
		add("pipeline.retry_after must be > 0")
	}
	if p.ReadyHighWatermark <= 0 || p.ReadyHighWatermark > 1 {
		add("pipeline.ready_high_watermark must be in (0, 1]")
	}

	// Rate limit.
	errs = append(errs, c.RateLimit.validate()...)
	// Redaction.
	errs = append(errs, c.Redaction.validate()...)
	// Sampling.
	errs = append(errs, c.Sampling.validate()...)

	// Batch.
	if c.Batch.MaxSpans < 1 {
		add("batch.max_spans must be >= 1")
	}
	if c.Batch.MaxBytes < 0 {
		add("batch.max_bytes must be >= 0 (0 disables the byte limit)")
	}
	if c.Batch.MaxWait <= 0 {
		add("batch.max_wait must be > 0")
	}

	// Exporters.
	if len(c.Exporters) == 0 {
		add("exporters: at least one exporter is required")
	}
	names := map[string]bool{}
	dirs := map[string]bool{}
	for i, e := range c.Exporters {
		errs = append(errs, e.validate(fmt.Sprintf("exporters[%d]", i))...)
		if names[e.Name] {
			add("exporters[%d].name %q is duplicated", i, e.Name)
		}
		names[e.Name] = true
		if e.DiskQueue.Enabled {
			if dirs[e.DiskQueue.Dir] {
				add("exporters[%d].disk_queue.dir %q is shared with another exporter", i, e.DiskQueue.Dir)
			}
			dirs[e.DiskQueue.Dir] = true
		}
	}

	// Log.
	if !slices.Contains([]string{"debug", "info", "warn", "error"}, c.Log.Level) {
		add("log.level must be debug, info, warn or error")
	}
	if c.Log.Format != "json" && c.Log.Format != "text" {
		add("log.format must be json or text")
	}
	if c.ShutdownTimeout <= 0 {
		add("shutdown_timeout must be > 0")
	}
	return errors.Join(errs...)
}

func (rl RateLimitConfig) validate() []error {
	var errs []error
	if !rl.Enabled {
		return nil
	}
	if rl.Key != "tenant" && rl.Key != "service" {
		errs = append(errs, errors.New("rate_limit.key must be tenant or service"))
	}
	if rl.SpansPerSecond <= 0 {
		errs = append(errs, errors.New("rate_limit.spans_per_second must be > 0"))
	}
	if rl.Burst < 1 {
		errs = append(errs, errors.New("rate_limit.burst must be >= 1"))
	}
	if rl.MaxKeys < 1 {
		errs = append(errs, errors.New("rate_limit.max_keys must be >= 1"))
	}
	for k, o := range rl.Overrides {
		if o.SpansPerSecond <= 0 || o.Burst < 1 {
			errs = append(errs, fmt.Errorf("rate_limit.overrides[%q]: spans_per_second must be > 0 and burst >= 1", k))
		}
	}
	return errs
}

func (rc RedactionConfig) validate() []error {
	var errs []error
	if !rc.Enabled {
		return nil
	}
	for i, a := range rc.Attributes {
		p := fmt.Sprintf("redaction.attributes[%d]", i)
		if (a.Key == "") == (a.KeyPattern == "") {
			errs = append(errs, fmt.Errorf("%s: exactly one of key or key_pattern must be set", p))
		}
		if a.KeyPattern != "" {
			if _, err := regexp.Compile(a.KeyPattern); err != nil {
				errs = append(errs, fmt.Errorf("%s.key_pattern: %w", p, err))
			}
		}
		if !slices.Contains([]string{"drop", "hash", "redact"}, a.Action) {
			errs = append(errs, fmt.Errorf("%s.action must be drop, hash or redact", p))
		}
	}
	seen := map[string]bool{"email": true, "bearer_token": true, "jwt": true, "credit_card": true}
	for i, cp := range rc.Patterns.Custom {
		p := fmt.Sprintf("redaction.patterns.custom[%d]", i)
		if !regexp.MustCompile(`^[a-z0-9_]{1,64}$`).MatchString(cp.Name) {
			errs = append(errs, fmt.Errorf("%s.name must match [a-z0-9_]{1,64}", p))
		} else if seen[cp.Name] {
			errs = append(errs, fmt.Errorf("%s.name %q is already used", p, cp.Name))
		}
		seen[cp.Name] = true
		re, err := regexp.Compile(cp.Regex)
		if err != nil {
			errs = append(errs, fmt.Errorf("%s.regex: %w", p, err))
		} else if re.MatchString("") {
			errs = append(errs, fmt.Errorf("%s.regex must not match the empty string", p))
		}
	}
	g := rc.GenAI
	if g.Enabled {
		for i, kp := range g.KeyPatterns {
			if _, err := regexp.Compile(kp); err != nil {
				errs = append(errs, fmt.Errorf("redaction.genai.key_patterns[%d]: %w", i, err))
			}
		}
		if !slices.Contains([]string{"truncate", "drop", "redact"}, g.Action) {
			errs = append(errs, errors.New("redaction.genai.action must be truncate, drop or redact"))
		}
		if g.Action == "truncate" && g.MaxLength < 1 {
			errs = append(errs, errors.New("redaction.genai.max_length must be >= 1 when action is truncate"))
		}
	}
	if rc.MaxDepth < 1 || rc.MaxDepth > 64 {
		errs = append(errs, errors.New("redaction.max_depth must be between 1 and 64"))
	}
	return errs
}

// ValidSpanKinds lists the span kinds accepted by sampling.floor.span_kinds.
var ValidSpanKinds = []string{"INTERNAL", "SERVER", "CLIENT", "PRODUCER", "CONSUMER"}

func (s SamplingConfig) validate() []error {
	var errs []error
	if !s.Enabled {
		return nil
	}
	add := func(format string, args ...any) { errs = append(errs, fmt.Errorf(format, args...)) }
	if s.DecisionWait <= 0 {
		add("sampling.decision_wait must be > 0")
	}
	if s.TickInterval <= 0 || s.TickInterval > s.DecisionWait {
		add("sampling.tick_interval must be > 0 and <= decision_wait")
	}
	if s.MaxDecisionWait < s.DecisionWait {
		add("sampling.max_decision_wait must be >= decision_wait")
	}
	if s.Shards < 0 || s.Shards > 256 {
		add("sampling.shards must be between 0 (auto) and 256")
	}
	if s.MaxTraces < 1 || s.MaxSpans < 1 {
		add("sampling.max_traces and sampling.max_spans must be >= 1")
	}
	if s.DecisionCacheSize < 1 || s.DecisionCacheTTL <= 0 {
		add("sampling.decision_cache_size must be >= 1 and decision_cache_ttl > 0")
	}
	if s.Probability < 0 || s.Probability > 1 {
		add("sampling.probability must be in [0, 1]")
	}
	for svc, p := range s.ServiceProbability {
		if p < 0 || p > 1 {
			add("sampling.service_probability[%q] must be in [0, 1]", svc)
		}
	}
	if l := s.Latency; l.Enabled {
		if l.Percentile <= 0 || l.Percentile >= 1 {
			add("sampling.latency.percentile must be in (0, 1)")
		}
		if l.WindowSize < 10 || l.MinSamples < 1 || l.MinSamples > l.WindowSize {
			add("sampling.latency: window_size must be >= 10 and 1 <= min_samples <= window_size")
		}
		if l.MaxServices < 1 {
			add("sampling.latency.max_services must be >= 1")
		}
		if l.Threshold < 0 {
			add("sampling.latency.threshold must be >= 0")
		}
	}
	for i, d := range s.DebugAttributes {
		if d.Key == "" {
			add("sampling.debug_attributes[%d].key is required", i)
		}
	}
	if f := s.Floor; f.Enabled {
		if f.MinSpansPerMinute < 1 {
			add("sampling.floor.min_spans_per_minute must be >= 1")
		}
		if len(f.SpanKinds) == 0 {
			add("sampling.floor.span_kinds must not be empty")
		}
		for _, k := range f.SpanKinds {
			if !slices.Contains(ValidSpanKinds, k) {
				add("sampling.floor.span_kinds: unknown kind %q (valid: %v)", k, ValidSpanKinds)
			}
		}
		if f.MaxServices < 1 {
			add("sampling.floor.max_services must be >= 1")
		}
	}
	return errs
}

var exporterName = regexp.MustCompile(`^[a-z0-9][a-z0-9_-]{0,62}$`)

func (e ExporterConfig) validate(p string) []error {
	var errs []error
	add := func(format string, args ...any) { errs = append(errs, fmt.Errorf(p+format, args...)) }
	if !exporterName.MatchString(e.Name) {
		add(".name must match %s", exporterName)
	}
	switch e.Type {
	case "otlphttp":
		u, err := url.Parse(e.Endpoint)
		if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
			add(".endpoint must be an http(s) URL such as http://causeway:4318/v1/traces")
		} else if u.User != nil {
			add(".endpoint must not embed credentials; use headers_from_env")
		}
		if e.Encoding != "proto" && e.Encoding != "json" {
			add(".encoding must be proto or json")
		}
		if e.TLS.Insecure {
			add(".tls.insecure applies to otlpgrpc only; use an http:// URL for plaintext")
		}
	case "otlpgrpc":
		if err := validateHostPort(e.Endpoint); err != nil {
			add(".endpoint: %v", err)
		}
		if e.Encoding != "proto" {
			add(".encoding must be proto for otlpgrpc")
		}
	default:
		add(".type must be otlphttp or otlpgrpc")
	}
	if e.Compression != "gzip" && e.Compression != "none" {
		add(".compression must be gzip or none")
	}
	if e.Timeout <= 0 {
		add(".timeout must be > 0")
	}
	if (e.TLS.CertFile == "") != (e.TLS.KeyFile == "") {
		add(".tls: cert_file and key_file must be set together")
	}
	for h, v := range e.Headers {
		if strings.EqualFold(h, "authorization") {
			add(".headers: put secrets such as %q in headers_from_env, not in the config file", h)
		}
		if err := validateHeaderName(h); err != nil {
			add(".headers: %v", err)
		}
		if !ValidHeaderValue(v) {
			add(".headers[%q]: value must not contain control characters", h)
		}
	}
	for h, env := range e.HeadersFromEnv {
		if err := validateHeaderName(h); err != nil {
			add(".headers_from_env: %v", err)
		}
		if env == "" {
			add(".headers_from_env[%q]: environment variable name is empty", h)
		}
	}
	if e.Workers < 1 || e.Workers > 256 {
		add(".workers must be between 1 and 256")
	}
	if e.QueueSize < 1 {
		add(".queue_size must be >= 1")
	}
	if e.QueueFullPolicy != "block" && e.QueueFullPolicy != "drop" {
		add(".queue_full_policy must be block or drop")
	}
	r := e.Retry
	if r.Enabled != nil && *r.Enabled {
		if r.InitialInterval <= 0 || r.MaxInterval < r.InitialInterval || r.MaxElapsedTime <= 0 {
			add(".retry: need 0 < initial_interval <= max_interval and max_elapsed_time > 0")
		}
		if r.Multiplier < 1 {
			add(".retry.multiplier must be >= 1")
		}
		if r.Jitter != nil && (*r.Jitter < 0 || *r.Jitter > 1) {
			add(".retry.jitter must be in [0, 1]")
		}
	}
	if d := e.DiskQueue; d.Enabled {
		if d.Dir == "" {
			add(".disk_queue.dir is required")
		}
		if d.MaxBytes < 1<<20 {
			add(".disk_queue.max_bytes must be >= 1MiB")
		}
		if d.ReplayInterval <= 0 {
			add(".disk_queue.replay_interval must be > 0")
		}
	}
	return errs
}

func validateTLSServer(p string, t TLSServerConfig) []error {
	var errs []error
	if !t.Enabled() {
		if t.ClientCAFile != "" {
			errs = append(errs, fmt.Errorf("%s.client_ca_file requires cert_file and key_file", p))
		}
		return errs
	}
	if t.CertFile == "" || t.KeyFile == "" {
		errs = append(errs, fmt.Errorf("%s: cert_file and key_file must be set together", p))
	}
	if t.MinVersion != "" && t.MinVersion != "1.2" && t.MinVersion != "1.3" {
		errs = append(errs, fmt.Errorf("%s.min_version must be 1.2 or 1.3", p))
	}
	return errs
}

func validateHostPort(s string) error {
	_, port, err := net.SplitHostPort(s)
	if err != nil {
		return fmt.Errorf("%q is not host:port: %w", s, err)
	}
	if n, err := strconv.Atoi(port); err != nil || n < 0 || n > 65535 {
		return fmt.Errorf("%q: port must be a number from 0 to 65535", s)
	}
	return nil
}

// headerName matches names that are valid both as HTTP header field names
// and as gRPC metadata keys (after lowercasing).
var headerName = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_.-]{0,127}$`)

func validateHeaderName(h string) error {
	if !headerName.MatchString(h) {
		return fmt.Errorf("header name %q must match %s", h, headerName)
	}
	if strings.HasPrefix(strings.ToLower(h), "grpc-") {
		return fmt.Errorf("header name %q uses the reserved grpc- prefix", h)
	}
	return nil
}

// ValidHeaderValue reports whether v can be sent as an HTTP header or gRPC
// metadata value: no control characters (CR/LF would split headers).
func ValidHeaderValue(v string) bool {
	for i := 0; i < len(v); i++ {
		if c := v[i]; c < 0x20 && c != '\t' || c == 0x7f {
			return false
		}
	}
	return true
}

// IsLoopback reports whether a host:port endpoint only listens on loopback.
func IsLoopback(endpoint string) bool {
	host, _, err := net.SplitHostPort(endpoint)
	if err != nil {
		return false
	}
	if host == "localhost" {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}

// Package config loads, defaults and validates Tollgate's YAML configuration.
//
// Secrets are never read from the YAML file itself: tokens and keys are
// referenced by environment variable name or file path (token_env,
// token_file, hash_key_env, headers_from_env) so the config can live in
// version control.
package config

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"time"

	"go.yaml.in/yaml/v3"
)

// MaxConfigBytes caps the config file size to stop a misconfigured path
// (for example /dev/zero) from exhausting memory at startup.
const MaxConfigBytes = 1 << 20

// Config is the root of the Tollgate configuration.
type Config struct {
	Receivers       ReceiversConfig  `yaml:"receivers"`
	Auth            AuthConfig       `yaml:"auth"`
	Admin           AdminConfig      `yaml:"admin"`
	Pipeline        PipelineConfig   `yaml:"pipeline"`
	RateLimit       RateLimitConfig  `yaml:"rate_limit"`
	Redaction       RedactionConfig  `yaml:"redaction"`
	Sampling        SamplingConfig   `yaml:"sampling"`
	Batch           BatchConfig      `yaml:"batch"`
	Exporters       []ExporterConfig `yaml:"exporters"`
	Log             LogConfig        `yaml:"log"`
	ShutdownTimeout time.Duration    `yaml:"shutdown_timeout"`
}

// ReceiversConfig configures the OTLP ingest endpoints.
type ReceiversConfig struct {
	GRPC GRPCReceiverConfig `yaml:"grpc"`
	HTTP HTTPReceiverConfig `yaml:"http"`
	// MaxRequestBytes limits the size of one export request after
	// decompression. Requests above it are rejected (HTTP 413 /
	// gRPC RESOURCE_EXHAUSTED without retry info).
	MaxRequestBytes int64 `yaml:"max_request_bytes"`
}

// GRPCReceiverConfig configures the OTLP/gRPC receiver.
type GRPCReceiverConfig struct {
	Enabled              bool            `yaml:"enabled"`
	Endpoint             string          `yaml:"endpoint"`
	TLS                  TLSServerConfig `yaml:"tls"`
	MaxConcurrentStreams uint32          `yaml:"max_concurrent_streams"`
}

// HTTPReceiverConfig configures the OTLP/HTTP receiver.
type HTTPReceiverConfig struct {
	Enabled           bool            `yaml:"enabled"`
	Endpoint          string          `yaml:"endpoint"`
	TLS               TLSServerConfig `yaml:"tls"`
	ReadHeaderTimeout time.Duration   `yaml:"read_header_timeout"`
	ReadTimeout       time.Duration   `yaml:"read_timeout"`
	WriteTimeout      time.Duration   `yaml:"write_timeout"`
	IdleTimeout       time.Duration   `yaml:"idle_timeout"`
}

// TLSServerConfig enables TLS (and optionally mTLS) on a listener.
type TLSServerConfig struct {
	CertFile     string `yaml:"cert_file"`
	KeyFile      string `yaml:"key_file"`
	ClientCAFile string `yaml:"client_ca_file"`
	// MinVersion is "1.2" or "1.3" (default "1.2").
	MinVersion string `yaml:"min_version"`
}

// Enabled reports whether TLS is configured.
func (t TLSServerConfig) Enabled() bool { return t.CertFile != "" || t.KeyFile != "" }

// AuthConfig configures bearer-token authentication for receivers.
type AuthConfig struct {
	Enabled bool          `yaml:"enabled"`
	Tokens  []TokenConfig `yaml:"tokens"`
}

// TokenConfig maps one bearer token to a tenant. Exactly one source must be set.
type TokenConfig struct {
	Tenant string `yaml:"tenant"`
	// TokenEnv names an environment variable holding the token.
	TokenEnv string `yaml:"token_env"`
	// TokenFile is a path to a file holding the token (trailing whitespace trimmed).
	TokenFile string `yaml:"token_file"`
	// TokenSHA256 is the hex SHA-256 of the token, so the plaintext never
	// has to be present on the gateway host.
	TokenSHA256 string `yaml:"token_sha256"`
}

// AdminConfig configures the admin listener (metrics, health, pprof).
type AdminConfig struct {
	Endpoint string `yaml:"endpoint"`
	// Pprof exposes /debug/pprof. Off by default: profiles leak memory contents.
	Pprof bool `yaml:"pprof"`
	// AuthTokenEnv, when set, protects /metrics and /debug/* with a bearer
	// token read from this environment variable. /healthz and /readyz stay open.
	AuthTokenEnv string `yaml:"auth_token_env"`
}

// PipelineConfig configures the bounded ingest queue and its workers.
type PipelineConfig struct {
	// QueueSize is the maximum number of export requests buffered.
	QueueSize int `yaml:"queue_size"`
	// QueueMaxSpans is the maximum number of spans buffered across requests.
	QueueMaxSpans int `yaml:"queue_max_spans"`
	// Workers is the number of goroutines draining the queue.
	Workers int `yaml:"workers"`
	// RetryAfter is the hint returned to clients when the queue is full.
	RetryAfter time.Duration `yaml:"retry_after"`
	// ReadyHighWatermark (0..1]: /readyz fails while queue utilisation is above it.
	ReadyHighWatermark float64 `yaml:"ready_high_watermark"`
}

// RateLimitConfig configures per-tenant / per-service token buckets.
type RateLimitConfig struct {
	Enabled bool `yaml:"enabled"`
	// Key is "tenant" (from the auth token) or "service" (resource service.name).
	Key            string  `yaml:"key"`
	SpansPerSecond float64 `yaml:"spans_per_second"`
	Burst          int     `yaml:"burst"`
	// MaxKeys bounds the number of tracked limiters (service.name is
	// attacker-controlled, so the map must not grow without bound).
	MaxKeys   int                     `yaml:"max_keys"`
	Overrides map[string]RateOverride `yaml:"overrides"`
}

// RateOverride sets a custom limit for one key.
type RateOverride struct {
	SpansPerSecond float64 `yaml:"spans_per_second"`
	Burst          int     `yaml:"burst"`
}

// RedactionConfig configures attribute and value redaction.
type RedactionConfig struct {
	Enabled bool `yaml:"enabled"`
	// HashKeyEnv names an env var holding the HMAC key used by the "hash"
	// action. If unset a random per-process key is used (hashes are then
	// not stable across restarts).
	HashKeyEnv string               `yaml:"hash_key_env"`
	Attributes []AttributeRule      `yaml:"attributes"`
	Patterns   PatternsConfig       `yaml:"patterns"`
	GenAI      GenAIRedactionConfig `yaml:"genai"`
	// MaxDepth bounds recursion into nested array/kvlist values.
	MaxDepth int `yaml:"max_depth"`
}

// AttributeRule applies an action to attributes whose key matches.
type AttributeRule struct {
	Key        string `yaml:"key"`
	KeyPattern string `yaml:"key_pattern"`
	// Action is drop, hash or redact.
	Action string `yaml:"action"`
}

// PatternsConfig toggles built-in value detectors and adds custom ones.
type PatternsConfig struct {
	Email       bool            `yaml:"email"`
	BearerToken bool            `yaml:"bearer_token"`
	JWT         bool            `yaml:"jwt"`
	CreditCard  bool            `yaml:"credit_card"`
	Custom      []CustomPattern `yaml:"custom"`
}

// CustomPattern is a named RE2 regular expression whose matches are masked.
type CustomPattern struct {
	Name  string `yaml:"name"`
	Regex string `yaml:"regex"`
}

// GenAIRedactionConfig handles LLM prompt/completion content attributes.
type GenAIRedactionConfig struct {
	Enabled     bool     `yaml:"enabled"`
	Keys        []string `yaml:"keys"`
	KeyPatterns []string `yaml:"key_patterns"`
	// Action is truncate, drop or redact.
	Action    string `yaml:"action"`
	MaxLength int    `yaml:"max_length"`
}

// SamplingConfig configures the tail sampler and the Causeway floor policy.
type SamplingConfig struct {
	Enabled      bool          `yaml:"enabled"`
	DecisionWait time.Duration `yaml:"decision_wait"`
	// MaxDecisionWait lets a trace whose root span has not arrived after
	// DecisionWait wait longer, up to this total, for its root.
	MaxDecisionWait time.Duration `yaml:"max_decision_wait"`
	TickInterval    time.Duration `yaml:"tick_interval"`
	// Shards splits the sampler by trace ID so workers do not contend on one
	// lock (0 = GOMAXPROCS). Memory caps are divided across shards. Needs a
	// restart to change.
	Shards            int           `yaml:"shards"`
	MaxTraces         int           `yaml:"max_traces"`
	MaxSpans          int           `yaml:"max_spans"`
	DecisionCacheSize int           `yaml:"decision_cache_size"`
	DecisionCacheTTL  time.Duration `yaml:"decision_cache_ttl"`
	KeepErrors        bool          `yaml:"keep_errors"`
	Latency           LatencyPolicy `yaml:"latency"`
	DebugAttributes   []DebugRule   `yaml:"debug_attributes"`
	// Probability is the default keep probability for traces no policy keeps.
	Probability        float64            `yaml:"probability"`
	ServiceProbability map[string]float64 `yaml:"service_probability"`
	Floor              FloorPolicy        `yaml:"floor"`
}

// LatencyPolicy keeps traces whose root span is slower than a rolling percentile.
type LatencyPolicy struct {
	Enabled    bool    `yaml:"enabled"`
	Percentile float64 `yaml:"percentile"`
	WindowSize int     `yaml:"window_size"`
	MinSamples int     `yaml:"min_samples"`
	// Threshold, when > 0, also keeps any trace whose root is slower than it.
	Threshold   time.Duration `yaml:"threshold"`
	MaxServices int           `yaml:"max_services"`
}

// DebugRule keeps traces carrying an attribute (optionally with a value).
type DebugRule struct {
	Key   string `yaml:"key"`
	Value string `yaml:"value"`
}

// FloorPolicy guarantees a minimum number of kept spans per (service, minute).
type FloorPolicy struct {
	Enabled           bool     `yaml:"enabled"`
	MinSpansPerMinute int      `yaml:"min_spans_per_minute"`
	SpanKinds         []string `yaml:"span_kinds"`
	MaxServices       int      `yaml:"max_services"`
}

// BatchConfig configures the batcher in front of the exporters.
type BatchConfig struct {
	MaxSpans int           `yaml:"max_spans"`
	MaxBytes int           `yaml:"max_bytes"`
	MaxWait  time.Duration `yaml:"max_wait"`
}

// ExporterConfig configures one downstream backend.
type ExporterConfig struct {
	Name string `yaml:"name"`
	// Type is otlphttp or otlpgrpc.
	Type string `yaml:"type"`
	// Endpoint is a full URL for otlphttp (e.g. http://causeway:4318/v1/traces)
	// or host:port for otlpgrpc.
	Endpoint string `yaml:"endpoint"`
	// Encoding (otlphttp only) is proto or json.
	Encoding string `yaml:"encoding"`
	// Compression is gzip or none.
	Compression    string            `yaml:"compression"`
	Timeout        time.Duration     `yaml:"timeout"`
	Headers        map[string]string `yaml:"headers"`
	HeadersFromEnv map[string]string `yaml:"headers_from_env"`
	TLS            TLSClientConfig   `yaml:"tls"`
	Retry          RetryConfig       `yaml:"retry"`
	Workers        int               `yaml:"workers"`
	QueueSize      int               `yaml:"queue_size"`
	DiskQueue      DiskQueueConfig   `yaml:"disk_queue"`
	// QueueFullPolicy is what Submit does when this exporter's queue is
	// full: "block" (backpressure, protects data) or "drop" (spill to the
	// disk queue if enabled, otherwise drop and count; protects the other
	// exporters from a dead backend).
	QueueFullPolicy string `yaml:"queue_full_policy"`
}

// TLSClientConfig configures TLS towards a backend.
type TLSClientConfig struct {
	// Insecure uses plaintext gRPC (otlpgrpc only). For otlphttp the URL
	// scheme decides.
	Insecure           bool   `yaml:"insecure"`
	CAFile             string `yaml:"ca_file"`
	CertFile           string `yaml:"cert_file"`
	KeyFile            string `yaml:"key_file"`
	ServerName         string `yaml:"server_name"`
	InsecureSkipVerify bool   `yaml:"insecure_skip_verify"`
}

// RetryConfig configures exponential backoff with jitter.
type RetryConfig struct {
	// Enabled defaults to true; a pointer distinguishes "unset" from false.
	Enabled         *bool         `yaml:"enabled"`
	InitialInterval time.Duration `yaml:"initial_interval"`
	MaxInterval     time.Duration `yaml:"max_interval"`
	MaxElapsedTime  time.Duration `yaml:"max_elapsed_time"`
	Multiplier      float64       `yaml:"multiplier"`
	// Jitter is the +/- fraction applied to each interval (0..1, default
	// 0.2). A pointer so that an explicit 0 (no jitter) is not mistaken for
	// "unset".
	Jitter *float64 `yaml:"jitter"`
}

// DiskQueueConfig enables spilling failed batches to disk.
type DiskQueueConfig struct {
	Enabled        bool          `yaml:"enabled"`
	Dir            string        `yaml:"dir"`
	MaxBytes       int64         `yaml:"max_bytes"`
	ReplayInterval time.Duration `yaml:"replay_interval"`
}

// LogConfig configures structured logging.
type LogConfig struct {
	// Level is debug, info, warn or error.
	Level string `yaml:"level"`
	// Format is json or text.
	Format string `yaml:"format"`
}

// Load reads, defaults and validates the config file at path.
func Load(path string) (*Config, error) {
	data, err := readLimited(path)
	if err != nil {
		return nil, fmt.Errorf("read config: %w", err)
	}
	return Parse(data)
}

// Parse decodes YAML on top of Default() and validates the result.
// Unknown keys are rejected so typos fail loudly instead of silently
// falling back to defaults.
func Parse(data []byte) (*Config, error) {
	cfg := Default()
	defaultMaxWait := cfg.Sampling.MaxDecisionWait
	cfg.Exporters = nil
	dec := yaml.NewDecoder(bytes.NewReader(data))
	dec.KnownFields(true)
	if err := dec.Decode(cfg); err != nil && !errors.Is(err, io.EOF) {
		return nil, fmt.Errorf("parse config: %w", err)
	}
	// Older configs can have a decision_wait longer than the new default.
	// Only extend an omitted maximum. Explicit shorter limits are errors.
	if cfg.Sampling.DecisionWait > defaultMaxWait && cfg.Sampling.MaxDecisionWait == defaultMaxWait {
		var supplied struct {
			Sampling struct {
				MaxWait *time.Duration `yaml:"max_decision_wait"`
			} `yaml:"sampling"`
		}
		if err := yaml.Unmarshal(data, &supplied); err != nil {
			return nil, fmt.Errorf("parse sampling limits: %w", err)
		}
		if supplied.Sampling.MaxWait == nil {
			cfg.Sampling.MaxDecisionWait = cfg.Sampling.DecisionWait
		}
	}
	cfg.applyExporterDefaults()
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	return cfg, nil
}

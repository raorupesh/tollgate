package config

import "time"

// Default returns the configuration used for every key the YAML file omits.
//
// Defaults are chosen to be safe rather than convenient: listeners bind to
// loopback, pprof is off, GenAI prompt/completion content is redacted and
// common credential headers are dropped.
func Default() *Config {
	return &Config{
		Receivers: ReceiversConfig{
			GRPC: GRPCReceiverConfig{
				Enabled:              true,
				Endpoint:             "127.0.0.1:4317",
				MaxConcurrentStreams: 256,
			},
			HTTP: HTTPReceiverConfig{
				Enabled:           true,
				Endpoint:          "127.0.0.1:4318",
				ReadHeaderTimeout: 10 * time.Second,
				ReadTimeout:       30 * time.Second,
				WriteTimeout:      30 * time.Second,
				IdleTimeout:       120 * time.Second,
			},
			MaxRequestBytes: 4 << 20,
		},
		Admin: AdminConfig{
			Endpoint: "127.0.0.1:8888",
		},
		Pipeline: PipelineConfig{
			QueueSize:          1024,
			QueueMaxSpans:      200_000,
			Workers:            0, // 0 = GOMAXPROCS
			RetryAfter:         2 * time.Second,
			ReadyHighWatermark: 0.9,
		},
		RateLimit: RateLimitConfig{
			Enabled:        false,
			Key:            "tenant",
			SpansPerSecond: 50_000,
			Burst:          100_000,
			MaxKeys:        10_000,
		},
		Redaction: RedactionConfig{
			Enabled: true,
			Attributes: []AttributeRule{
				{KeyPattern: `^http\.(request|response)\.header\.(authorization|proxy-authorization|cookie|set-cookie|x-api-key)$`, Action: "drop"},
				{Key: "user.email", Action: "hash"},
				{Key: "enduser.id", Action: "hash"},
			},
			Patterns: PatternsConfig{
				Email:       true,
				BearerToken: true,
				JWT:         true,
				CreditCard:  true,
			},
			GenAI: GenAIRedactionConfig{
				Enabled: true,
				// GenAI semantic conventions have renamed these several
				// times; keep both the current and the legacy names.
				Keys: []string{
					"gen_ai.prompt",
					"gen_ai.completion",
					"gen_ai.input.messages",
					"gen_ai.output.messages",
					"gen_ai.system_instructions",
					"gen_ai.tool.call.arguments",
					"gen_ai.tool.call.result",
				},
				KeyPatterns: []string{
					`^gen_ai\.(prompt|completion)\.\d+\.content$`,
				},
				Action:    "redact",
				MaxLength: 256,
			},
			MaxDepth: 16,
		},
		Sampling: SamplingConfig{
			Enabled:           true,
			DecisionWait:      10 * time.Second,
			MaxDecisionWait:   30 * time.Second,
			TickInterval:      time.Second,
			Shards:            0, // 0 = GOMAXPROCS
			MaxTraces:         50_000,
			MaxSpans:          200_000,
			DecisionCacheSize: 100_000,
			DecisionCacheTTL:  60 * time.Second,
			KeepErrors:        true,
			Latency: LatencyPolicy{
				Enabled:     true,
				Percentile:  0.99,
				WindowSize:  1000,
				MinSamples:  100,
				MaxServices: 1000,
			},
			Probability: 0.1,
			Floor: FloorPolicy{
				Enabled:           true,
				MinSpansPerMinute: 5,
				SpanKinds:         []string{"SERVER", "CONSUMER"},
				MaxServices:       10_000,
			},
		},
		Batch: BatchConfig{
			MaxSpans: 8192,
			MaxBytes: 3 << 20,
			MaxWait:  time.Second,
		},
		Log: LogConfig{
			Level:  "info",
			Format: "json",
		},
		ShutdownTimeout: 30 * time.Second,
	}
}

// applyExporterDefaults fills zero-valued exporter fields. Exporters are a
// list, so YAML decoding cannot merge them onto pre-populated defaults.
func (c *Config) applyExporterDefaults() {
	for i := range c.Exporters {
		e := &c.Exporters[i]
		if e.Type == "" {
			e.Type = "otlphttp"
		}
		if e.Encoding == "" {
			e.Encoding = "proto"
		}
		if e.Compression == "" {
			e.Compression = "gzip"
		}
		if e.Timeout == 0 {
			e.Timeout = 10 * time.Second
		}
		if e.Workers == 0 {
			e.Workers = 2
		}
		if e.QueueSize == 0 {
			e.QueueSize = 16
		}
		if e.QueueFullPolicy == "" {
			e.QueueFullPolicy = "block"
		}
		r := &e.Retry
		if r.Enabled == nil {
			t := true
			r.Enabled = &t
		}
		if r.InitialInterval == 0 {
			r.InitialInterval = 500 * time.Millisecond
		}
		if r.MaxInterval == 0 {
			r.MaxInterval = 10 * time.Second
		}
		if r.MaxElapsedTime == 0 {
			r.MaxElapsedTime = 30 * time.Second
		}
		if r.Multiplier == 0 {
			r.Multiplier = 2
		}
		if r.Jitter == nil {
			j := 0.2
			r.Jitter = &j
		}
		d := &e.DiskQueue
		if d.Dir == "" && e.Name != "" {
			d.Dir = "data/" + e.Name
		}
		if d.MaxBytes == 0 {
			d.MaxBytes = 512 << 20
		}
		if d.ReplayInterval == 0 {
			d.ReplayInterval = time.Second
		}
	}
}

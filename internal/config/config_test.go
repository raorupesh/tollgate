package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"go.yaml.in/yaml/v3"
)

const minimal = `
exporters:
  - name: causeway
    endpoint: http://localhost:4318/v1/traces
`

func TestParseMinimalAppliesDefaults(t *testing.T) {
	cfg, err := Parse([]byte(minimal))
	if err != nil {
		t.Fatalf("Parse: %v", err)
	}
	if cfg.Receivers.GRPC.Endpoint != "127.0.0.1:4317" || cfg.Receivers.HTTP.Endpoint != "127.0.0.1:4318" {
		t.Errorf("receivers should default to loopback, got %s / %s", cfg.Receivers.GRPC.Endpoint, cfg.Receivers.HTTP.Endpoint)
	}
	e := cfg.Exporters[0]
	if e.Type != "otlphttp" || e.Encoding != "proto" || e.Compression != "gzip" || e.Timeout != 10*time.Second {
		t.Errorf("exporter defaults not applied: %+v", e)
	}
	if e.Retry.Enabled == nil || !*e.Retry.Enabled {
		t.Error("retry should default to enabled")
	}
	if e.DiskQueue.Dir != "data/causeway" {
		t.Errorf("disk queue dir default = %q", e.DiskQueue.Dir)
	}
	if cfg.Admin.Pprof {
		t.Error("pprof must be off by default")
	}
	if !cfg.Redaction.Enabled || cfg.Redaction.GenAI.Action != "redact" {
		t.Error("redaction (and GenAI redaction) must be on by default")
	}
}

func TestSamplingAndExporterLimits(t *testing.T) {
	const longWait = minimal + "sampling:\n  decision_wait: 45s\n"
	cfg, err := Parse([]byte(longWait))
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Sampling.MaxDecisionWait != 45*time.Second || cfg.Exporters[0].QueueFullPolicy != "block" {
		t.Fatal("legacy configuration should preserve the decision window and blocking exports")
	}
	for key, input := range map[string]string{
		"max_decision_wait": longWait + "  max_decision_wait: 30s\n",
		"shards":            minimal + "sampling:\n  shards: 257\n",
		"queue_full_policy": minimal + "    queue_full_policy: discard\n",
	} {
		if _, err := Parse([]byte(input)); err == nil || !strings.Contains(err.Error(), key) {
			t.Errorf("expected validation error for %s, got %v", key, err)
		}
	}
}

func TestParseRetryDisabledIsPreserved(t *testing.T) {
	cfg, err := Parse([]byte(minimal + "    retry:\n      enabled: false\n"))
	if err != nil {
		t.Fatal(err)
	}
	if *cfg.Exporters[0].Retry.Enabled {
		t.Error("retry.enabled: false was overwritten by defaults")
	}
}

func TestParseRejectsUnknownKeys(t *testing.T) {
	_, err := Parse([]byte(minimal + "samplng:\n  probability: 0.5\n"))
	if err == nil || !strings.Contains(err.Error(), "samplng") {
		t.Fatalf("expected unknown-field error, got %v", err)
	}
	_, err = Parse([]byte(minimal + "    endpointt: x\n"))
	if err == nil {
		t.Fatal("expected unknown-field error inside exporter")
	}
}

func TestValidateCollectsErrors(t *testing.T) {
	cases := map[string]string{
		"no exporters":        `receivers: {grpc: {enabled: true}}`,
		"bad probability":     minimal + "sampling:\n  probability: 1.5\n",
		"bad span kind":       minimal + "sampling:\n  floor:\n    span_kinds: [SERVR]\n",
		"bad endpoint":        "exporters:\n  - name: a\n    endpoint: ftp://x\n",
		"creds in url":        "exporters:\n  - name: a\n    endpoint: http://u:p@x:4318/v1/traces\n",
		"secret header":       "exporters:\n  - name: a\n    endpoint: http://x:4318/v1/traces\n    headers:\n      Authorization: Bearer x\n",
		"dup exporter":        "exporters:\n  - name: a\n    endpoint: http://x:1/v1/traces\n  - name: a\n    endpoint: http://y:1/v1/traces\n",
		"auth without tokens": minimal + "auth:\n  enabled: true\n",
		"two token sources":   minimal + "auth:\n  enabled: true\n  tokens:\n    - tenant: a\n      token_env: X\n      token_file: /y\n",
		"bad sha":             minimal + "auth:\n  enabled: true\n  tokens:\n    - tenant: a\n      token_sha256: abc\n",
		"bad regex":           minimal + "redaction:\n  attributes:\n    - key_pattern: '('\n      action: drop\n",
		"bad action":          minimal + "redaction:\n  attributes:\n    - key: x\n      action: explode\n",
		"empty-match custom":  minimal + "redaction:\n  patterns:\n    custom:\n      - name: x\n        regex: 'a*'\n",
		"same ports":          minimal + "receivers:\n  grpc: {endpoint: '127.0.0.1:9000'}\n  http: {endpoint: '127.0.0.1:9000'}\n",
		"zero timeout":        minimal + "receivers:\n  http: {read_timeout: 0s}\n",
		"bad rate key":        minimal + "rate_limit:\n  enabled: true\n  key: ip\n",
		"tiny disk queue":     minimal + "    disk_queue:\n      enabled: true\n      max_bytes: 10\n",
		"grpc json":           "exporters:\n  - name: a\n    type: otlpgrpc\n    endpoint: x:4317\n    encoding: json\n",
	}
	for name, y := range cases {
		t.Run(name, func(t *testing.T) {
			if _, err := Parse([]byte(y)); err == nil {
				t.Fatalf("expected validation error for:\n%s", y)
			}
		})
	}
}

func TestExampleConfigsAreValid(t *testing.T) {
	files, _ := filepath.Glob("../../deploy/tollgate*.yaml")
	files2, _ := filepath.Glob("../../examples/tollgate*.yaml")
	files3, _ := filepath.Glob("../../bench/tollgate*.yaml")
	files = append(append(files, files2...), files3...)
	found := 0
	for _, f := range files {
		found++
		if _, err := Load(f); err != nil {
			t.Errorf("%s: %v", f, err)
		}
	}
	if found < 3 {
		t.Fatalf("expected the example, docker and bench configs, found %d", found)
	}
}

func TestLoadRejectsHugeFile(t *testing.T) {
	p := filepath.Join(t.TempDir(), "big.yaml")
	if err := os.WriteFile(p, make([]byte, MaxConfigBytes+10), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := Load(p); err == nil {
		t.Fatal("expected size error")
	}
}

func TestIsLoopback(t *testing.T) {
	for ep, want := range map[string]bool{
		"127.0.0.1:1": true, "localhost:1": true, "[::1]:1": true,
		"0.0.0.0:1": false, ":4317": false, "10.0.0.1:1": false,
	} {
		if got := IsLoopback(ep); got != want {
			t.Errorf("IsLoopback(%q) = %v, want %v", ep, got, want)
		}
	}
}

func TestParseRetryJitterZeroIsPreserved(t *testing.T) {
	cfg, err := Parse([]byte(minimal + "    retry:\n      jitter: 0\n"))
	if err != nil {
		t.Fatal(err)
	}
	if j := cfg.Exporters[0].Retry.Jitter; j == nil || *j != 0 {
		t.Errorf("retry.jitter: 0 must disable jitter, got %v", j)
	}
	cfg, err = Parse([]byte(minimal))
	if err != nil {
		t.Fatal(err)
	}
	if j := cfg.Exporters[0].Retry.Jitter; j == nil || *j != 0.2 {
		t.Errorf("unset retry.jitter should default to 0.2, got %v", j)
	}
}

func TestValidateHeadersAndPorts(t *testing.T) {
	cases := map[string]string{
		"bad header name":   minimal + "    headers: {\"X Bad\": v}\n",
		"reserved prefix":   minimal + "    headers: {grpc-timeout: 1S}\n",
		"CRLF in value":     minimal + "    headers: {X-Tenant: \"a\\r\\nInjected: 1\"}\n",
		"env header name":   minimal + "    headers_from_env: {\"bad:name\": SOME_ENV}\n",
		"empty env name":    minimal + "    headers_from_env: {X-Key: \"\"}\n",
		"non-numeric port":  minimal + "admin: {endpoint: \"127.0.0.1:http\"}\n",
		"port out of range": minimal + "admin: {endpoint: \"127.0.0.1:70000\"}\n",
	}
	for name, doc := range cases {
		if _, err := Parse([]byte(doc)); err == nil {
			t.Errorf("%s: expected a validation error", name)
		}
	}
	if _, err := Parse([]byte(minimal + "    headers: {X-Scope-OrgID: team-a}\n")); err != nil {
		t.Errorf("valid header rejected: %v", err)
	}
}

// The reference config documents every default; this keeps it honest.
func TestExampleConfigMatchesDefaults(t *testing.T) {
	ex, err := Load(filepath.Join("..", "..", "examples", "tollgate.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	def := Default()
	marshal := func(v any) string {
		b, err := yaml.Marshal(v)
		if err != nil {
			t.Fatal(err)
		}
		return string(b)
	}
	exExporters := ex.Exporters
	ex.Exporters, def.Exporters = nil, nil
	if got, want := marshal(ex), marshal(def); got != want {
		t.Errorf("examples/tollgate.yaml differs from Default():\n--- example\n%s\n--- default\n%s", got, want)
	}
	// The example exporter must show the exporter defaults.
	bare := &Config{Exporters: []ExporterConfig{{Name: exExporters[0].Name, Endpoint: exExporters[0].Endpoint}}}
	bare.applyExporterDefaults()
	if got, want := marshal(exExporters[0]), marshal(bare.Exporters[0]); got != want {
		t.Errorf("example exporter differs from exporter defaults:\n--- example\n%s\n--- default\n%s", got, want)
	}
}

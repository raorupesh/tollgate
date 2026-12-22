package main

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestVersionFlag(t *testing.T) {
	var out, errOut bytes.Buffer
	if code := run([]string{"-version"}, &out, &errOut); code != 0 {
		t.Fatalf("exit %d: %s", code, errOut.String())
	}
	if !strings.HasPrefix(out.String(), "tollgate ") {
		t.Fatalf("unexpected output %q", out.String())
	}
}

func TestValidateFlag(t *testing.T) {
	dir := t.TempDir()
	good := filepath.Join(dir, "good.yaml")
	bad := filepath.Join(dir, "bad.yaml")
	_ = os.WriteFile(good, []byte("exporters:\n  - name: a\n    endpoint: http://localhost:4318/v1/traces\n"), 0o600)
	_ = os.WriteFile(bad, []byte("sampling:\n  probability: 3\n"), 0o600)

	var out, errOut bytes.Buffer
	if code := run([]string{"-config", good, "-validate"}, &out, &errOut); code != 0 {
		t.Fatalf("good config: exit %d: %s", code, errOut.String())
	}
	out.Reset()
	errOut.Reset()
	if code := run([]string{"-config", bad, "-validate"}, &out, &errOut); code != 1 {
		t.Fatalf("bad config: exit %d", code)
	}
	if !strings.Contains(errOut.String(), "probability") {
		t.Errorf("error output should explain the problem: %q", errOut.String())
	}
	if code := run([]string{"-config", filepath.Join(dir, "missing.yaml"), "-validate"}, &out, &errOut); code != 1 {
		t.Fatalf("missing config: exit %d", code)
	}
}

func TestUnknownFlag(t *testing.T) {
	var out, errOut bytes.Buffer
	if code := run([]string{"-nope"}, &out, &errOut); code != 2 {
		t.Fatalf("exit %d", code)
	}
}

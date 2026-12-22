package auth

import (
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/raorupesh/tollgate/internal/config"
)

func TestAuthenticate(t *testing.T) {
	t.Setenv("TOK_A", "alpha-token")
	file := filepath.Join(t.TempDir(), "tok")
	if err := os.WriteFile(file, []byte("bravo-token\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	a, err := New(config.AuthConfig{Enabled: true, Tokens: []config.TokenConfig{
		{Tenant: "a", TokenEnv: "TOK_A"},
		{Tenant: "b", TokenFile: file},
		{Tenant: "c", TokenSHA256: HashToken("charlie-token")},
	}})
	if err != nil {
		t.Fatal(err)
	}
	for header, want := range map[string]string{
		"Bearer alpha-token":   "a",
		"bearer bravo-token":   "b",
		"BEARER charlie-token": "c",
	} {
		got, err := a.Authenticate(header)
		if err != nil || got != want {
			t.Errorf("Authenticate(%q) = %q, %v; want %q", header, got, err, want)
		}
	}
	for _, bad := range []string{"", "Bearer", "Bearer ", "Basic alpha-token", "Bearer wrong", "alpha-token"} {
		if _, err := a.Authenticate(bad); !errors.Is(err, ErrUnauthenticated) {
			t.Errorf("Authenticate(%q) should fail, got %v", bad, err)
		}
	}
}

func TestDisabledReturnsDefaultTenant(t *testing.T) {
	a, err := New(config.AuthConfig{})
	if err != nil {
		t.Fatal(err)
	}
	if got, err := a.Authenticate(""); err != nil || got != DefaultTenant {
		t.Fatalf("got %q, %v", got, err)
	}
}

func TestMissingSecretFailsStartup(t *testing.T) {
	_, err := New(config.AuthConfig{Enabled: true, Tokens: []config.TokenConfig{{Tenant: "a", TokenEnv: "TOLLGATE_TEST_UNSET_VAR"}}})
	if err == nil {
		t.Fatal("expected error for unset token env var")
	}
	t.Setenv("DUP1", "same")
	t.Setenv("DUP2", "same")
	_, err = New(config.AuthConfig{Enabled: true, Tokens: []config.TokenConfig{{Tenant: "a", TokenEnv: "DUP1"}, {Tenant: "b", TokenEnv: "DUP2"}}})
	if err == nil {
		t.Fatal("expected error for duplicate token")
	}
}

// Package auth authenticates OTLP clients with bearer tokens and maps each
// token to a tenant.
package auth

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"strings"

	"github.com/raorupesh/tollgate/internal/config"
)

// DefaultTenant is used when authentication is disabled.
const DefaultTenant = "default"

// ErrUnauthenticated is returned for a missing, malformed or unknown token.
var ErrUnauthenticated = errors.New("missing or invalid bearer token")

// Authenticator validates bearer tokens.
//
// Only SHA-256 digests of tokens are kept in memory. Lookup hashes the
// presented token and indexes a map by digest: map lookup time can depend
// on the digest, but learning bits of a SHA-256 digest does not help an
// attacker find a token (preimage resistance), and nothing depends on the
// plaintext length. This is the same construction used for API-key stores.
type Authenticator struct {
	enabled bool
	tokens  map[[sha256.Size]byte]string
}

// New builds an Authenticator from config, reading token_env/token_file
// sources. It fails if any configured source is empty or unreadable, so a
// missing secret is a startup error rather than an open gateway.
func New(cfg config.AuthConfig) (*Authenticator, error) {
	a := &Authenticator{enabled: cfg.Enabled, tokens: map[[sha256.Size]byte]string{}}
	if !cfg.Enabled {
		return a, nil
	}
	for i, t := range cfg.Tokens {
		var digest [sha256.Size]byte
		switch {
		case t.TokenSHA256 != "":
			b, err := hex.DecodeString(t.TokenSHA256)
			if err != nil || len(b) != sha256.Size {
				return nil, fmt.Errorf("auth.tokens[%d]: invalid token_sha256", i)
			}
			copy(digest[:], b)
		case t.TokenEnv != "":
			v := strings.TrimSpace(os.Getenv(t.TokenEnv))
			if v == "" {
				return nil, fmt.Errorf("auth.tokens[%d]: environment variable %s is empty or unset", i, t.TokenEnv)
			}
			digest = sha256.Sum256([]byte(v))
		case t.TokenFile != "":
			b, err := os.ReadFile(t.TokenFile)
			if err != nil {
				return nil, fmt.Errorf("auth.tokens[%d]: read token_file: %w", i, err)
			}
			v := strings.TrimSpace(string(b))
			if v == "" {
				return nil, fmt.Errorf("auth.tokens[%d]: token_file %s is empty", i, t.TokenFile)
			}
			digest = sha256.Sum256([]byte(v))
		default:
			return nil, fmt.Errorf("auth.tokens[%d]: no token source", i)
		}
		if prev, dup := a.tokens[digest]; dup {
			return nil, fmt.Errorf("auth.tokens[%d]: same token already assigned to tenant %q", i, prev)
		}
		a.tokens[digest] = t.Tenant
	}
	return a, nil
}

// Enabled reports whether authentication is enforced.
func (a *Authenticator) Enabled() bool { return a.enabled }

// Tenants returns the configured tenant names (used to pre-bound metric labels).
func (a *Authenticator) Tenants() []string {
	seen := map[string]bool{}
	out := []string{}
	for _, t := range a.tokens {
		if !seen[t] {
			seen[t] = true
			out = append(out, t)
		}
	}
	return out
}

// Authenticate validates an Authorization header value ("Bearer <token>")
// and returns the tenant. When auth is disabled it returns DefaultTenant.
func (a *Authenticator) Authenticate(header string) (string, error) {
	if !a.enabled {
		return DefaultTenant, nil
	}
	token, ok := ParseBearer(header)
	if !ok {
		return "", ErrUnauthenticated
	}
	tenant, ok := a.tokens[sha256.Sum256([]byte(token))]
	if !ok {
		return "", ErrUnauthenticated
	}
	return tenant, nil
}

// ParseBearer extracts the token from "Bearer <token>" (scheme is
// case-insensitive per RFC 7235).
func ParseBearer(header string) (string, bool) {
	const prefix = "bearer "
	if len(header) <= len(prefix) || !strings.EqualFold(header[:len(prefix)], prefix) {
		return "", false
	}
	token := strings.TrimSpace(header[len(prefix):])
	if token == "" || len(token) > 4096 {
		return "", false
	}
	return token, true
}

// HashToken returns the hex SHA-256 of a token, for token_sha256 configs.
func HashToken(token string) string {
	sum := sha256.Sum256([]byte(token))
	return hex.EncodeToString(sum[:])
}

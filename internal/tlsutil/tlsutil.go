// Package tlsutil builds crypto/tls configs from Tollgate config.
package tlsutil

import (
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"os"
	"sync"
	"time"

	"github.com/raorupesh/tollgate/internal/config"
)

// ServerConfig returns a TLS config for a listener, or nil if TLS is off.
// Certificates are re-read when the files change (checked at most every
// 30s), so cert rotation does not need a restart.
func ServerConfig(c config.TLSServerConfig) (*tls.Config, error) {
	if !c.Enabled() {
		return nil, nil
	}
	loader := &certLoader{certFile: c.CertFile, keyFile: c.KeyFile}
	if _, err := loader.get(); err != nil {
		return nil, err
	}
	cfg := &tls.Config{
		MinVersion: tls.VersionTLS12,
		GetCertificate: func(*tls.ClientHelloInfo) (*tls.Certificate, error) {
			return loader.get()
		},
	}
	if c.MinVersion == "1.3" {
		cfg.MinVersion = tls.VersionTLS13
	}
	if c.ClientCAFile != "" {
		pool, err := loadPool(c.ClientCAFile)
		if err != nil {
			return nil, err
		}
		cfg.ClientCAs = pool
		cfg.ClientAuth = tls.RequireAndVerifyClientCert
	}
	return cfg, nil
}

// ClientConfig returns a TLS config for connections to a backend.
func ClientConfig(c config.TLSClientConfig) (*tls.Config, error) {
	cfg := &tls.Config{
		MinVersion:         tls.VersionTLS12,
		ServerName:         c.ServerName,
		InsecureSkipVerify: c.InsecureSkipVerify, //nolint:gosec // explicit opt-in, warned at startup
	}
	if c.CAFile != "" {
		pool, err := loadPool(c.CAFile)
		if err != nil {
			return nil, err
		}
		cfg.RootCAs = pool
	}
	if c.CertFile != "" {
		cert, err := tls.LoadX509KeyPair(c.CertFile, c.KeyFile)
		if err != nil {
			return nil, fmt.Errorf("tls: load client certificate: %w", err)
		}
		cfg.Certificates = []tls.Certificate{cert}
	}
	return cfg, nil
}

func loadPool(file string) (*x509.CertPool, error) {
	pem, err := os.ReadFile(file) //nolint:gosec // operator-supplied path
	if err != nil {
		return nil, fmt.Errorf("tls: read CA file: %w", err)
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(pem) {
		return nil, errors.New("tls: CA file contains no PEM certificates")
	}
	return pool, nil
}

type certLoader struct {
	certFile, keyFile string
	mu                sync.Mutex
	cert              *tls.Certificate
	checked           time.Time
	modCert, modKey   time.Time
}

func (l *certLoader) get() (*tls.Certificate, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.cert != nil && time.Since(l.checked) < 30*time.Second {
		return l.cert, nil
	}
	l.checked = time.Now()
	ci, err1 := os.Stat(l.certFile)
	ki, err2 := os.Stat(l.keyFile)
	if l.cert != nil && err1 == nil && err2 == nil && ci.ModTime().Equal(l.modCert) && ki.ModTime().Equal(l.modKey) {
		return l.cert, nil
	}
	cert, err := tls.LoadX509KeyPair(l.certFile, l.keyFile)
	if err != nil {
		if l.cert != nil {
			return l.cert, nil // keep serving the last good certificate
		}
		return nil, fmt.Errorf("tls: load server certificate: %w", err)
	}
	l.cert = &cert
	if err1 == nil && err2 == nil {
		l.modCert, l.modKey = ci.ModTime(), ki.ModTime()
	}
	return l.cert, nil
}

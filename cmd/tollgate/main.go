// Command tollgate runs the Tollgate OTLP trace gateway.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"runtime/debug"
	"syscall"

	"github.com/raorupesh/tollgate/internal/app"
	"github.com/raorupesh/tollgate/internal/auth"
	"github.com/raorupesh/tollgate/internal/config"
	"github.com/raorupesh/tollgate/internal/telemetry"
)

// version is set at build time with -ldflags "-X main.version=...".
var version = ""

func main() {
	os.Exit(run(os.Args[1:], os.Stdout, os.Stderr))
}

func run(args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("tollgate", flag.ContinueOnError)
	fs.SetOutput(stderr)
	cfgPath := fs.String("config", envOr("TOLLGATE_CONFIG", "tollgate.yaml"), "path to the YAML config file (env TOLLGATE_CONFIG)")
	validate := fs.Bool("validate", false, "validate the config file and exit")
	showVersion := fs.Bool("version", false, "print the version and exit")
	hashToken := fs.Bool("hash-token", false, "read a token from stdin and print its SHA-256 for auth.tokens[].token_sha256")
	noReload := fs.Bool("no-reload", false, "disable config hot reload")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		return 2
	}

	v := resolveVersion()
	switch {
	case *showVersion:
		fmt.Fprintln(stdout, "tollgate", v)
		return 0
	case *hashToken:
		var tok string
		if _, err := fmt.Fscanln(os.Stdin, &tok); err != nil || tok == "" {
			fmt.Fprintln(stderr, "error: expected a token on stdin")
			return 2
		}
		fmt.Fprintln(stdout, auth.HashToken(tok))
		return 0
	}

	cfg, err := config.Load(*cfgPath)
	if err != nil {
		fmt.Fprintf(stderr, "invalid configuration:\n%v\n", err)
		return 1
	}
	if *validate {
		fmt.Fprintln(stdout, "configuration is valid")
		return 0
	}

	logger := telemetry.NewLogger(stderr, cfg.Log.Level, cfg.Log.Format)
	opts := app.Options{Version: v, Logger: logger}
	if !*noReload {
		opts.ConfigPath = *cfgPath
	}
	a, err := app.New(cfg, opts)
	if err != nil {
		logger.Error("startup failed", "error", err)
		return 1
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := a.Run(ctx); err != nil {
		logger.Error("shutdown finished with errors", "error", err)
		return 1
	}
	return 0
}

func envOr(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

func resolveVersion() string {
	if version != "" {
		return version
	}
	if bi, ok := debug.ReadBuildInfo(); ok && bi.Main.Version != "" && bi.Main.Version != "(devel)" {
		return bi.Main.Version
	}
	return "dev"
}

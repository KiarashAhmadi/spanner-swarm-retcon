// Command portal serves the Store Support Portal SPA and reverse-proxies
// an allowlisted set of authenticated API requests to the support controller.
package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintf(os.Stderr, "portal: %v\n", err)
		os.Exit(1)
	}
}

func run() error {
	cfg, err := LoadConfigFromEnv()
	if err != nil {
		return err
	}

	var deps ServerDeps
	if cfg.AuthMode == AuthModeIAP {
		validator, err := NewIAPValidator(cfg.IAPAudience, nil)
		if err != nil {
			return err
		}
		deps.IAPValidator = validator
	}
	if cfg.CoordinatorAuth == CoordinatorAuthOIDC {
		tokens, err := NewOIDCTokenProvider(cfg.ControllerURL.String())
		if err != nil {
			return err
		}
		deps.TokenProvider = tokens
	}

	handler, err := NewServer(cfg, deps)
	if err != nil {
		return err
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	httpServer := &http.Server{
		Addr:              ":" + cfg.Port,
		Handler:           handler,
		ReadHeaderTimeout: 10 * time.Second,
		IdleTimeout:       120 * time.Second,
	}

	errCh := make(chan error, 1)
	go func() {
		log.Printf(
			"portal: listening on :%s upstream=%s auth=%s upstream_auth=%s static_dir=%s",
			cfg.Port,
			cfg.ControllerURL.String(),
			cfg.AuthMode,
			cfg.CoordinatorAuth,
			cfg.StaticDir,
		)
		if err := httpServer.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
		}
		close(errCh)
	}()

	select {
	case err := <-errCh:
		return err
	case <-ctx.Done():
		log.Printf("portal: shutting down")
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		return httpServer.Shutdown(shutdownCtx)
	}
}

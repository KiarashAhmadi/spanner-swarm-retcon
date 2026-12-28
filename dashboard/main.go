// Command dashboard serves the Retcon operator dashboard SPA and reverse-proxies
// authenticated API requests to the Retcon recovery coordinator.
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
		fmt.Fprintf(os.Stderr, "dashboard: %v\n", err)
		os.Exit(1)
	}
}

func run() error {
	cfg, err := LoadConfigFromEnv()
	if err != nil {
		return err
	}

	upstreamURL := cfg.CoordinatorURL
	if cfg.AppMode == AppModeSupport {
		upstreamURL = cfg.ControllerURL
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
		tokens, err := NewOIDCTokenProvider(upstreamURL.String())
		if err != nil {
			return err
		}
		deps.TokenProvider = tokens
	}

	var handler http.Handler
	if cfg.AppMode == AppModeSupport {
		handler, err = NewSupportServer(cfg, deps)
	} else {
		handler, err = NewServer(cfg, deps)
	}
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
			"dashboard: listening on :%s mode=%s upstream=%s auth=%s upstream_auth=%s static_dir=%s",
			cfg.Port,
			cfg.AppMode,
			upstreamURL.String(),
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
		log.Printf("dashboard: shutting down")
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		return httpServer.Shutdown(shutdownCtx)
	}
}

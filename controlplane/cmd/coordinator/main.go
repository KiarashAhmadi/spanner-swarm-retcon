// Command coordinator runs the stateless Retcon recovery coordinator service
// (live containment, surgical resolution, replay, and multi-database routing).
package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/api"
	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/registry"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintf(os.Stderr, "coordinator: %v\n", err)
		os.Exit(1)
	}
}

func run() error {
	entries, err := registry.LoadFromEnv()
	if err != nil {
		return err
	}

	port := strings.TrimSpace(os.Getenv("PORT"))
	if port == "" {
		port = "8080"
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	reg, err := registry.Open(ctx, entries)
	if err != nil {
		return err
	}
	defer reg.Close()

	srv, err := api.NewMultiServerFromRegistry(reg)
	if err != nil {
		return err
	}

	// Resume any incomplete incidents (FLAGGED, CONTAINING, RESOLVING) across
	// every registered database on startup (I8).
	resumeRes, err := srv.Resume(ctx)
	if err != nil {
		return fmt.Errorf("startup resume failed: %w", err)
	}
	for _, id := range srv.DatabaseIDs() {
		dbRes := resumeRes.Databases[id]
		if dbRes == nil {
			continue
		}
		if len(dbRes.Errors) > 0 {
			log.Printf("coordinator: startup resume db=%s completed with errors: resumed=%v errors=%v", id, dbRes.Resumed, dbRes.Errors)
		} else if len(dbRes.Resumed) > 0 {
			log.Printf("coordinator: startup resumed db=%s incidents: contained=%v resolved=%v", id, dbRes.Contained, dbRes.Resolved)
		}
	}

	httpServer := &http.Server{
		Addr:              ":" + port,
		Handler:           srv,
		ReadHeaderTimeout: 10 * time.Second,
	}

	errCh := make(chan error, 1)
	go func() {
		log.Printf("coordinator: listening on :%s (databases=%v default=%s)", port, srv.DatabaseIDs(), srv.DefaultID())
		if err := httpServer.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
		}
		close(errCh)
	}()

	select {
	case err := <-errCh:
		return err
	case <-ctx.Done():
		log.Printf("coordinator: shutting down")
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		return httpServer.Shutdown(shutdownCtx)
	}
}

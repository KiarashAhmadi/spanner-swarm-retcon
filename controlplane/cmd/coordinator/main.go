// Command coordinator runs the stateless Retcon recovery coordinator service
// (live containment, surgical resolution, and replay).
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

	"cloud.google.com/go/spanner"

	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/api"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintf(os.Stderr, "coordinator: %v\n", err)
		os.Exit(1)
	}
}

func run() error {
	project := strings.TrimSpace(os.Getenv("RETCON_SPANNER_PROJECT"))
	instance := strings.TrimSpace(os.Getenv("RETCON_SPANNER_INSTANCE"))
	database := strings.TrimSpace(os.Getenv("RETCON_DATABASE"))
	var missing []string
	if project == "" {
		missing = append(missing, "RETCON_SPANNER_PROJECT")
	}
	if instance == "" {
		missing = append(missing, "RETCON_SPANNER_INSTANCE")
	}
	if database == "" {
		missing = append(missing, "RETCON_DATABASE")
	}
	if len(missing) > 0 {
		return fmt.Errorf("missing required env var(s): %s", strings.Join(missing, ", "))
	}

	port := strings.TrimSpace(os.Getenv("PORT"))
	if port == "" {
		port = "8080"
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	dbPath := fmt.Sprintf("projects/%s/instances/%s/databases/%s", project, instance, database)
	client, err := spanner.NewClient(ctx, dbPath)
	if err != nil {
		return fmt.Errorf("open spanner client %s: %w", dbPath, err)
	}
	defer client.Close()

	srv := api.NewServer(client)

	// Resume any incomplete incidents (FLAGGED, CONTAINING, RESOLVING) on startup (I8).
	resumeRes, err := srv.Resume(ctx)
	if err != nil {
		return fmt.Errorf("startup resume failed: %w", err)
	}
	if len(resumeRes.Errors) > 0 {
		log.Printf("coordinator: startup resume completed with errors: resumed=%v errors=%v", resumeRes.Resumed, resumeRes.Errors)
	} else if len(resumeRes.Resumed) > 0 {
		log.Printf("coordinator: startup resumed incidents: contained=%v resolved=%v", resumeRes.Contained, resumeRes.Resolved)
	}

	httpServer := &http.Server{
		Addr:              ":" + port,
		Handler:           srv,
		ReadHeaderTimeout: 10 * time.Second,
	}

	errCh := make(chan error, 1)
	go func() {
		log.Printf("coordinator: listening on :%s", port)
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

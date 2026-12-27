// Command withdb creates a temporary Cloud Spanner database with Retcon
// migrations applied, exports RETCON_TEST_DATABASE (and optionally
// RETCON_TEST_DATABASE_B when --secondary is set), runs a command, and always
// drops all temporary databases on exit, failure, SIGINT, or SIGTERM.
package main

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/exec"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/migrate"
)

const (
	createRetryInterval = 5 * time.Second
	createRetryTimeout  = 5 * time.Minute
	dropTimeout         = 2 * time.Minute
)

func main() {
	os.Exit(run(os.Args[1:]))
}

const usageLine = "usage: withdb [--secondary] [--extra-ddl <path>]... -- <command> [args...]"

type stringSliceFlag []string

func (s *stringSliceFlag) String() string {
	return strings.Join(*s, ",")
}

func (s *stringSliceFlag) Set(val string) error {
	if strings.TrimSpace(val) == "" {
		return errors.New("extra-ddl path must not be empty")
	}
	*s = append(*s, val)
	return nil
}

type parsedOptions struct {
	secondary bool
	extraDDL  []string
	cmdArgs   []string
}

func parseArgs(args []string) (parsedOptions, error) {
	fs := flag.NewFlagSet("withdb", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	var extra stringSliceFlag
	var secondary bool
	fs.BoolVar(&secondary, "secondary", false, "also create a second temporary database exported as RETCON_TEST_DATABASE_B")
	fs.Var(&extra, "extra-ddl", "additional DDL file or directory to apply after core migrations (repeatable)")
	if err := fs.Parse(args); err != nil {
		return parsedOptions{}, err
	}
	cmdArgs := fs.Args()
	if len(cmdArgs) == 0 {
		return parsedOptions{}, errors.New("missing command")
	}
	return parsedOptions{
		secondary: secondary,
		extraDDL:  extra,
		cmdArgs:   cmdArgs,
	}, nil
}

func run(args []string) int {
	opts, err := parseArgs(args)
	if err != nil {
		fmt.Fprintln(os.Stderr, usageLine)
		return 2
	}

	project := strings.TrimSpace(os.Getenv("RETCON_SPANNER_PROJECT"))
	instance := strings.TrimSpace(os.Getenv("RETCON_SPANNER_INSTANCE"))
	var missing []string
	if project == "" {
		missing = append(missing, "RETCON_SPANNER_PROJECT")
	}
	if instance == "" {
		missing = append(missing, "RETCON_SPANNER_INSTANCE")
	}
	if len(missing) > 0 {
		fmt.Fprintf(os.Stderr, "withdb: missing required env var(s): %s\n", strings.Join(missing, ", "))
		return 2
	}

	dbID, err := randomDBID()
	if err != nil {
		fmt.Fprintf(os.Stderr, "withdb: generate database ID: %v\n", err)
		return 1
	}

	var dbIDB string
	if opts.secondary {
		for {
			dbIDB, err = randomDBID()
			if err != nil {
				fmt.Fprintf(os.Stderr, "withdb: generate secondary database ID: %v\n", err)
				return 1
			}
			if dbIDB != dbID {
				break
			}
		}
	}

	sigCh := make(chan os.Signal, 2)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	defer signal.Stop(sigCh)

	if ok := createTempDatabase(project, instance, dbID, opts.extraDDL, sigCh); !ok {
		return 1
	}
	defer dropDatabase(project, instance, dbID)

	if opts.secondary {
		if ok := createTempDatabase(project, instance, dbIDB, opts.extraDDL, sigCh); !ok {
			return 1
		}
		defer dropDatabase(project, instance, dbIDB)
	}

	cmd := exec.Command(opts.cmdArgs[0], opts.cmdArgs[1:]...)
	cmd.Stdin = os.Stdin
	cmd.Stdout = os.Stdout
	cmd.Stderr = os.Stderr
	env := setEnv(os.Environ(), "RETCON_TEST_DATABASE", dbID)
	if opts.secondary {
		env = setEnv(env, "RETCON_TEST_DATABASE_B", dbIDB)
	}
	cmd.Env = env

	if err := cmd.Start(); err != nil {
		fmt.Fprintf(os.Stderr, "withdb: start %q: %v\n", opts.cmdArgs[0], err)
		return 1
	}

	waitCh := make(chan error, 1)
	go func() {
		waitCh <- cmd.Wait()
	}()

	var waitErr error
	select {
	case waitErr = <-waitCh:
	case sig := <-sigCh:
		if opts.secondary {
			fmt.Fprintf(os.Stderr, "withdb: received %s, terminating child and dropping %s and %s...\n", sig, dbID, dbIDB)
		} else {
			fmt.Fprintf(os.Stderr, "withdb: received %s, terminating child and dropping %s...\n", sig, dbID)
		}
		_ = cmd.Process.Signal(sig)
		select {
		case waitErr = <-waitCh:
		case <-time.After(15 * time.Second):
			_ = cmd.Process.Kill()
			waitErr = <-waitCh
		}
	}

	if waitErr != nil {
		var exitErr *exec.ExitError
		if errors.As(waitErr, &exitErr) {
			return exitErr.ExitCode()
		}
		fmt.Fprintf(os.Stderr, "withdb: wait error: %v\n", waitErr)
		return 1
	}
	return 0
}

func createTempDatabase(project, instance, dbID string, extraDDL []string, sigCh <-chan os.Signal) bool {
	createCtx, cancelCreate := context.WithTimeout(context.Background(), createRetryTimeout)
	createDone := make(chan struct{})
	watcherDone := make(chan struct{})
	var createSig os.Signal
	go func() {
		defer close(watcherDone)
		select {
		case sig := <-sigCh:
			createSig = sig
			fmt.Fprintf(os.Stderr, "withdb: received %s during database creation, cancelling...\n", sig)
			cancelCreate()
		case <-createDone:
		}
	}()

	fmt.Fprintf(os.Stderr, "withdb: creating temporary database %s...\n", dbID)
	created, err := createWithLimitRetry(createCtx, project, instance, dbID, extraDDL)
	close(createDone)
	<-watcherDone
	cancelCreate()
	if err != nil || createSig != nil {
		if created {
			dropDatabase(project, instance, dbID)
		}
		if err != nil {
			fmt.Fprintf(os.Stderr, "withdb: create database %s failed: %v\n", dbID, err)
		}
		return false
	}
	return true
}

func randomDBID() (string, error) {
	var b [8]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", err
	}
	// Prefix "rt_" + 16 hex chars = 19 chars (well within Spanner's 2..30 char limit).
	return "rt_" + hex.EncodeToString(b[:]), nil
}

func createWithLimitRetry(ctx context.Context, project, instance, dbID string, extraDDL []string) (bool, error) {
	for attempt := 1; ; attempt++ {
		err := migrate.CreateDatabaseWithExtraDDL(ctx, project, instance, dbID, "", extraDDL)
		if err == nil {
			return true, nil
		}
		if ctx.Err() != nil {
			// Best-effort cleanup in case creation completed right as context cancelled.
			return true, err
		}
		if !isLimitError(err) {
			return false, err
		}
		fmt.Fprintf(os.Stderr, "withdb: instance at database/queue limit (attempt %d), retrying in %s: %v\n",
			attempt, createRetryInterval, err)
		select {
		case <-time.After(createRetryInterval):
		case <-ctx.Done():
			return false, fmt.Errorf("timed out waiting for database slot: %w", err)
		}
	}
}

func grpcCode(err error) (codes.Code, bool) {
	if st, ok := status.FromError(err); ok {
		return st.Code(), true
	}
	var grpcStatus interface{ GRPCStatus() *status.Status }
	if errors.As(err, &grpcStatus) {
		return grpcStatus.GRPCStatus().Code(), true
	}
	return codes.Unknown, false
}

func isLimitError(err error) bool {
	if code, ok := grpcCode(err); ok && code == codes.ResourceExhausted {
		return true
	}
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "resourceexhausted") ||
		strings.Contains(msg, "too many databases") ||
		strings.Contains(msg, "database limit") ||
		strings.Contains(msg, "queue limit") ||
		strings.Contains(msg, "quota")
}

func isNotFoundError(err error) bool {
	code, ok := grpcCode(err)
	return ok && code == codes.NotFound
}

func dropDatabase(project, instance, dbID string) {
	ctx, cancel := context.WithTimeout(context.Background(), dropTimeout)
	defer cancel()
	fmt.Fprintf(os.Stderr, "withdb: dropping temporary database %s...\n", dbID)
	if err := migrate.DropDatabase(ctx, project, instance, dbID); err != nil {
		if isNotFoundError(err) {
			return
		}
		fmt.Fprintf(os.Stderr, "withdb: warning: failed to drop %s: %v\n", dbID, err)
	}
}

func setEnv(env []string, key, val string) []string {
	prefix := key + "="
	out := make([]string, 0, len(env)+1)
	replaced := false
	for _, entry := range env {
		if strings.HasPrefix(entry, prefix) {
			out = append(out, prefix+val)
			replaced = true
		} else {
			out = append(out, entry)
		}
	}
	if !replaced {
		out = append(out, prefix+val)
	}
	return out
}

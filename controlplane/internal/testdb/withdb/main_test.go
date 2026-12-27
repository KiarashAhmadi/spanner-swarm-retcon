package main

import (
	"fmt"
	"reflect"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestWrappedGRPCErrors(t *testing.T) {
	wrappedNotFound := fmt.Errorf("drop database foo: %w", status.Error(codes.NotFound, "not found"))
	if !isNotFoundError(wrappedNotFound) {
		t.Fatal("expected wrapped NotFound error to be detected by isNotFoundError")
	}

	wrappedLimit := fmt.Errorf("create database foo: %w", status.Error(codes.ResourceExhausted, "too many databases"))
	if !isLimitError(wrappedLimit) {
		t.Fatal("expected wrapped ResourceExhausted error to be detected by isLimitError")
	}

	other := fmt.Errorf("other: %w", status.Error(codes.InvalidArgument, "bad request"))
	if isNotFoundError(other) || isLimitError(other) {
		t.Fatal("expected InvalidArgument not to match NotFound or limit errors")
	}
}

func TestParseArgsExtraDDLAndSecondary(t *testing.T) {
	opts, err := parseArgs([]string{"--", "go", "test", "./..."})
	if err != nil {
		t.Fatalf("parseArgs basic: %v", err)
	}
	if opts.secondary {
		t.Fatal("secondary = true, want false")
	}
	if len(opts.extraDDL) != 0 {
		t.Fatalf("extra = %v, want empty", opts.extraDDL)
	}
	if !reflect.DeepEqual(opts.cmdArgs, []string{"go", "test", "./..."}) {
		t.Fatalf("cmd = %v, want [go test ./...]", opts.cmdArgs)
	}

	opts, err = parseArgs([]string{"--secondary", "--extra-ddl", "a.sql", "--extra-ddl=dir/b", "--", "pytest", "--secondary", "--extra-ddl", "ignored"})
	if err != nil {
		t.Fatalf("parseArgs secondary + repeatable extra-ddl: %v", err)
	}
	if !opts.secondary {
		t.Fatal("secondary = false, want true")
	}
	if !reflect.DeepEqual(opts.extraDDL, []string{"a.sql", "dir/b"}) {
		t.Fatalf("extra = %v, want [a.sql dir/b]", opts.extraDDL)
	}
	if !reflect.DeepEqual(opts.cmdArgs, []string{"pytest", "--secondary", "--extra-ddl", "ignored"}) {
		t.Fatalf("cmd = %v, want [pytest --secondary --extra-ddl ignored]", opts.cmdArgs)
	}

	for _, bad := range [][]string{
		nil,
		{"--"},
		{"--secondary"},
		{"--secondary", "--"},
		{"--extra-ddl", "a.sql"},
		{"--extra-ddl", "a.sql", "--"},
		{"--extra-ddl", "   ", "--", "echo", "hi"},
		{"--unknown-flag", "--", "echo", "hi"},
	} {
		if _, err := parseArgs(bad); err == nil {
			t.Errorf("parseArgs(%v) succeeded, want error", bad)
		}
	}
}

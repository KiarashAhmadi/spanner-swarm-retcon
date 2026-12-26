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

func TestParseArgsExtraDDL(t *testing.T) {
	extra, cmd, err := parseArgs([]string{"--", "go", "test", "./..."})
	if err != nil {
		t.Fatalf("parseArgs basic: %v", err)
	}
	if len(extra) != 0 {
		t.Fatalf("extra = %v, want empty", extra)
	}
	if !reflect.DeepEqual(cmd, []string{"go", "test", "./..."}) {
		t.Fatalf("cmd = %v, want [go test ./...]", cmd)
	}

	extra, cmd, err = parseArgs([]string{"--extra-ddl", "a.sql", "--extra-ddl=dir/b", "--", "pytest", "--extra-ddl", "ignored"})
	if err != nil {
		t.Fatalf("parseArgs repeatable extra-ddl: %v", err)
	}
	if !reflect.DeepEqual(extra, []string{"a.sql", "dir/b"}) {
		t.Fatalf("extra = %v, want [a.sql dir/b]", extra)
	}
	if !reflect.DeepEqual(cmd, []string{"pytest", "--extra-ddl", "ignored"}) {
		t.Fatalf("cmd = %v, want [pytest --extra-ddl ignored]", cmd)
	}

	for _, bad := range [][]string{
		nil,
		{"--"},
		{"--extra-ddl", "a.sql"},
		{"--extra-ddl", "a.sql", "--"},
		{"--extra-ddl", "   ", "--", "echo", "hi"},
		{"--unknown-flag", "--", "echo", "hi"},
	} {
		if _, _, err := parseArgs(bad); err == nil {
			t.Errorf("parseArgs(%v) succeeded, want error", bad)
		}
	}
}

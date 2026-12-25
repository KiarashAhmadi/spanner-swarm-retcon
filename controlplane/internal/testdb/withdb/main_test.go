package main

import (
	"fmt"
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

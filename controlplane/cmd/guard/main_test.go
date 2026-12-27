package main

import (
	"testing"
)

func TestParseCoordinatorURL(t *testing.T) {
	u, err := parseCoordinatorURL("https://retcon-coordinator.example.run.app/")
	if err != nil {
		t.Fatalf("valid URL failed: %v", err)
	}
	if u.String() != "https://retcon-coordinator.example.run.app" {
		t.Fatalf("got %q, want trimmed URL", u.String())
	}

	for _, bad := range []string{"", "ftp://example.com", "not-a-url", "https://"} {
		if _, err := parseCoordinatorURL(bad); err == nil {
			t.Errorf("expected error for %q", bad)
		}
	}
}

func TestBuildTokenProvider(t *testing.T) {
	localURL, _ := parseCoordinatorURL("http://127.0.0.1:8080")
	t.Setenv("CLOUD_RUN_JOB", "")
	t.Setenv("K_SERVICE", "")

	tp, label, err := buildTokenProvider(localURL, "auto", "")
	if err != nil {
		t.Fatalf("auto local failed: %v", err)
	}
	if tp != nil || label != "none" {
		t.Fatalf("expected nil/none for local http auto, got (%v, %q)", tp, label)
	}

	tp, label, err = buildTokenProvider(localURL, "none", "")
	if err != nil || tp != nil || label != "none" {
		t.Fatalf("expected nil/none for explicit none, got (%v, %q, %v)", tp, label, err)
	}

	if _, _, err := buildTokenProvider(localURL, "bogus", ""); err == nil {
		t.Fatalf("expected error for bogus auth mode")
	}
}

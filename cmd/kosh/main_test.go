package main

import (
	"strings"
	"testing"
)

func TestUsageErrorsNeverContactTheCluster(t *testing.T) {
	for _, argv := range [][]string{
		{},
		{"frobnicate"},
		{"create"},
		{"deposit", "a", "12.50"}, // money is whole paise, never a float
		{"deposit", "a", "-1"},
		{"transfer", "a", "b"},
		{"-coord", "nonsense", "balance", "a"},
	} {
		var out, errOut strings.Builder
		if code := run(argv, &out, &errOut); code != exitUsage {
			t.Errorf("%q: exit %d, want %d", argv, code, exitUsage)
		}
	}
}

func TestUnreachableClusterIsUnknownAndShowsTheKey(t *testing.T) {
	var out, errOut strings.Builder
	code := run([]string{"-coord", "c0=127.0.0.1:1", "-timeout", "200ms", "-key", "k9", "transfer", "a", "b", "5"}, &out, &errOut)
	if code != exitUnknown || !strings.Contains(errOut.String(), "retry with: -key k9") {
		t.Fatalf("exit %d, stderr %q", code, errOut.String())
	}
}

func TestKeysAreUnique(t *testing.T) {
	if a, b := newKey(), newKey(); a == b || len(a) != 32 {
		t.Fatalf("keys %q %q", a, b)
	}
}

# `cmd/kosh/main_test.go`

Tests of the client that need no cluster.

## Lines 1–7

```go
package main

import (
	"strings"
	"testing"
)

```

Package and imports.

## Lines 8–23

```go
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
```

Every malformed command line must exit 64 before any network call.

## Lines 24–31

```go

func TestUnreachableClusterIsUnknownAndShowsTheKey(t *testing.T) {
	var out, errOut strings.Builder
	code := run([]string{"-coord", "c0=127.0.0.1:1", "-timeout", "200ms", "-key", "k9", "transfer", "a", "b", "5"}, &out, &errOut)
	if code != exitUnknown || !strings.Contains(errOut.String(), "retry with: -key k9") {
		t.Fatalf("exit %d, stderr %q", code, errOut.String())
	}
}
```

Point at a port with nothing listening: the result must be "unknown" (2) and the retry hint must show the key.

## Lines 32–37

```go

func TestKeysAreUnique(t *testing.T) {
	if a, b := newKey(), newKey(); a == b || len(a) != 32 {
		t.Fatalf("keys %q %q", a, b)
	}
}
```

Two generated keys differ and are 32 characters.

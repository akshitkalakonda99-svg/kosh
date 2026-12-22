# `cmd/koshbench/main_test.go`

Tests of the load tool's pure logic.

## Lines 1–8

```go
package main

import (
	"io"
	"testing"
	"time"
)

```

Package and imports.

## Lines 9–22

```go
func TestPercentileNearestRank(t *testing.T) {
	var s []time.Duration
	for i := 1; i <= 100; i++ {
		s = append(s, time.Duration(i)*time.Millisecond)
	}
	for p, want := range map[float64]time.Duration{0: 1, 50: 50, 95: 95, 99: 99, 100: 100} {
		if got := percentile(s, p); got != want*time.Millisecond {
			t.Errorf("p%v = %v, want %vms", p, got, want)
		}
	}
	if percentile(nil, 99) != 0 {
		t.Error("empty input")
	}
}
```

Values 1–100 ms make percentiles easy to check: p50 = 50 ms, and so on. Empty input gives 0.

## Lines 23–28

```go

func TestRunRejectsBadSettings(t *testing.T) {
	if run(io.Discard, "c0=127.0.0.1:1", 0, 10, time.Second) == nil || run(io.Discard, "c0=127.0.0.1:1", 1, 1, time.Second) == nil {
		t.Fatal("accepted a setup that cannot transfer")
	}
}
```

Settings that cannot produce a transfer are rejected.

# `e2e/bench_test.go`

Checks that the load tool works against a real cluster.

## Lines 1–9

```go
package e2e

import (
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

```

Package and imports.

## Lines 10–21

```go
// A short load run: the tool must finish and find the money conserved.
func TestBenchToolAgainstCluster(t *testing.T) {
	skipShort(t)
	c := newCluster(t)
	coord := "n0=" + c.coordGRPC[0] + ",n1=" + c.coordGRPC[1] + ",n2=" + c.coordGRPC[2]
	out, err := exec.Command(filepath.Join(binDir, "koshbench"),
		"-coord", coord, "-workers", "4", "-accounts", "10", "-duration", "3s").CombinedOutput()
	t.Logf("%s", out)
	if err != nil || !strings.Contains(string(out), "invariant ok") {
		t.Fatalf("koshbench: %v\n%s", err, out)
	}
}
```

Start a cluster, run `koshbench` for 3 s with 4 workers, and require that it exits successfully and prints "invariant ok". This is a smoke test, not a performance measurement.

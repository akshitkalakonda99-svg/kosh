# `e2e/cli_test.go`

Runs the real `kosh` command against a real cluster, then checks the HTTP endpoints.

## Lines 1–11

```go
package e2e

import (
	"io"
	"net/http"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

```

Package and imports.

## Lines 12–19

```go
// The kosh binary against a real cluster, plus the health and metrics
// endpoints of the coordinator that served it.
func TestCLIAndMetrics(t *testing.T) {
	skipShort(t)
	c := newCluster(t)
	coord := "n0=" + c.coordGRPC[0] + ",n1=" + c.coordGRPC[1] + ",n2=" + c.coordGRPC[2]
	a, b := c.acct("cli-a", 0, 0), c.acct("cli-b", 0, 1)

```

Start a cluster, build the `-coord` value, and pick one account on each shard.

## Lines 20–27

```go
	kosh := func(wantExit int, wantOutput string, args ...string) {
		t.Helper()
		cmd := exec.Command(filepath.Join(binDir, "kosh"), append([]string{"-coord", coord}, args...)...)
		out, _ := cmd.CombinedOutput()
		if got := cmd.ProcessState.ExitCode(); got != wantExit || !strings.Contains(string(out), wantOutput) {
			t.Fatalf("kosh %v: exit %d output %q, want exit %d containing %q", args, got, out, wantExit, wantOutput)
		}
	}
```

A local function (closure) named `kosh`: run the program and require a given **exit code** and a piece of output.

## Lines 28–39

```go
	kosh(0, "ok:", "create", a)
	kosh(0, "ok:", "create", b)
	kosh(0, "balance 1000", "-key", "cli-dep", "deposit", a, "1000")
	kosh(0, "committed: cross shard", "-key", "cli-t1", "transfer", a, b, "250")
	kosh(0, "committed:", "-key", "cli-t1", "transfer", a, b, "250") // replay
	kosh(0, "750 paise", "balance", a)
	kosh(1, "INSUFFICIENT_FUNDS", "transfer", a, b, "99999")
	kosh(1, "refused:", "-key", "x/prepare-debit", "transfer", a, b, "1")
	kosh(1, "no such account", "balance", "nobody")
	kosh(0, "= minted 1000", "check")
	kosh(0, "active=true", "status")

```

The scenarios: create, deposit, transfer, replay, balance, then the failures (overdraft, a key containing `/` which is reserved, a missing account) which exit with code 1, then `check` and `status`.

## Lines 40–62

```go
	leader := c.waitCoordLeader(0)
	get := func(path string) string {
		t.Helper()
		r, err := http.Get("http://" + c.coordHTTP[leader] + path)
		if err != nil {
			t.Fatal(err)
		}
		defer r.Body.Close()
		body, _ := io.ReadAll(r.Body)
		if r.StatusCode != 200 {
			t.Fatalf("%s: %d %s", path, r.StatusCode, body)
		}
		return string(body)
	}
	get("/healthz")
	get("/readyz")
	m := get("/metrics")
	for _, want := range []string{`kosh_rpc_total{method="Transfer",code="OK"}`, "kosh_coordinator_active 1", "kosh_raft_is_leader 1"} {
		if !strings.Contains(m, want) {
			t.Fatalf("metrics missing %q:\n%s", want, m)
		}
	}
}
```

Find the active coordinator and fetch `/healthz`, `/readyz` and `/metrics` (all must return 200); the metrics text must contain the three expected lines.

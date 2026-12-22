# `internal/obs/obs_test.go`

Tests the three endpoints with a temporary HTTP server.

## Lines 1–10

```go
package obs

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)
```

Package and imports. `httptest` starts a real server on a random port.

## Lines 11–24

```go

func get(t *testing.T, url string) (int, string) {
	t.Helper()
	r, err := http.Get(url)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Body.Close()
	b, err := io.ReadAll(r.Body)
	if err != nil {
		t.Fatal(err)
	}
	return r.StatusCode, string(b)
}
```

`get` fetches a URL and returns status and body. `t.Helper()` makes failures point at the caller's line.

## Lines 25–58

```go

func TestEndpoints(t *testing.T) {
	m := NewMetrics()
	m.Observe("Transfer", "OK", 2*time.Second)
	m.Observe("Transfer", "OK", time.Second)
	m.Observe("Transfer", "Unavailable", 0)
	leader := ""
	s := httptest.NewServer(Handler(m, func() string { return leader }, map[string]func() float64{
		"kosh_raft_is_leader": func() float64 { return Bool(true) },
	}))
	defer s.Close()

	if code, _ := get(t, s.URL+"/healthz"); code != 200 {
		t.Fatalf("healthz %d", code)
	}
	if code, _ := get(t, s.URL+"/readyz"); code != 503 {
		t.Fatalf("readyz without a leader: %d", code)
	}
	leader = "n1"
	if code, body := get(t, s.URL+"/readyz"); code != 200 || body != "leader=n1\n" {
		t.Fatalf("readyz: %d %q", code, body)
	}
	_, body := get(t, s.URL+"/metrics")
	for _, want := range []string{
		`kosh_rpc_total{method="Transfer",code="OK"} 2`,
		`kosh_rpc_total{method="Transfer",code="Unavailable"} 1`,
		`kosh_rpc_seconds_total{method="Transfer",code="OK"} 3`,
		"kosh_raft_is_leader 1",
	} {
		if !strings.Contains(body, want) {
			t.Errorf("metrics missing %q:\n%s", want, body)
		}
	}
}
```

Record three calls, check `/healthz`, check `/readyz` is 503 without a leader and 200 with one (the closure reads the variable `leader`, so changing it changes the answer), then check exact metric lines.

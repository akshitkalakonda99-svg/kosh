package obs

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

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

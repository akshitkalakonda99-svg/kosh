// Package obs is the observability endpoint of a node: health checks and
// metrics over plain HTTP, in the Prometheus text format, using only the
// standard library.
package obs

import (
	"context"
	"fmt"
	"io"
	"log"
	"net/http"
	"sort"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/status"
)

type rpcKey struct{ method, code string }

type rpcStat struct {
	count   uint64
	seconds float64
}

// Metrics counts gRPC calls by method and result code. Safe for concurrent use.
type Metrics struct {
	mu   sync.Mutex
	rpcs map[rpcKey]rpcStat
}

func NewMetrics() *Metrics { return &Metrics{rpcs: map[rpcKey]rpcStat{}} }

// Intercept is a gRPC unary server interceptor: it wraps every call, times it
// and records the outcome.
func (m *Metrics) Intercept(ctx context.Context, req any, info *grpc.UnaryServerInfo, next grpc.UnaryHandler) (any, error) {
	start := time.Now()
	resp, err := next(ctx, req)
	m.Observe(info.FullMethod, status.Code(err).String(), time.Since(start))
	return resp, err
}

// Observe records one call.
func (m *Metrics) Observe(method, code string, d time.Duration) {
	m.mu.Lock()
	defer m.mu.Unlock()
	k := rpcKey{method, code}
	s := m.rpcs[k]
	s.count++
	s.seconds += d.Seconds()
	m.rpcs[k] = s
}

// write renders the counters and the given gauges, sorted so that output is
// stable from one scrape to the next.
func (m *Metrics) write(w io.Writer, gauges map[string]func() float64) {
	m.mu.Lock()
	keys := make([]rpcKey, 0, len(m.rpcs))
	stats := make(map[rpcKey]rpcStat, len(m.rpcs))
	for k, v := range m.rpcs {
		keys = append(keys, k)
		stats[k] = v
	}
	m.mu.Unlock() // never hold the lock while writing to a slow client

	sort.Slice(keys, func(i, j int) bool {
		if keys[i].method != keys[j].method {
			return keys[i].method < keys[j].method
		}
		return keys[i].code < keys[j].code
	})
	fmt.Fprintln(w, "# TYPE kosh_rpc_total counter")
	for _, k := range keys {
		fmt.Fprintf(w, "kosh_rpc_total{method=%q,code=%q} %d\n", k.method, k.code, stats[k].count)
	}
	fmt.Fprintln(w, "# TYPE kosh_rpc_seconds_total counter")
	for _, k := range keys {
		fmt.Fprintf(w, "kosh_rpc_seconds_total{method=%q,code=%q} %g\n", k.method, k.code, stats[k].seconds)
	}
	names := make([]string, 0, len(gauges))
	for n := range gauges {
		names = append(names, n)
	}
	sort.Strings(names)
	for _, n := range names {
		fmt.Fprintf(w, "# TYPE %s gauge\n%s %g\n", n, n, gauges[n]())
	}
}

// Handler serves:
//
//	/healthz  200 whenever the process can answer (liveness)
//	/readyz   200 only when this node knows who the leader is (readiness)
//	/metrics  counters and gauges
func Handler(m *Metrics, leader func() string, gauges map[string]func() float64) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) {
		fmt.Fprintln(w, "ok")
	})
	mux.HandleFunc("/readyz", func(w http.ResponseWriter, _ *http.Request) {
		id := leader()
		if id == "" {
			http.Error(w, "no leader", http.StatusServiceUnavailable)
			return
		}
		fmt.Fprintf(w, "leader=%s\n", id)
	})
	mux.HandleFunc("/metrics", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/plain; version=0.0.4")
		m.write(w, gauges)
	})
	return mux
}

// Serve starts the endpoint in the background. A failure to serve is logged
// but does not stop the node: losing metrics must not take down the ledger.
func Serve(addr string, m *Metrics, leader func() string, gauges map[string]func() float64) {
	srv := &http.Server{Addr: addr, Handler: Handler(m, leader, gauges), ReadHeaderTimeout: 5 * time.Second}
	go func() {
		if err := srv.ListenAndServe(); err != nil {
			log.Printf("metrics endpoint %s: %v", addr, err)
		}
	}()
}

// Bool converts a flag to the 0/1 a gauge needs.
func Bool(b bool) float64 {
	if b {
		return 1
	}
	return 0
}

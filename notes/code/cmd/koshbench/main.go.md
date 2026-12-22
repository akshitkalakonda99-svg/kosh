# `cmd/koshbench/main.go`

**Load generator**: measures speed and then checks that no money was lost.

## Lines 1–25

```go
// koshbench: load generator for a running cluster. It opens its own accounts,
// runs random transfers between them from many workers, reports throughput and
// latency, and then verifies that not a single paisa was created or lost.
//
//	koshbench -coord n0=...,n1=...,n2=... -workers 16 -duration 30s
package main

import (
	"crypto/rand"
	"encoding/hex"
	"flag"
	"fmt"
	"io"
	"math"
	mrand "math/rand/v2"
	"os"
	"slices"
	"sync"
	"time"

	"github.com/akshitkalakonda99-svg/kosh/internal/ledger"
	"github.com/akshitkalakonda99-svg/kosh/internal/replica"
	"github.com/akshitkalakonda99-svg/kosh/internal/rpc"
)

```

Usage and imports. Two random packages: `crypto/rand` for the run id, `math/rand/v2` (renamed `mrand`) for cheap random choices.

## Lines 26–38

```go
const opening = 1_000_000 // paise in every benchmark account

func main() {
	coord := flag.String("coord", "n0=localhost:8100,n1=localhost:8101,n2=localhost:8102", "coordinator replicas as id=host:port,...")
	workers := flag.Int("workers", 16, "concurrent clients")
	accounts := flag.Int("accounts", 100, "accounts to spread transfers over")
	duration := flag.Duration("duration", 15*time.Second, "how long to generate load")
	flag.Parse()
	if err := run(os.Stdout, *coord, *workers, *accounts, *duration); err != nil {
		fmt.Fprintln(os.Stderr, "koshbench:", err)
		os.Exit(1)
	}
}
```

Constant opening balance (`1_000_000`; underscores only aid reading). `main` reads flags and calls `run`.

## Lines 39–44

```go

type tally struct {
	latencies              []time.Duration // of answered transfers only
	committed, cross, fail int
}

```

`tally` holds one worker's measurements.

## Lines 45–63

```go
func run(w io.Writer, coord string, workers, accounts int, duration time.Duration) error {
	if workers < 1 || accounts < 2 {
		return fmt.Errorf("need at least 1 worker and 2 accounts")
	}
	addrs, ids, err := replica.ParsePeers(coord)
	if err != nil {
		return err
	}
	c, err := rpc.NewCoordClient(addrs, ids)
	if err != nil {
		return err
	}
	defer c.Close()

	// A random run id keeps accounts and keys apart from earlier runs.
	var b [6]byte
	rand.Read(b[:])
	runID := hex.EncodeToString(b[:])

```

Validate, build a client.

## Lines 64–76

```go
	names := make([]string, accounts)
	for i := range names {
		names[i] = fmt.Sprintf("bench-%s-%d", runID, i)
		r, err := c.CreateAccount("open-"+names[i], names[i])
		if err != nil || r.Code != ledger.CodeOK {
			return fmt.Errorf("create account: %v %v", r.Code, err)
		}
		r, err = c.Deposit("dep-"+names[i], names[i], opening)
		if err != nil || r.Code != ledger.CodeOK {
			return fmt.Errorf("deposit: %v %v", r.Code, err)
		}
	}

```

Unique run id, then create and fund the accounts. A new id each run means old data never collides.

## Lines 77–105

```go
	start := time.Now()
	deadline := start.Add(duration)
	tallies := make([]tally, workers) // one per worker: no lock needed
	var wg sync.WaitGroup
	for n := range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			t := &tallies[n]
			for i := 0; time.Now().Before(deadline); i++ {
				from := mrand.IntN(accounts)
				to := (from + 1 + mrand.IntN(accounts-1)) % accounts // never equal to from
				key := fmt.Sprintf("b-%s-%d-%d", runID, n, i)
				began := time.Now()
				o, err := c.Transfer(key, names[from], names[to], 1+mrand.Int64N(100))
				if err != nil {
					t.fail++
					continue
				}
				t.latencies = append(t.latencies, time.Since(began))
				if o.Committed {
					t.committed++
				}
				if o.CrossShard {
					t.cross++
				}
			}
		}()
	}
```

Start `workers` goroutines (`for n := range workers` counts 0…n−1). Each loops until the deadline: pick two different accounts (adding 1…n−1 and wrapping guarantees difference), send a transfer, time it. Each worker writes only its own `tally`, so no lock is needed.

## Lines 106–123

```go
	wg.Wait()
	elapsed := time.Since(start)

	var all tally
	for _, t := range tallies {
		all.latencies = append(all.latencies, t.latencies...)
		all.committed += t.committed
		all.cross += t.cross
		all.fail += t.fail
	}
	slices.Sort(all.latencies)
	n := len(all.latencies)
	fmt.Fprintf(w, "%d workers, %d accounts, %.1fs\n", workers, accounts, elapsed.Seconds())
	fmt.Fprintf(w, "answered %d (committed %d, cross-shard %d), unknown outcome %d\n", n, all.committed, all.cross, all.fail)
	fmt.Fprintf(w, "throughput %.0f transfers/s\n", float64(n)/elapsed.Seconds())
	fmt.Fprintf(w, "latency p50 %v  p95 %v  p99 %v  max %v\n",
		percentile(all.latencies, 50), percentile(all.latencies, 95), percentile(all.latencies, 99), percentile(all.latencies, 100))

```

Merge the tallies, sort latencies, print throughput and percentiles. **p99** = 99% of requests were at least this fast.

## Lines 124–145

```go
	// Money only moved between our accounts, so they must still hold exactly
	// what was deposited, and the cluster-wide invariant must hold.
	var total int64
	for _, a := range names {
		bal, found, err := c.Balance(a)
		if err != nil || !found {
			return fmt.Errorf("balance %s: %v", a, err)
		}
		total += bal
	}
	g, err := c.Check()
	if err != nil {
		return fmt.Errorf("invariant check: %w", err)
	}
	// A transfer with an unknown outcome may still be half-way through.
	if all.fail == 0 && total != int64(accounts)*opening {
		return fmt.Errorf("MONEY NOT CONSERVED: accounts hold %d, deposited %d", total, int64(accounts)*opening)
	}
	fmt.Fprintf(w, "invariant ok: balances %d + held %d + in transit %d = minted %d\n", g.Balances, g.Held, g.InTransit, g.Minted)
	return nil
}

```

Verification: the sum of our accounts must equal what we deposited (skipped if any outcome is unknown, since such a transfer may still be in flight), and the global check must pass.

## Lines 146–153

```go
// percentile uses the nearest-rank method on an ascending slice.
func percentile(sorted []time.Duration, p float64) time.Duration {
	if len(sorted) == 0 {
		return 0
	}
	i := int(math.Ceil(p/100*float64(len(sorted)))) - 1
	return sorted[max(i, 0)].Round(10 * time.Microsecond)
}
```

**Nearest-rank percentile**: with sorted values, take the element at position ceil(p% × n). Round to 10 µs for readability.

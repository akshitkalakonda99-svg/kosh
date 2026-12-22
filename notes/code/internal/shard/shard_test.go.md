# `internal/shard/shard_test.go`

Tests of the coordinator against in-memory shards: fast, and able to crash at exact steps.

## Lines 1–14

```go
package shard

import (
	"errors"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"sync"
	"testing"

	"github.com/akshitkalakonda99-svg/kosh/internal/ledger"
)

```

Package and imports.

## Lines 15–28

```go
// cluster builds n local shards and a coordinator over a shared decision log.
func cluster(t *testing.T, n int, dlog DecisionLog) ([]Applier, *Coordinator) {
	t.Helper()
	shards := make([]Applier, n)
	for i := range shards {
		shards[i] = NewLocal()
	}
	c, err := NewCoordinator(shards, dlog)
	if err != nil {
		t.Fatal(err)
	}
	return shards, c
}

```

`cluster` builds n `Local` shards and a coordinator.

## Lines 29–43

```go
// accountsOnDifferentShards finds a pair that hashes to different shards.
func pair(t *testing.T, c *Coordinator) (string, string) {
	t.Helper()
	r := c.Router()
	a := "alice"
	for i := 0; i < 1000; i++ {
		b := fmt.Sprintf("bob%d", i)
		if r.ShardOf(a) != r.ShardOf(b) {
			return a, b
		}
	}
	t.Fatal("no cross-shard pair")
	return "", ""
}

```

`pair` searches for two account names that hash to different shards, so the transfer really uses 2PC.

## Lines 44–73

```go
func open(t *testing.T, c *Coordinator, acct string, deposit int64) {
	t.Helper()
	if r, err := c.CreateAccount("open-"+acct, acct); err != nil || r.Code != ledger.CodeOK {
		t.Fatalf("create %s: %v %v", acct, r.Code, err)
	}
	if deposit > 0 {
		if r, err := c.Deposit("dep-"+acct, acct, deposit); err != nil || r.Code != ledger.CodeOK {
			t.Fatalf("deposit %s: %v %v", acct, r.Code, err)
		}
	}
}

func bal(t *testing.T, c *Coordinator, a string) int64 {
	t.Helper()
	b, ok, err := c.Balance(a)
	if err != nil || !ok {
		t.Fatalf("balance %s: ok=%v err=%v", a, ok, err)
	}
	return b
}

func mustGlobal(t *testing.T, c *Coordinator) GlobalReport {
	t.Helper()
	g, err := c.CheckGlobal()
	if err != nil {
		t.Fatalf("global invariant: %v (%+v)", err, g)
	}
	return g
}

```

Helpers: open an account, read a balance, run the global check.

## Lines 74–91

```go
func TestRouterIsStableAndSpreads(t *testing.T) {
	r := NewRouter(4)
	counts := make([]int, 4)
	for i := 0; i < 4000; i++ {
		id := fmt.Sprintf("acct-%d", i)
		s := r.ShardOf(id)
		if s != r.ShardOf(id) {
			t.Fatal("not stable")
		}
		counts[s]++
	}
	for i, n := range counts {
		if n < 700 || n > 1300 {
			t.Fatalf("shard %d got %d of 4000 accounts: poor spread %v", i, n, counts)
		}
	}
}

```

The router is stable and spreads 4000 accounts reasonably evenly over 4 shards.

## Lines 92–110

```go
func TestCrossShardTransferCommits(t *testing.T) {
	_, c := cluster(t, 3, &MemLog{})
	a, b := pair(t, c)
	open(t, c, a, 10_000)
	open(t, c, b, 0)

	out, err := c.Transfer("t1", a, b, 2_500)
	if err != nil || !out.Committed || !out.CrossShard {
		t.Fatalf("got %+v %v", out, err)
	}
	if bal(t, c, a) != 7_500 || bal(t, c, b) != 2_500 {
		t.Fatalf("balances a=%d b=%d", bal(t, c, a), bal(t, c, b))
	}
	g := mustGlobal(t, c)
	if g.Balances != 10_000 || g.Held != 0 || g.InTransit != 0 || g.Unfinished != 0 {
		t.Fatalf("%+v", g)
	}
}

```

Happy path cross-shard commit.

## Lines 111–132

```go
func TestCrossShardTransferIsIdempotent(t *testing.T) {
	_, c := cluster(t, 3, &MemLog{})
	a, b := pair(t, c)
	open(t, c, a, 10_000)
	open(t, c, b, 0)
	for i := 0; i < 5; i++ {
		out, err := c.Transfer("t1", a, b, 1_000)
		if err != nil || !out.Committed {
			t.Fatalf("attempt %d: %+v %v", i, out, err)
		}
	}
	if bal(t, c, b) != 1_000 || bal(t, c, a) != 9_000 {
		t.Fatalf("applied more than once: a=%d b=%d", bal(t, c, a), bal(t, c, b))
	}
	// Same key, different request: refused, nothing moves.
	out, _ := c.Transfer("t1", a, b, 2_000)
	if out.Code != ledger.CodeKeyReuse || bal(t, c, b) != 1_000 {
		t.Fatalf("key reuse not rejected: %+v", out)
	}
	mustGlobal(t, c)
}

```

Five sends of one key apply once; the same key with another amount is refused.

## Lines 133–155

```go
func TestInsufficientFundsAbortsAndReleasesNothing(t *testing.T) {
	_, c := cluster(t, 3, &MemLog{})
	a, b := pair(t, c)
	open(t, c, a, 1_000)
	open(t, c, b, 5)
	out, err := c.Transfer("big", a, b, 9_999)
	if err != nil || out.Committed || out.Code != ledger.CodeInsufficient {
		t.Fatalf("got %+v %v", out, err)
	}
	if bal(t, c, a) != 1_000 || bal(t, c, b) != 5 {
		t.Fatal("aborted transfer changed balances")
	}
	// Replay returns the same failure and does not retry the prepare.
	out2, _ := c.Transfer("big", a, b, 9_999)
	if out2 != out {
		t.Fatalf("replay differs: %+v vs %+v", out2, out)
	}
	g := mustGlobal(t, c)
	if g.Held != 0 {
		t.Fatalf("funds stuck in hold: %+v", g)
	}
}

```

Insufficient funds: abort, balances unchanged, nothing left held, and the retry returns the same answer.

## Lines 156–169

```go
func TestMissingDestinationAbortsAndRefundsHold(t *testing.T) {
	_, c := cluster(t, 3, &MemLog{})
	a, b := pair(t, c)
	open(t, c, a, 1_000) // b never created
	out, err := c.Transfer("t1", a, b, 400)
	if err != nil || out.Committed || out.Code != ledger.CodeNotFound {
		t.Fatalf("got %+v %v", out, err)
	}
	if bal(t, c, a) != 1_000 {
		t.Fatalf("hold not refunded: %d", bal(t, c, a))
	}
	mustGlobal(t, c)
}

```

Destination does not exist: the hold taken on the source is refunded.

## Lines 170–180

```go
func TestSameShardTransferIsSingleCommand(t *testing.T) {
	_, c := cluster(t, 1, &MemLog{}) // one shard: everything is local
	open(t, c, "x", 500)
	open(t, c, "y", 0)
	out, err := c.Transfer("t1", "x", "y", 200)
	if err != nil || !out.Committed || out.CrossShard {
		t.Fatalf("%+v %v", out, err)
	}
	mustGlobal(t, c)
}

```

Same-shard transfers do not use 2PC.

## Lines 181–203

```go
// A crash at any step must leave a state that (a) satisfies the global
// invariants as-is, and (b) after Recover is either fully committed or fully
// aborted. Crashing after the decision was logged as commit must commit.
func TestCoordinatorCrashAtEveryStep(t *testing.T) {
	steps := []struct {
		name       string
		wantCommit bool
	}{
		{"after-begin", false},
		{"after-prepare-debit", false},
		{"after-prepare", false},
		{"after-decision", true},
		{"after-commit-debit", true},
		{"after-commit-credit", true},
	}
	for _, st := range steps {
		t.Run(st.name, func(t *testing.T) {
			dlog := &MemLog{}
			shards, c := cluster(t, 3, dlog)
			a, b := pair(t, c)
			open(t, c, a, 10_000)
			open(t, c, b, 100)

```

**The central 2PC test.** Six crash points and the required outcome of each: before the decision is logged → abort; after → commit.

## Lines 204–216

```go
			c.Hook = func(step string) error {
				if step == st.name {
					return ErrCrash
				}
				return nil
			}
			if _, err := c.Transfer("t1", a, b, 3_000); !errors.Is(err, ErrCrash) {
				t.Fatalf("expected crash at %s, got %v", st.name, err)
			}
			// In-flight state (no recovery yet) must already be consistent.
			mustGlobal(t, c)

			// New coordinator process, same durable log and same shards.
```

The hook returns `ErrCrash` at the chosen step; the half-done state must already satisfy the global invariant.

## Lines 217–247

```go
			c2, err := NewCoordinator(shards, dlog)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := c2.Recover(); err != nil {
				t.Fatal(err)
			}
			g := mustGlobal(t, c2)
			if g.Unfinished != 0 || g.Held != 0 || g.InTransit != 0 {
				t.Fatalf("recovery left residue: %+v", g)
			}
			wantA, wantB := int64(10_000), int64(100)
			if st.wantCommit {
				wantA, wantB = 7_000, 3_100
			}
			if bal(t, c2, a) != wantA || bal(t, c2, b) != wantB {
				t.Fatalf("a=%d b=%d, want %d %d", bal(t, c2, a), bal(t, c2, b), wantA, wantB)
			}
			// The client retries its request after the crash: same answer,
			// no second application.
			out, err := c2.Transfer("t1", a, b, 3_000)
			if err != nil || out.Committed != st.wantCommit {
				t.Fatalf("retry: %+v %v", out, err)
			}
			if bal(t, c2, a) != wantA || bal(t, c2, b) != wantB {
				t.Fatal("retry changed balances")
			}
			mustGlobal(t, c2)
		})
	}
}
```

A *new* coordinator over the same log and shards recovers; check no residue, correct balances, and that the client's retry changes nothing. `t.Run` creates a named subtest.

## Lines 248–269

```go

// The abort-then-late-prepare race: a coordinator that gave up (presumed
// abort) must not be overtaken by a delayed prepare that reserves funds.
func TestLatePrepareAfterAbortIsRefused(t *testing.T) {
	s := ledger.New()
	s.Apply(ledger.Command{Key: "c", Op: ledger.OpCreateAccount, From: "a"})
	s.Apply(ledger.Command{Key: "d", Op: ledger.OpDeposit, From: "a", Amount: 100})
	if r := s.Apply(ledger.Command{Key: "ab", Op: ledger.OpAbort, TxID: "t"}); r.Code != ledger.CodeOK {
		t.Fatal(r.Code)
	}
	r := s.Apply(ledger.Command{Key: "p", Op: ledger.OpPrepareDebit, TxID: "t", From: "a", Amount: 50})
	if r.Code != ledger.CodeTxAborted {
		t.Fatalf("late prepare accepted: %s", r.Code)
	}
	if b, _ := s.Balance("a"); b != 100 {
		t.Fatalf("balance %d", b)
	}
	if _, err := s.CheckInvariants(); err != nil {
		t.Fatal(err)
	}
}

```

An abort that arrives before the prepare leaves a tombstone, so the late prepare is refused.

## Lines 270–300

```go
// flaky wraps a shard and randomly fails calls, either before the command is
// applied (request lost) or after (response lost). Both look like an error to
// the coordinator, which must cope using idempotent retries.
type flaky struct {
	inner Applier
	mu    sync.Mutex
	rng   *rand.Rand
	pFail float64
}

func (f *flaky) roll() (before, after bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	x := f.rng.Float64()
	return x < f.pFail/2, x >= f.pFail/2 && x < f.pFail
}

func (f *flaky) Apply(c ledger.Command) (ledger.Result, error) {
	before, after := f.roll()
	if before {
		return ledger.Result{}, errors.New("request lost")
	}
	r, err := f.inner.Apply(c)
	if after {
		return ledger.Result{}, errors.New("response lost")
	}
	return r, err
}
func (f *flaky) Balance(a string) (int64, bool, error) { return f.inner.Balance(a) }
func (f *flaky) Report() (ledger.Report, error)        { return f.inner.Report() }

```

`flaky` wraps a shard and loses either the request or the **response**. The second is the dangerous one: the command happened but the caller does not know.

## Lines 301–320

```go
func TestFlakyShardsExactlyOnce(t *testing.T) {
	const nShards, nAcct, nTx = 4, 12, 300
	rng := rand.New(rand.NewSource(7))
	shards := make([]Applier, nShards)
	for i := range shards {
		shards[i] = &flaky{inner: NewLocal(), rng: rand.New(rand.NewSource(int64(i))), pFail: 0}
	}
	dlog := &MemLog{}
	c, _ := NewCoordinator(shards, dlog)
	const start = 1_000_000
	want := map[string]int64{}
	for i := 0; i < nAcct; i++ {
		id := fmt.Sprintf("u%d", i)
		open(t, c, id, start)
		want[id] = start
	}
	for _, s := range shards { // turn failures on after setup
		s.(*flaky).pFail = 0.25
	}

```

Set up 4 flaky shards with failures off, fund accounts, then turn on a 25% failure rate.

## Lines 321–366

```go
	type tx struct {
		key, from, to string
		amt           int64
	}
	var txs []tx
	for i := 0; i < nTx; i++ {
		f, to := rng.Intn(nAcct), rng.Intn(nAcct)
		if f == to {
			to = (to + 1) % nAcct
		}
		amt := int64(1 + rng.Intn(5_000)) // funds are ample: every transfer must commit
		txs = append(txs, tx{fmt.Sprintf("k%d", i), fmt.Sprintf("u%d", f), fmt.Sprintf("u%d", to), amt})
		want[txs[i].from] -= amt
		want[txs[i].to] += amt
	}
	for _, x := range txs {
		var out Outcome
		var err error
		for attempt := 0; attempt < 200; attempt++ {
			if out, err = c.Transfer(x.key, x.from, x.to, x.amt); err == nil {
				break
			}
			// Retrying the same key resumes the logged transaction. (We must not
			// call Recover here: it presumes abort for undecided transactions.)
		}
		if err != nil || !out.Committed {
			t.Fatalf("%s never committed: %+v %v", x.key, out, err)
		}
	}
	for _, s := range shards {
		s.(*flaky).pFail = 0
	}
	if _, err := c.Recover(); err != nil {
		t.Fatal(err)
	}
	g := mustGlobal(t, c)
	if g.Minted != int64(nAcct)*start || g.Unfinished != 0 {
		t.Fatalf("%+v", g)
	}
	for id, w := range want {
		if got := bal(t, c, id); got != w {
			t.Fatalf("%s: got %d want %d (a transfer was lost or applied twice)", id, got, w)
		}
	}
}

```

300 transfers, each retried with the same key until it succeeds. Final balances must match exactly: nothing lost, nothing applied twice. `s.(*flaky)` is a type assertion back to the concrete type.

## Lines 367–390

```go
func TestConcurrentTransfersAndGlobalChecks(t *testing.T) {
	_, c := cluster(t, 4, &MemLog{})
	const nAcct, start = 20, 50_000
	for i := 0; i < nAcct; i++ {
		open(t, c, fmt.Sprintf("u%d", i), start)
	}
	stop := make(chan struct{})
	var checker sync.WaitGroup
	checker.Add(1)
	go func() { // the invariant must hold at every instant, mid-flight included
		defer checker.Done()
		for {
			select {
			case <-stop:
				return
			default:
				if _, err := c.CheckGlobal(); err != nil {
					t.Errorf("mid-flight invariant: %v", err)
					return
				}
			}
		}
	}()
	var wg sync.WaitGroup
```

Start a goroutine that runs `CheckGlobal` continuously while transfers are in flight.

## Lines 391–417

```go
	for w := 0; w < 8; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			rng := rand.New(rand.NewSource(int64(w)))
			for i := 0; i < 150; i++ {
				f, to := rng.Intn(nAcct), rng.Intn(nAcct)
				if f == to {
					continue
				}
				// Some will fail with insufficient funds; both outcomes are fine.
				if _, err := c.Transfer(fmt.Sprintf("w%d-%d", w, i), fmt.Sprintf("u%d", f), fmt.Sprintf("u%d", to), int64(1+rng.Intn(20_000))); err != nil {
					t.Errorf("transfer: %v", err)
					return
				}
			}
		}(w)
	}
	wg.Wait()
	close(stop)
	checker.Wait()
	g := mustGlobal(t, c)
	if g.Balances != nAcct*start || g.Unfinished != 0 {
		t.Fatalf("%+v", g)
	}
}

```

8 workers transfer concurrently; the invariant holds at every check and at the end.

## Lines 418–437

```go
func TestFileLogSurvivesRestartAndTornWrite(t *testing.T) {
	path := filepath.Join(t.TempDir(), "decisions.log")
	l, err := OpenFileLog(path)
	if err != nil {
		t.Fatal(err)
	}
	shards, c := cluster(t, 3, l)
	a, b := pair(t, c)
	open(t, c, a, 1_000)
	open(t, c, b, 0)
	c.Hook = func(s string) error {
		if s == "after-decision" {
			return ErrCrash
		}
		return nil
	}
	if _, err := c.Transfer("t1", a, b, 600); !errors.Is(err, ErrCrash) {
		t.Fatal(err)
	}
	l.Close()
```

`FileLog`: crash after the decision is logged.

## Lines 438–459

```go
	// Simulate a crash in the middle of writing the next record.
	f, _ := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0o644)
	f.WriteString(`{"tx":"t2","phase":"beg`)
	f.Close()

	l2, err := OpenFileLog(path)
	if err != nil {
		t.Fatal(err)
	}
	defer l2.Close()
	c2, err := NewCoordinator(shards, l2)
	if err != nil {
		t.Fatal(err)
	}
	if n, err := c2.Recover(); err != nil || n != 1 {
		t.Fatalf("recovered %d: %v", n, err)
	}
	if bal(t, c2, a) != 400 || bal(t, c2, b) != 600 {
		t.Fatalf("a=%d b=%d", bal(t, c2, a), bal(t, c2, b))
	}
	mustGlobal(t, c2)
}
```

Append half a line, reopen, recover exactly one transaction and commit it.

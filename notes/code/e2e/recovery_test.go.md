# `e2e/recovery_test.go`

The failure tests against real processes. These are the main evidence for the project's claims.

## Lines 1–13

```go
package e2e

import (
	"fmt"
	"math/rand"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/akshitkalakonda99-svg/kosh/internal/ledger"
	"github.com/akshitkalakonda99-svg/kosh/internal/shard"
)
```

Package and imports.

## Lines 14–20

```go

func skipShort(t *testing.T) {
	if testing.Short() {
		t.Skip("spawns real processes")
	}
}

```

`skipShort`: with `go test -short`, skip anything that starts processes.

## Lines 21–36

```go
// retry repeats an operation with the SAME key until the system gives an
// answer: this is exactly what a real client does after a timeout.
func retry[T any](t *testing.T, what string, f func() (T, error)) T {
	t.Helper()
	deadline := time.Now().Add(90 * time.Second)
	for {
		v, err := f()
		if err == nil {
			return v
		}
		if time.Now().After(deadline) {
			t.Fatalf("%s: still failing after 90s: %v", what, err)
		}
		time.Sleep(100 * time.Millisecond)
	}
}
```

`retry[T any]` is a **generic** function: `T` is whatever type the operation returns. It repeats the operation until it gets no error, for up to 90 s. The operation must reuse the same idempotency key, which is exactly what a real client should do after a timeout.

## Lines 37–52

```go

func (c *cluster) openAccount(name string, paise int64) {
	c.t.Helper()
	r := retry(c.t, "create "+name, func() (ledger.Result, error) { return c.client.CreateAccount("open-"+name, name) })
	if r.Code != ledger.CodeOK {
		c.t.Fatalf("create %s: %v", name, r.Code)
	}
	if paise == 0 {
		return // deposits must be positive; the account just starts empty
	}
	r = retry(c.t, "deposit "+name, func() (ledger.Result, error) { return c.client.Deposit("dep-"+name, name, paise) })
	if r.Code != ledger.CodeOK {
		c.t.Fatalf("deposit %s: %v", name, r.Code)
	}
}

```

`openAccount`: create, then deposit if the amount is above zero, using keys derived from the name. `func (c *cluster)` makes this a method on the harness.

## Lines 53–68

```go
func (c *cluster) balance(name string) int64 {
	c.t.Helper()
	type bal struct {
		b  int64
		ok bool
	}
	r := retry(c.t, "balance "+name, func() (bal, error) {
		b, ok, err := c.client.Balance(name)
		return bal{b, ok}, err
	})
	if !r.ok {
		c.t.Fatalf("account %s missing", name)
	}
	return r.b
}

```

`balance`: retry until answered; fail if the account does not exist. `bal` is a small local type so that two values fit through `retry`.

## Lines 69–85

```go
// settle waits until no transaction is unfinished and the global invariant
// holds, then returns the report.
func (c *cluster) settle(timeout time.Duration) shard.GlobalReport {
	c.t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		g, err := c.client.Check()
		if err == nil && g.Unfinished == 0 {
			return g
		}
		if time.Now().After(deadline) {
			c.t.Fatalf("did not settle in %v: unfinished=%d err=%v report=%+v", timeout, g.Unfinished, err, g)
		}
		time.Sleep(200 * time.Millisecond)
	}
}

```

`settle`: wait until no transaction is unfinished and the check succeeds, then return the report.

## Lines 86–96

```go
func (c *cluster) waitDown(p *proc) {
	c.t.Helper()
	deadline := time.Now().Add(15 * time.Second)
	for p.Running() {
		if time.Now().After(deadline) {
			c.t.Fatalf("%s should have crashed", p.name)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

```

`waitDown`: wait for a process to exit. Nothing in this file calls it: it is dead code.

## Lines 97–130

```go
func TestSmokeTransfersAndInvariant(t *testing.T) {
	skipShort(t)
	c := newCluster(t)
	a, b, a2 := c.acct("a", 0, 0), c.acct("b", 0, 1), c.acct("a", 1, 0)
	c.openAccount(a, 10_000)
	c.openAccount(b, 500)
	c.openAccount(a2, 0)

	o := retry(t, "x-shard", func() (shard.Outcome, error) { return c.client.Transfer("t1", a, b, 1234) })
	if !o.Committed || !o.CrossShard {
		t.Fatalf("cross-shard transfer: %+v", o)
	}
	o = retry(t, "same-shard", func() (shard.Outcome, error) { return c.client.Transfer("t2", a, a2, 66) })
	if !o.Committed || o.CrossShard {
		t.Fatalf("same-shard transfer: %+v", o)
	}
	o = retry(t, "overdraft", func() (shard.Outcome, error) { return c.client.Transfer("t3", b, a, 1_000_000) })
	if o.Committed || o.Code != ledger.CodeInsufficient {
		t.Fatalf("overdraft should abort with INSUFFICIENT_FUNDS: %+v", o)
	}
	// Replaying a key is free: same answer, no second effect.
	o = retry(t, "replay", func() (shard.Outcome, error) { return c.client.Transfer("t1", a, b, 1234) })
	if !o.Committed {
		t.Fatalf("replay changed the outcome: %+v", o)
	}
	if got := [3]int64{c.balance(a), c.balance(b), c.balance(a2)}; got != [3]int64{10_000 - 1234 - 66, 500 + 1234, 66} {
		t.Fatalf("balances %v", got)
	}
	g := c.settle(10 * time.Second)
	if g.Minted != 10_500 || g.Balances != 10_500 {
		t.Fatalf("report %+v", g)
	}
}

```

Smoke test: a cross-shard transfer, a same-shard one, an overdraft (must be refused with `INSUFFICIENT_FUNDS`), a replay of the first key, then exact balances and totals.

## Lines 131–145

```go
// The coordinator process is killed (os.Exit inside the process, no cleanup)
// at every protocol step. The client keeps retrying the same key; another
// coordinator replica takes over from the replicated log. The transfer must
// take effect exactly once, or not at all, and nothing may stay stuck.
func TestCoordinatorKilledAtEveryStep(t *testing.T) {
	skipShort(t)
	c := newCluster(t)
	src, dst := c.acct("src", 0, 0), c.acct("dst", 0, 1)
	c.openAccount(src, 100_000)
	c.openAccount(dst, 0)

	// Before the DECISION record is committed in the replicated log the
	// transaction is undecided, and the new leader's recovery presumes abort
	// (nobody can have committed yet). From the decision on, the logged
	// decision is final and recovery finishes it.
```

Crash-at-every-step test: set up accounts on different shards.

## Lines 146–161

```go
	cases := []struct {
		step    string
		amount  int64 // > balance makes the shards vote no
		decided bool  // is the crash after the decision was logged?
	}{
		{"after-begin", 1000, false},
		{"after-prepare-debit", 1000, false},
		{"after-prepare", 1000, false},
		{"after-decision", 1000, true},
		{"after-commit-debit", 1000, true},
		{"after-commit-credit", 1000, true},
		{"after-prepare-debit", 10_000_000, false},
		{"after-abort-debit", 10_000_000, true},
		{"after-abort-credit", 10_000_000, true},
	}
	var wantSrc, wantDst int64 = 100_000, 0
```

The table of cases. `step` is where the coordinator dies; `decided` says whether the decision had already been logged at that point. An amount above the balance makes a shard vote no, which reaches the abort steps. `wantSrc`/`wantDst` track the expected balances across cases.

## Lines 162–172

```go
	for i, tc := range cases {
		t.Run(fmt.Sprintf("%d-%s", i, tc.step), func(t *testing.T) {
			c.waitHealthy(30 * time.Second)
			leader := c.waitCoordLeader(10 * time.Second)
			marker := c.crashDir + "/" + tc.step
			if err := writeFile(marker); err != nil {
				t.Fatal(err)
			}
			key := fmt.Sprintf("tx-%d", i)
			o := retry(t, "transfer", func() (shard.Outcome, error) { return c.client.Transfer(key, src, dst, tc.amount) })
			// Some coordinator must have died at the marked step.
```

For each case: wait for health, find the leader, create the marker file `crash/<step>`, and send the transfer (retrying). The coordinator that reaches that step deletes the file and exits on the spot.

## Lines 173–191

```go
			dead := -1
			for r, p := range c.coords {
				if !p.Running() {
					dead = r
				}
			}
			if dead < 0 {
				t.Fatalf("no coordinator crashed at %s (leader was %d)", tc.step, leader)
			}
			t.Logf("coordinator %d died at %s; client got %+v", dead, tc.step, o)
			wantCommit := tc.decided && tc.amount <= wantSrc
			if o.Committed != wantCommit {
				t.Fatalf("committed=%v want %v (%+v)", o.Committed, wantCommit, o)
			}
			if wantCommit {
				wantSrc -= tc.amount
				wantDst += tc.amount
			}
			// Bring the dead coordinator back; it must rejoin from its disk.
```

Find which coordinator died (fail if none did). Expected result: commit only if the decision was logged **and** the funds suffice. Before the decision, the new leader must abort.

## Lines 192–212

```go
			c.coords[dead].Reap()
			c.coords[dead].Start(t)
			g := c.settle(30 * time.Second)
			if g.Held != 0 || g.InTransit != 0 || g.Balances != g.Minted {
				t.Fatalf("not clean: %+v", g)
			}
			if s, d := c.balance(src), c.balance(dst); s != wantSrc || d != wantDst {
				t.Fatalf("balances src=%d dst=%d, want %d %d (applied zero or twice?)", s, d, wantSrc, wantDst)
			}
			// Replaying the key on the new leader still changes nothing.
			o2 := retry(t, "replay", func() (shard.Outcome, error) { return c.client.Transfer(key, src, dst, tc.amount) })
			if o2.Committed != o.Committed {
				t.Fatalf("replay answer differs: %+v vs %+v", o2, o)
			}
			if s, d := c.balance(src), c.balance(dst); s != wantSrc || d != wantDst {
				t.Fatalf("replay moved money: %d %d", s, d)
			}
		})
	}
}

```

Restart the dead node, wait until clean (nothing held or in transit, balances = minted), check exact balances, then replay the key and check that nothing changes.

## Lines 213–223

```go
// Nobody retries: a transfer is stranded half-way because a whole shard is
// unreachable. When the shard comes back, the coordinator's sweeper must
// resolve it on its own and release the held funds.
func TestStrandedTransactionIsResolvedWithoutAnyRetry(t *testing.T) {
	skipShort(t)
	c := newCluster(t)
	src, dst := c.acct("src", 0, 0), c.acct("dst", 0, 1)
	c.openAccount(src, 50_000)
	c.openAccount(dst, 0)

	// Take shard 1 below quorum.
```

Stranded transaction: set up.

## Lines 224–242

```go
	c.shards[1][0].Kill()
	c.shards[1][1].Kill()
	c.client.RetryFor = 3 * time.Second
	_, err := c.client.Transfer("stranded", src, dst, 7_000)
	if err == nil {
		t.Fatal("transfer cannot succeed with shard 1 down")
	}
	t.Logf("client gave up as expected: %v", err)
	c.client.RetryFor = 10 * time.Second

	c.shards[1][0].Reap()
	c.shards[1][1].Reap()
	c.shards[1][0].Start(t)
	c.shards[1][1].Start(t)
	g := c.settle(60 * time.Second) // no client retry from here on
	if g.Held != 0 || g.InTransit != 0 || g.Balances != 50_000 {
		t.Fatalf("report after sweep: %+v", g)
	}
	// Whatever the sweeper decided is final; the key now returns that decision.
```

Kill 2 of 3 replicas of shard 1, so it has no majority. The client's transfer fails (with a 3 s limit). Restart them and **send no retry**: the coordinator's sweeper must finish the transaction by itself.

## Lines 243–249

```go
	o := retry(t, "late retry", func() (shard.Outcome, error) { return c.client.Transfer("stranded", src, dst, 7_000) })
	s, d := c.balance(src), c.balance(dst)
	if o.Committed && (s != 43_000 || d != 7_000) || !o.Committed && (s != 50_000 || d != 0) {
		t.Fatalf("outcome %+v inconsistent with balances %d %d", o, s, d)
	}
}

```

Whatever was decided is final: the same key returns it, and balances must match that answer (commit or abort). The test accepts either.

## Lines 250–266

```go
// Kill every process at once (power cut), start them all again from disk.
func TestWholeClusterRestart(t *testing.T) {
	skipShort(t)
	c := newCluster(t)
	a, b := c.acct("a", 0, 0), c.acct("b", 0, 1)
	c.openAccount(a, 90_000)
	c.openAccount(b, 10_000)
	for i := 0; i < 30; i++ {
		k := fmt.Sprintf("pre-%d", i)
		from, to := a, b
		if i%2 == 1 {
			from, to = b, a
		}
		retry(t, k, func() (shard.Outcome, error) { return c.client.Transfer(k, from, to, int64(10+i)) })
	}
	before := [2]int64{c.balance(a), c.balance(b)}

```

Whole-cluster restart: 30 transfers in alternating directions, and record the balances.

## Lines 267–276

```go
	c.killAll()
	for _, p := range c.all() {
		p.Reap()
	}
	c.startDead()
	c.waitHealthy(60 * time.Second)

	if got := [2]int64{c.balance(a), c.balance(b)}; got != before {
		t.Fatalf("state lost across restart: %v -> %v", before, got)
	}
```

Kill all 9 processes, start them again from disk, and require the same balances.

## Lines 277–293

```go
	// Old keys are still remembered after the restart: no double application.
	for i := 0; i < 30; i++ {
		k := fmt.Sprintf("pre-%d", i)
		from, to := a, b
		if i%2 == 1 {
			from, to = b, a
		}
		retry(t, k, func() (shard.Outcome, error) { return c.client.Transfer(k, from, to, int64(10+i)) })
	}
	if got := [2]int64{c.balance(a), c.balance(b)}; got != before {
		t.Fatalf("replay after restart double-applied: %v -> %v", before, got)
	}
	if g := c.settle(10 * time.Second); g.Balances != 100_000 {
		t.Fatalf("%+v", g)
	}
}

```

Replay all 30 keys; balances must not move, proving the key tables were on disk too.

## Lines 294–304

```go
// A coordinator leader that loses the network is replaced; the cluster keeps
// serving; when the old leader returns it follows and nothing is duplicated.
func TestCoordinatorLeaderPartitioned(t *testing.T) {
	skipShort(t)
	c := newCluster(t)
	a, b := c.acct("a", 0, 0), c.acct("b", 0, 1)
	c.openAccount(a, 100_000)
	c.openAccount(b, 0)

	old := c.waitCoordLeader(10 * time.Second)
	c.isolate(nShards, old)
```

Partition the active coordinator at the Raft level.

## Lines 305–317

```go
	// The isolated node must stop acting as coordinator and another must take over.
	deadline := time.Now().Add(20 * time.Second)
	for {
		l := c.coordLeader()
		if l >= 0 && l != old {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("no new coordinator leader while old one is partitioned")
		}
		time.Sleep(100 * time.Millisecond)
	}
	for i := 0; i < 10; i++ {
```

Wait (up to 20 s) for a *different* node to become active.

## Lines 318–335

```go
		k := fmt.Sprintf("p-%d", i)
		o := retry(t, k, func() (shard.Outcome, error) { return c.client.Transfer(k, a, b, 100) })
		if !o.Committed {
			t.Fatalf("%s: %+v", k, o)
		}
	}
	c.heal(nShards, old)
	g := c.settle(30 * time.Second)
	if g.Balances != 100_000 || c.balance(a) != 99_000 || c.balance(b) != 1_000 {
		t.Fatalf("%+v a=%d b=%d", g, c.balance(a), c.balance(b))
	}
	// The healed node rejoins as follower.
	time.Sleep(2 * time.Second)
	if n := countActive(c); n != 1 {
		t.Fatalf("%d active coordinators after heal, want exactly 1", n)
	}
}

```

10 transfers succeed on the new leader; heal; balances are exact, and after 2 s exactly one coordinator says it is active. The test does not check that the old one stopped *before* the new one started. See `isolate`: the old node's gRPC is still reachable.

## Lines 336–353

```go
func countActive(c *cluster) int {
	n := 0
	for i := range c.coords {
		if c.coordLeaderOf(i) {
			n++
		}
	}
	return n
}

func (c *cluster) coordLeaderOf(i int) bool {
	if !c.coords[i].Running() {
		return false
	}
	st, err := statusOf(c.coordGRPC[i])
	return err == nil && st.Active
}

```

`countActive` counts running coordinators that report active; `coordLeaderOf` asks one of them.

## Lines 354–377

```go
// The coordinator leader is cut off from one shard only. Transfers touching
// that shard cannot finish and the client sees errors (outcome unknown);
// after healing, the retried keys complete exactly once.
func TestCoordinatorCutOffFromOneShard(t *testing.T) {
	skipShort(t)
	c := newCluster(t)
	a, b := c.acct("a", 0, 0), c.acct("b", 0, 1)
	c.openAccount(a, 100_000)
	c.openAccount(b, 0)

	leader := c.waitCoordLeader(10 * time.Second)
	c.cutShard(leader, 1)
	c.client.RetryFor = 2 * time.Second
	failed := 0
	for i := 0; i < 5; i++ {
		if _, err := c.client.Transfer(fmt.Sprintf("cut-%d", i), a, b, 100); err != nil {
			failed++
		}
	}
	c.client.RetryFor = 10 * time.Second
	if failed == 0 {
		t.Fatal("transfers to a cut-off shard should not succeed")
	}
	c.healShard(leader, 1)
```

Cut the active coordinator's connections to shard 1 only. 5 transfers, with a short client time limit; at least one must fail (in fact none can reach shard 1). Then heal.

## Lines 378–399

```go
	// Each key now resolves to one definite outcome. It may be "aborted": the
	// coordinator's sweeper presumes abort for a transaction that stalled
	// undecided. What must never happen is a half-applied transfer.
	committed := int64(0)
	for i := 0; i < 5; i++ {
		k := fmt.Sprintf("cut-%d", i)
		o := retry(t, k, func() (shard.Outcome, error) { return c.client.Transfer(k, a, b, 100) })
		if o.Committed {
			committed++
		}
	}
	g := c.settle(30 * time.Second)
	if sa, sb := c.balance(a), c.balance(b); sa != 100_000-100*committed || sb != 100*committed || g.Balances != 100_000 {
		t.Fatalf("committed=%d a=%d b=%d %+v", committed, sa, sb, g)
	}
	// A fresh key goes through now that the shard is reachable.
	o := retry(t, "after-heal", func() (shard.Outcome, error) { return c.client.Transfer("after-heal", a, b, 100) })
	if !o.Committed {
		t.Fatalf("transfer after heal: %+v", o)
	}
}

```

Retry the 5 keys; each gets one definite answer, possibly "aborted". Balances must match the number that committed: no half-applied transfer. A new key then works.

## Lines 400–407

```go
// ---- randomized chaos ----------------------------------------------------------

type result struct {
	from, to string
	amount   int64
	out      shard.Outcome
}

```

`result`: what the chaos test remembers about each key.

## Lines 408–423

```go
// Concurrent clients hammer the cluster while a fault injector kills
// processes (SIGKILL) and cuts the network, one fault at a time, forever.
// Afterwards: every key has exactly one outcome, every account balance equals
// what those outcomes imply, and the global invariant holds.
func TestChaosKillsAndPartitionsKeepMoneyExact(t *testing.T) {
	skipShort(t)
	c := newCluster(t)
	const nAcct = 12
	const initial = 50_000
	var accts []string
	for i := 0; i < nAcct; i++ {
		a := c.acct("u", i, i%nShards)
		accts = append(accts, a)
		c.openAccount(a, initial)
	}

```

Randomized chaos: 12 accounts spread over both shards, 50,000 paise each.

## Lines 424–434

```go
	runFor := 30 * time.Second
	if v := testing.Verbose(); v {
		runFor = 40 * time.Second
	}
	stop := make(chan struct{})
	var wg sync.WaitGroup
	var mu sync.Mutex
	results := map[string]result{}
	var seq atomic.Int64
	var unknown atomic.Int64

```

Run for 30 s (40 s with `-v`). Shared state: a `stop` channel, a `WaitGroup`, a mutex-protected map of results, and two atomic counters.

## Lines 435–475

```go
	for w := 0; w < 4; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			rng := rand.New(rand.NewSource(int64(w) + 1))
			for {
				select {
				case <-stop:
					return
				default:
				}
				from, to := accts[rng.Intn(nAcct)], accts[rng.Intn(nAcct)]
				if from == to {
					continue
				}
				r := result{from: from, to: to, amount: int64(1 + rng.Intn(400))}
				key := fmt.Sprintf("chaos-%d", seq.Add(1))
				mu.Lock()
				results[key] = r // outcome filled in below; a missing outcome = still unknown
				mu.Unlock()
				for {
					o, err := c.client.Transfer(key, from, to, r.amount)
					if err == nil {
						r.out = o
						break
					}
					unknown.Add(1)
					select {
					case <-stop:
						// Finish this key during verification instead (same key, same args).
						return
					case <-time.After(50 * time.Millisecond):
					}
				}
				mu.Lock()
				results[key] = r
				mu.Unlock()
			}
		}(w)
	}

```

4 client goroutines send random transfers. Each records the key **before** sending, so an unanswered one is not forgotten. Errors are retried with the same key until success or `stop`.

## Lines 476–523

```go
	// Fault injector: one fault at a time, each followed by recovery time, so a
	// quorum always exists afterwards. Raft needs ~350ms+ to elect, so pace it.
	faults := 0
	go func() {
		rng := rand.New(rand.NewSource(7))
		deadline := time.Now().Add(runFor)
		for time.Now().Before(deadline) {
			time.Sleep(400 * time.Millisecond)
			switch rng.Intn(5) {
			case 0: // kill a shard replica
				p := c.shards[rng.Intn(nShards)][rng.Intn(nReplicas)]
				p.Kill()
				time.Sleep(time.Duration(300+rng.Intn(1200)) * time.Millisecond)
				p.Reap()
				p.Start(t)
			case 1: // kill a coordinator replica (maybe the leader)
				p := c.coords[rng.Intn(nReplicas)]
				p.Kill()
				time.Sleep(time.Duration(300+rng.Intn(1200)) * time.Millisecond)
				p.Reap()
				p.Start(t)
			case 2: // partition a coordinator replica
				i := rng.Intn(nReplicas)
				c.isolate(nShards, i)
				time.Sleep(time.Duration(500+rng.Intn(1500)) * time.Millisecond)
				c.heal(nShards, i)
			case 3: // partition a shard replica
				s, i := rng.Intn(nShards), rng.Intn(nReplicas)
				c.isolate(s, i)
				time.Sleep(time.Duration(500+rng.Intn(1500)) * time.Millisecond)
				c.heal(s, i)
			case 4: // coordinator leader loses one shard
				l := c.coordLeader()
				if l < 0 {
					continue
				}
				s := rng.Intn(nShards)
				c.cutShard(l, s)
				time.Sleep(time.Duration(300+rng.Intn(1200)) * time.Millisecond)
				c.healShard(l, s)
			}
			faults++
			time.Sleep(600 * time.Millisecond) // let elections finish
		}
		close(stop)
	}()
	wg.Wait()

```

The fault injector: every 400 ms choose one of five faults (kill a shard node, kill a coordinator, partition a coordinator, partition a shard node, cut the leader from one shard), undo it, then wait 600 ms. Because faults are one at a time, every group keeps a majority. When time is up it closes `stop`. `wg.Wait()` waits for the clients. (Weak point: `p.Start(t)` can call `t.Fatalf` from this goroutine, which Go only supports on the test's own goroutine.)

## Lines 524–537

```go
	// Everything healthy again.
	c.startDead()
	for g := 0; g <= nShards; g++ {
		for i := 0; i < nReplicas; i++ {
			c.heal(g, i)
		}
	}
	for co := 0; co < nReplicas; co++ {
		for s := 0; s < nShards; s++ {
			c.healShard(co, s)
		}
	}
	c.waitHealthy(60 * time.Second)

```

Repair everything: restart dead processes, heal every link, wait for health.

## Lines 538–550

```go
	// Resolve keys whose client was stopped mid-retry: same key, same arguments.
	mu.Lock()
	for key, r := range results {
		if r.out == (shard.Outcome{}) {
			mu.Unlock()
			o := retry(t, key, func() (shard.Outcome, error) { return c.client.Transfer(key, r.from, r.to, r.amount) })
			mu.Lock()
			r.out = o
			results[key] = r
		}
	}
	mu.Unlock()

```

Any key still without an outcome is resolved now with the same arguments. The mutex is released around the slow call.

## Lines 551–571

```go
	g := c.settle(60 * time.Second)
	want := map[string]int64{}
	for _, a := range accts {
		want[a] = initial
	}
	committed := 0
	for _, r := range results {
		if r.out.Committed {
			committed++
			want[r.from] -= r.amount
			want[r.to] += r.amount
		}
	}
	for _, a := range accts {
		if got := c.balance(a); got != want[a] {
			t.Errorf("account %s: balance %d, outcomes imply %d", a, got, want[a])
		}
	}
	if g.Balances != nAcct*initial || g.Minted != nAcct*initial || g.Held != 0 || g.InTransit != 0 {
		t.Fatalf("global report %+v", g)
	}
```

Compute what every balance **should** be from the committed outcomes and compare. Totals must be exact with nothing held or in transit.

## Lines 572–577

```go
	t.Logf("%d faults injected, %d transfers (%d committed), %d client retries after errors", faults, len(results), committed, unknown.Load())
	if faults < 5 || committed < 20 {
		t.Fatalf("test did not exercise enough: faults=%d committed=%d", faults, committed)
	}

	// Replaying every key must change nothing (no double application).
```

Refuse a vacuous pass: at least 5 faults and 20 committed transfers.

## Lines 578–589

```go
	for key, r := range results {
		o := retry(t, key, func() (shard.Outcome, error) { return c.client.Transfer(key, r.from, r.to, r.amount) })
		if o.Committed != r.out.Committed {
			t.Fatalf("key %s flipped: %+v then %+v", key, r.out, o)
		}
	}
	for _, a := range accts {
		if got := c.balance(a); got != want[a] {
			t.Fatalf("replay changed %s: %d vs %d", a, got, want[a])
		}
	}
}
```

Replay every key once more. No outcome may flip and no balance may move.

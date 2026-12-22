package raftshard_test

import (
	"fmt"
	"math/rand"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/akshitkalakonda99-svg/kosh/internal/ledger"
	"github.com/akshitkalakonda99-svg/kosh/internal/raftshard"
	"github.com/akshitkalakonda99-svg/kosh/internal/shard"
)

func newGroup(t *testing.T, snapEvery uint64) *raftshard.Group {
	t.Helper()
	g, err := raftshard.NewGroup(raftshard.Config{Dir: filepath.Join(t.TempDir(), "g"), SnapshotThreshold: snapEvery})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(g.Close)
	return g
}

func mustOK(t *testing.T, r ledger.Result, err error) ledger.Result {
	t.Helper()
	if err != nil || r.Code != ledger.CodeOK {
		t.Fatalf("want OK, got %v err=%v", r.Code, err)
	}
	return r
}

func converge(t *testing.T, gs ...*raftshard.Group) {
	t.Helper()
	for i, g := range gs {
		if err := g.WaitConverged(10 * time.Second); err != nil {
			t.Fatalf("group %d: %v", i, err)
		}
	}
}

func TestReplicasAgreeAndFollowerRestartCatchesUp(t *testing.T) {
	g := newGroup(t, 0)
	r, err := g.Apply(ledger.Command{Key: "o", Op: ledger.OpCreateAccount, From: "a"})
	mustOK(t, r, err)
	r, err = g.Apply(ledger.Command{Key: "d", Op: ledger.OpDeposit, From: "a", Amount: 500})
	mustOK(t, r, err)
	converge(t, g)

	follower := (g.LeaderIndex() + 1) % g.Replicas()
	g.Kill(follower)
	r, err = g.Apply(ledger.Command{Key: "d2", Op: ledger.OpDeposit, From: "a", Amount: 7})
	mustOK(t, r, err)
	if err := g.Restart(follower); err != nil {
		t.Fatal(err)
	}
	converge(t, g)
	if b, ok, err := g.Balance("a"); err != nil || !ok || b != 507 {
		t.Fatalf("balance = %d %v %v", b, ok, err)
	}
}

func TestSameKeyAppliesOnceAcrossLeaderChange(t *testing.T) {
	g := newGroup(t, 0)
	mustApply(t, g, ledger.Command{Key: "o", Op: ledger.OpCreateAccount, From: "a"})
	dep := ledger.Command{Key: "dep-1", Op: ledger.OpDeposit, From: "a", Amount: 100}
	mustApply(t, g, dep)
	g.Kill(g.LeaderIndex()) // the retry below lands on a new leader
	r, err := g.Apply(dep)
	if err != nil || !r.Replayed || r.Balance != 100 {
		t.Fatalf("retry should be a replay of the first result: %+v %v", r, err)
	}
	if b, _, _ := g.Balance("a"); b != 100 {
		t.Fatalf("applied twice: balance %d", b)
	}
}

func mustApply(t *testing.T, g *raftshard.Group, c ledger.Command) ledger.Result {
	t.Helper()
	r, err := g.Apply(c)
	return mustOK(t, r, err)
}

func TestIsolatedLeaderCannotCommitAndRejoinsCleanly(t *testing.T) {
	g := newGroup(t, 0)
	mustApply(t, g, ledger.Command{Key: "o", Op: ledger.OpCreateAccount, From: "a"})
	old := g.LeaderIndex()
	g.Isolate(old)
	// A new majority elects a new leader and keeps committing.
	mustApply(t, g, ledger.Command{Key: "d", Op: ledger.OpDeposit, From: "a", Amount: 42})
	g.Heal(old)
	converge(t, g)
	if b, _, _ := g.Balance("a"); b != 42 {
		t.Fatalf("balance %d", b)
	}
}

func TestSnapshotsAndRestartFromDisk(t *testing.T) {
	g := newGroup(t, 20)
	mustApply(t, g, ledger.Command{Key: "o", Op: ledger.OpCreateAccount, From: "a"})
	for i := 0; i < 200; i++ {
		mustApply(t, g, ledger.Command{Key: fmt.Sprintf("d%d", i), Op: ledger.OpDeposit, From: "a", Amount: 1})
	}
	// Restart every node one at a time: each must rebuild from snapshot + log.
	for i := 0; i < g.Replicas(); i++ {
		g.Kill(i)
		if err := g.Restart(i); err != nil {
			t.Fatal(err)
		}
		converge(t, g)
	}
	if b, _, _ := g.Balance("a"); b != 200 {
		t.Fatalf("balance %d", b)
	}
	if _, err := g.Report(); err != nil {
		t.Fatal(err)
	}
}

// twoShards builds a coordinator over two Raft groups.
func twoShards(t *testing.T) ([]*raftshard.Group, *shard.Coordinator) {
	t.Helper()
	gs := []*raftshard.Group{newGroup(t, 50), newGroup(t, 50)}
	dl, err := shard.OpenFileLog(filepath.Join(t.TempDir(), "decisions.log"))
	if err != nil {
		t.Fatal(err)
	}
	c, err := shard.NewCoordinator([]shard.Applier{gs[0], gs[1]}, dl)
	if err != nil {
		t.Fatal(err)
	}
	return gs, c
}

func crossPair(c *shard.Coordinator, prefix string) (string, string) {
	r := c.Router()
	a := prefix + "-a"
	for i := 0; ; i++ {
		b := fmt.Sprintf("%s-b%d", prefix, i)
		if r.ShardOf(a) != r.ShardOf(b) {
			return a, b
		}
	}
}

func open(t *testing.T, c *shard.Coordinator, acct string, amt int64) {
	t.Helper()
	r, err := c.CreateAccount("open-"+acct, acct)
	mustOK(t, r, err)
	if amt > 0 {
		r, err = c.Deposit("dep-"+acct, acct, amt)
		mustOK(t, r, err)
	}
}

// Kill the leader of each involved shard at every step of a 2PC transfer.
// The transfer must still complete exactly once and money must be conserved.
func TestLeaderKilledAtEveryStepOfCrossShardTransfer(t *testing.T) {
	steps := []string{"after-begin", "after-prepare-debit", "after-prepare", "after-decision", "after-commit-debit"}
	for _, step := range steps {
		for _, victim := range []int{0, 1} {
			t.Run(fmt.Sprintf("%s/shard%d", step, victim), func(t *testing.T) {
				gs, c := twoShards(t)
				a, b := crossPair(c, "x")
				open(t, c, a, 1000)
				open(t, c, b, 5)
				var once sync.Once
				c.Hook = func(s string) error {
					if s == step {
						once.Do(func() { gs[victim].Kill(gs[victim].LeaderIndex()) })
					}
					return nil
				}
				out, err := c.Transfer("t1", a, b, 300)
				if err != nil || !out.Committed {
					t.Fatalf("transfer: %+v %v", out, err)
				}
				// A client retrying the same key must not move money again.
				out, err = c.Transfer("t1", a, b, 300)
				if err != nil || !out.Committed {
					t.Fatalf("retry: %+v %v", out, err)
				}
				if got, _, _ := c.Balance(a); got != 700 {
					t.Fatalf("a = %d", got)
				}
				if got, _, _ := c.Balance(b); got != 305 {
					t.Fatalf("b = %d", got)
				}
				g, err := c.CheckGlobal()
				if err != nil || g.Unfinished != 0 || g.Balances != 1005 {
					t.Fatalf("global: %+v %v", g, err)
				}
				converge(t, gs...)
			})
		}
	}
}

// Many concurrent cross-shard transfers while leaders are repeatedly killed
// and restarted. Every transfer must apply exactly once: the final balances
// are exactly what the transfers add up to, replicas agree, invariants hold.
func TestChaosLeaderKillsDuringConcurrentTransfers(t *testing.T) {
	gs, c := twoShards(t)
	const nAcct, perWorker, workers = 8, 150, 6
	accts := make([]string, nAcct)
	for i := range accts {
		accts[i] = fmt.Sprintf("acct%d", i)
		open(t, c, accts[i], 1_000_000)
	}

	type tx struct {
		key, from, to string
		amt           int64
	}
	var plan [workers][]tx
	rng := rand.New(rand.NewSource(7))
	expect := map[string]int64{}
	for _, a := range accts {
		expect[a] = 1_000_000
	}
	for w := 0; w < workers; w++ {
		for i := 0; i < perWorker; i++ {
			f, to := accts[rng.Intn(nAcct)], accts[rng.Intn(nAcct)]
			if f == to {
				to = accts[(rng.Intn(nAcct-1)+1+indexOf(accts, f))%nAcct]
			}
			x := tx{fmt.Sprintf("w%d-%d", w, i), f, to, int64(rng.Intn(900) + 1)}
			plan[w] = append(plan[w], x)
			expect[f] -= x.amt
			expect[to] += x.amt
		}
	}

	stop := make(chan struct{})
	var kills atomic.Int64
	var restartErr atomic.Value
	var chaos sync.WaitGroup
	chaos.Add(1)
	go func() {
		defer chaos.Done()
		r := rand.New(rand.NewSource(99))
		for {
			select {
			case <-stop:
				return
			case <-time.After(350 * time.Millisecond): // leave time for elections to finish between kills
			}
			g := gs[r.Intn(len(gs))]
			if i := g.LeaderIndex(); i >= 0 {
				g.Kill(i)
				kills.Add(1)
				time.Sleep(150 * time.Millisecond)
				if err := g.Restart(i); err != nil { // never more than one node down per group
					restartErr.Store(err)
				}
			}
		}
	}()

	var wg sync.WaitGroup
	errs := make(chan error, workers)
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for _, x := range plan[w] {
				// Pace the load so it outlasts several kills: on a fast
				// machine the whole plan can otherwise finish in about 1s.
				time.Sleep(20 * time.Millisecond)
				for attempt := 0; ; attempt++ {
					out, err := c.Transfer(x.key, x.from, x.to, x.amt)
					if err == nil {
						if !out.Committed {
							errs <- fmt.Errorf("%s not committed: %v", x.key, out.Code)
							return
						}
						break
					}
					if attempt > 200 {
						errs <- fmt.Errorf("%s: %w", x.key, err)
						return
					}
					time.Sleep(10 * time.Millisecond)
				}
			}
		}()
	}
	wg.Wait()
	close(stop)
	chaos.Wait()
	if e := restartErr.Load(); e != nil {
		t.Fatalf("restart failed: %v", e)
	}
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
	for i := 0; i < 2; i++ {
		for j := 0; j < gs[i].Replicas(); j++ {
			_ = gs[i].Restart(j)
		}
	}
	// Coordinator never crashed here, but Recover must find nothing to do.
	if n, err := c.Recover(); err != nil || n != 0 {
		t.Fatalf("recover: n=%d err=%v", n, err)
	}
	for a, want := range expect {
		if got, _, err := c.Balance(a); err != nil || got != want {
			t.Fatalf("%s = %d, want %d (err %v): a transfer was lost or applied twice", a, got, want, err)
		}
	}
	g, err := c.CheckGlobal()
	if err != nil || g.Unfinished != 0 || g.Balances != nAcct*1_000_000 {
		t.Fatalf("global: %+v %v", g, err)
	}
	converge(t, gs...)
	if kills.Load() < 3 {
		t.Fatalf("chaos too gentle: only %d leader kills", kills.Load())
	}
	t.Logf("leader kills: %d", kills.Load())
}

func indexOf(s []string, v string) int {
	for i := range s {
		if s[i] == v {
			return i
		}
	}
	return -1
}

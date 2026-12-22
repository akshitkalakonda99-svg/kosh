package ledger

import (
	"bytes"
	"fmt"
	"math"
	"math/rand"
	"sync"
	"testing"
)

func mustOK(t *testing.T, r Result) Result {
	t.Helper()
	if r.Code != CodeOK {
		t.Fatalf("expected OK, got %s", r.Code)
	}
	return r
}

func setup(t *testing.T) *State {
	s := New()
	mustOK(t, s.Apply(Command{Key: "c1", Op: OpCreateAccount, From: "alice"}))
	mustOK(t, s.Apply(Command{Key: "c2", Op: OpCreateAccount, From: "bob"}))
	mustOK(t, s.Apply(Command{Key: "d1", Op: OpDeposit, From: "alice", Amount: 10_000}))
	return s
}

func TestTransferBasics(t *testing.T) {
	s := setup(t)
	r := mustOK(t, s.Apply(Command{Key: "t1", Op: OpTransfer, From: "alice", To: "bob", Amount: 2_500}))
	if r.Balance != 7_500 || r.ToBalance != 2_500 {
		t.Fatalf("bad balances %+v", r)
	}
	if _, err := s.CheckInvariants(); err != nil {
		t.Fatal(err)
	}
}

func TestIdempotentReplayDoesNotDoubleApply(t *testing.T) {
	s := setup(t)
	cmd := Command{Key: "t1", Op: OpTransfer, From: "alice", To: "bob", Amount: 1_000}
	first := s.Apply(cmd)
	for i := 0; i < 5; i++ {
		again := s.Apply(cmd)
		if !again.Replayed {
			t.Fatal("replay not flagged")
		}
		again.Replayed = false
		if again != first {
			t.Fatalf("replay differs: %+v vs %+v", again, first)
		}
	}
	if b, _ := s.Balance("bob"); b != 1_000 {
		t.Fatalf("bob has %d, want 1000 (double applied?)", b)
	}
}

func TestFailedCommandReplaysSameFailure(t *testing.T) {
	s := setup(t)
	cmd := Command{Key: "big", Op: OpTransfer, From: "alice", To: "bob", Amount: 999_999}
	if r := s.Apply(cmd); r.Code != CodeInsufficient {
		t.Fatalf("got %s", r.Code)
	}
	// Even after alice is topped up, the same key keeps returning the original failure.
	mustOK(t, s.Apply(Command{Key: "d2", Op: OpDeposit, From: "alice", Amount: 10_000_000}))
	if r := s.Apply(cmd); r.Code != CodeInsufficient || !r.Replayed {
		t.Fatalf("replay of failure: %+v", r)
	}
}

func TestKeyReuseWithDifferentRequestRejected(t *testing.T) {
	s := setup(t)
	mustOK(t, s.Apply(Command{Key: "k", Op: OpTransfer, From: "alice", To: "bob", Amount: 100}))
	if r := s.Apply(Command{Key: "k", Op: OpTransfer, From: "alice", To: "bob", Amount: 200}); r.Code != CodeKeyReuse {
		t.Fatalf("got %s", r.Code)
	}
	if b, _ := s.Balance("bob"); b != 100 {
		t.Fatalf("bob=%d", b)
	}
}

func TestValidation(t *testing.T) {
	s := setup(t)
	cases := []struct {
		name string
		cmd  Command
		want Code
	}{
		{"no key", Command{Op: OpDeposit, From: "alice", Amount: 1}, CodeInvalid},
		{"zero amount", Command{Key: "a", Op: OpTransfer, From: "alice", To: "bob", Amount: 0}, CodeInvalid},
		{"negative amount", Command{Key: "b", Op: OpTransfer, From: "alice", To: "bob", Amount: -5}, CodeInvalid},
		{"self transfer", Command{Key: "c", Op: OpTransfer, From: "alice", To: "alice", Amount: 5}, CodeInvalid},
		{"unknown dest", Command{Key: "d", Op: OpTransfer, From: "alice", To: "zed", Amount: 5}, CodeNotFound},
		{"dup account", Command{Key: "e", Op: OpCreateAccount, From: "alice"}, CodeExists},
		{"deposit unknown", Command{Key: "f", Op: OpDeposit, From: "zed", Amount: 5}, CodeNotFound},
		{"unknown op", Command{Key: "g", Op: 99}, CodeInvalid},
	}
	for _, c := range cases {
		if r := s.Apply(c.cmd); r.Code != c.want {
			t.Errorf("%s: got %s want %s", c.name, r.Code, c.want)
		}
	}
	if _, err := s.CheckInvariants(); err != nil {
		t.Fatal(err)
	}
}

func TestOverflow(t *testing.T) {
	s := New()
	s.Apply(Command{Key: "1", Op: OpCreateAccount, From: "a"})
	mustOK(t, s.Apply(Command{Key: "2", Op: OpDeposit, From: "a", Amount: math.MaxInt64}))
	if r := s.Apply(Command{Key: "3", Op: OpDeposit, From: "a", Amount: 1}); r.Code != CodeOverflow {
		t.Fatalf("got %s", r.Code)
	}
	if _, err := s.CheckInvariants(); err != nil {
		t.Fatal(err)
	}
}

func TestInvariantCheckerDetectsCorruption(t *testing.T) {
	s := setup(t)
	s.balances["bob"] += 1 // simulate a bug creating money
	if _, err := s.CheckInvariants(); err == nil {
		t.Fatal("checker missed created money")
	}
	s.balances["bob"] -= 2 // now 1 paise destroyed too, and bob is negative
	if _, err := s.CheckInvariants(); err == nil {
		t.Fatal("checker missed negative balance")
	}
}

// Determinism: same command sequence => byte-identical snapshots.
func TestDeterminism(t *testing.T) {
	cmds := randomCommands(rand.New(rand.NewSource(7)), 5_000, 10)
	a, b := New(), New()
	for _, c := range cmds {
		ra, rb := a.Apply(c), b.Apply(c)
		if ra != rb {
			t.Fatalf("results diverged: %+v vs %+v", ra, rb)
		}
	}
	sa, _ := a.Snapshot()
	sb, _ := b.Snapshot()
	if !bytes.Equal(sa, sb) {
		t.Fatal("snapshots diverged")
	}
}

func TestSnapshotRestoreKeepsIdempotency(t *testing.T) {
	s := setup(t)
	cmd := Command{Key: "t1", Op: OpTransfer, From: "alice", To: "bob", Amount: 1_000}
	s.Apply(cmd)
	snap, _ := s.Snapshot()
	r, err := Restore(snap)
	if err != nil {
		t.Fatal(err)
	}
	if res := r.Apply(cmd); !res.Replayed {
		t.Fatal("restored state forgot the idempotency key")
	}
	if b, _ := r.Balance("bob"); b != 1_000 {
		t.Fatalf("bob=%d", b)
	}
}

func TestRestoreRejectsCorruptSnapshot(t *testing.T) {
	if _, err := Restore([]byte(`{"balances":{"a":5},"minted":1,"seen":{}}`)); err == nil {
		t.Fatal("accepted snapshot that violates conservation")
	}
}

func randomCommands(rng *rand.Rand, n, accounts int) []Command {
	var cmds []Command
	for i := 0; i < accounts; i++ {
		id := fmt.Sprintf("acct%d", i)
		cmds = append(cmds, Command{Key: "create-" + id, Op: OpCreateAccount, From: id},
			Command{Key: "seed-" + id, Op: OpDeposit, From: id, Amount: 100_000})
	}
	for i := 0; i < n; i++ {
		from := fmt.Sprintf("acct%d", rng.Intn(accounts))
		to := fmt.Sprintf("acct%d", rng.Intn(accounts))
		key := fmt.Sprintf("tx-%d", rng.Intn(n)) // collisions on purpose: exercises replays + key reuse
		cmds = append(cmds, Command{Key: key, Op: OpTransfer, From: from, To: to, Amount: int64(rng.Intn(50_000))})
	}
	return cmds
}

// Randomised invariant test: invariants hold after EVERY command, including
// invalid ones, replays and overdrafts.
func TestInvariantsHoldUnderRandomCommands(t *testing.T) {
	for seed := int64(0); seed < 20; seed++ {
		s := New()
		for i, c := range randomCommands(rand.New(rand.NewSource(seed)), 2_000, 8) {
			s.Apply(c)
			if _, err := s.CheckInvariants(); err != nil {
				t.Fatalf("seed %d cmd %d (%+v): %v", seed, i, c, err)
			}
		}
	}
}

// Concurrent callers serialising through a mutex (the Server's job): money is
// conserved and each key applies once even when every worker retries every key.
func TestConcurrentTransfersConserveMoney(t *testing.T) {
	const accounts, workers, perWorker = 10, 16, 2_000
	s := New()
	var mu sync.Mutex
	apply := func(c Command) Result { mu.Lock(); defer mu.Unlock(); return s.Apply(c) }
	for i := 0; i < accounts; i++ {
		id := fmt.Sprintf("a%d", i)
		apply(Command{Key: "c" + id, Op: OpCreateAccount, From: id})
		apply(Command{Key: "d" + id, Op: OpDeposit, From: id, Amount: 1_000_000})
	}
	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			rng := rand.New(rand.NewSource(int64(w)))
			for i := 0; i < perWorker; i++ {
				c := Command{
					Key: fmt.Sprintf("w%d-%d", w, i), Op: OpTransfer,
					From: fmt.Sprintf("a%d", rng.Intn(accounts)), To: fmt.Sprintf("a%d", rng.Intn(accounts)),
					Amount: int64(1 + rng.Intn(100_000)),
				}
				first := apply(c)
				if again := apply(c); !again.Replayed || again.Code != first.Code {
					t.Errorf("retry not idempotent: %+v vs %+v", first, again)
					return
				}
			}
		}(w)
	}
	wg.Wait()
	mu.Lock()
	defer mu.Unlock()
	rep, err := s.CheckInvariants()
	if err != nil {
		t.Fatal(err)
	}
	if rep.Total != accounts*1_000_000 {
		t.Fatalf("total %d", rep.Total)
	}
}

// ---- Day 2: two-phase-commit participant ----

func twoPCSetup(t *testing.T) *State {
	s := New()
	mustOK(t, s.Apply(Command{Key: "c1", Op: OpCreateAccount, From: "a"}))
	mustOK(t, s.Apply(Command{Key: "d1", Op: OpDeposit, From: "a", Amount: 1_000}))
	return s
}

func TestPrepareDebitHoldsFundsAndAbortRefunds(t *testing.T) {
	s := twoPCSetup(t)
	mustOK(t, s.Apply(Command{Key: "p", Op: OpPrepareDebit, TxID: "t", From: "a", Amount: 400}))
	if b, _ := s.Balance("a"); b != 600 {
		t.Fatalf("held funds still spendable: %d", b)
	}
	// Held funds can't be spent twice.
	mustOK(t, s.Apply(Command{Key: "c2", Op: OpCreateAccount, From: "a2"}))
	if r := s.Apply(Command{Key: "x", Op: OpTransfer, From: "a", To: "a2", Amount: 700}); r.Code != CodeInsufficient {
		t.Fatalf("spent held funds: %s", r.Code)
	}
	rep, err := s.CheckInvariants()
	if err != nil || rep.Held != 400 || rep.Pending != 1 {
		t.Fatalf("%+v %v", rep, err)
	}
	mustOK(t, s.Apply(Command{Key: "ab", Op: OpAbort, TxID: "t"}))
	if b, _ := s.Balance("a"); b != 1_000 {
		t.Fatalf("not refunded: %d", b)
	}
	if _, err := s.CheckInvariants(); err != nil {
		t.Fatal(err)
	}
}

func TestCommitAfterAbortAndAbortAfterCommitRefused(t *testing.T) {
	s := twoPCSetup(t)
	mustOK(t, s.Apply(Command{Key: "p1", Op: OpPrepareDebit, TxID: "t1", From: "a", Amount: 100}))
	mustOK(t, s.Apply(Command{Key: "a1", Op: OpAbort, TxID: "t1"}))
	if r := s.Apply(Command{Key: "c1x", Op: OpCommit, TxID: "t1"}); r.Code != CodeTxAborted {
		t.Fatalf("commit after abort: %s", r.Code)
	}
	mustOK(t, s.Apply(Command{Key: "p2", Op: OpPrepareDebit, TxID: "t2", From: "a", Amount: 100}))
	mustOK(t, s.Apply(Command{Key: "c2", Op: OpCommit, TxID: "t2"}))
	if r := s.Apply(Command{Key: "a2", Op: OpAbort, TxID: "t2"}); r.Code != CodeTxCommitted {
		t.Fatalf("abort after commit: %s", r.Code)
	}
	if r := s.Apply(Command{Key: "c3", Op: OpCommit, TxID: "never"}); r.Code != CodeNoTx {
		t.Fatalf("commit unknown: %s", r.Code)
	}
}

func TestTwoPCSnapshotRestoreMidTransaction(t *testing.T) {
	s := twoPCSetup(t)
	mustOK(t, s.Apply(Command{Key: "p", Op: OpPrepareDebit, TxID: "t", From: "a", Amount: 250}))
	mustOK(t, s.Apply(Command{Key: "q", Op: OpPrepareCredit, TxID: "u", From: "a", Amount: 10}))
	snap, err := s.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	r, err := Restore(snap)
	if err != nil {
		t.Fatal(err)
	}
	snap2, _ := r.Snapshot()
	if !bytes.Equal(snap, snap2) {
		t.Fatal("snapshot not stable across restore")
	}
	// The restored shard can finish both transactions and replays stay idempotent.
	mustOK(t, r.Apply(Command{Key: "cm", Op: OpCommit, TxID: "t"}))
	mustOK(t, r.Apply(Command{Key: "cm2", Op: OpCommit, TxID: "u"}))
	if again := r.Apply(Command{Key: "cm", Op: OpCommit, TxID: "t"}); !again.Replayed {
		t.Fatal("replay not served from key table")
	}
	rep, err := r.CheckInvariants()
	if err != nil || rep.Out != 250 || rep.In != 10 || rep.Held != 0 {
		t.Fatalf("%+v %v", rep, err)
	}
}

func TestTwoPCDeterminism(t *testing.T) {
	cmds := []Command{
		{Key: "c", Op: OpCreateAccount, From: "a"},
		{Key: "d", Op: OpDeposit, From: "a", Amount: 900},
		{Key: "p1", Op: OpPrepareDebit, TxID: "t1", From: "a", Amount: 300},
		{Key: "p2", Op: OpPrepareDebit, TxID: "t2", From: "a", Amount: 300},
		{Key: "a2", Op: OpAbort, TxID: "t2"},
		{Key: "p2b", Op: OpPrepareDebit, TxID: "t2", From: "a", Amount: 300}, // refused: aborted
		{Key: "c1", Op: OpCommit, TxID: "t1"},
		{Key: "p3", Op: OpPrepareCredit, TxID: "t3", From: "a", Amount: 5},
	}
	var snaps [][]byte
	for i := 0; i < 3; i++ {
		s := New()
		for _, c := range cmds {
			s.Apply(c)
		}
		b, _ := s.Snapshot()
		snaps = append(snaps, b)
	}
	if !bytes.Equal(snaps[0], snaps[1]) || !bytes.Equal(snaps[1], snaps[2]) {
		t.Fatal("same commands produced different states")
	}
}

func TestCreditPrepareOverflowAndMissingAccount(t *testing.T) {
	s := twoPCSetup(t)
	if r := s.Apply(Command{Key: "p", Op: OpPrepareCredit, TxID: "t", From: "ghost", Amount: 1}); r.Code != CodeNotFound {
		t.Fatalf("%s", r.Code)
	}
	mustOK(t, s.Apply(Command{Key: "q1", Op: OpPrepareCredit, TxID: "t1", From: "a", Amount: math.MaxInt64 - 1_000}))
	if r := s.Apply(Command{Key: "q2", Op: OpPrepareCredit, TxID: "t2", From: "a", Amount: 1}); r.Code != CodeOverflow {
		t.Fatalf("overflow not caught: %s", r.Code)
	}
}

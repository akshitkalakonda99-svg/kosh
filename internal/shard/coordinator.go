package shard

import (
	"errors"
	"fmt"
	"sort"
	"sync"
	"time"

	"github.com/akshitkalakonda99-svg/kosh/internal/ledger"
)

// Outcome of a transfer. Err (returned separately) means "unknown, retry with
// the same key"; Outcome is only meaningful when err == nil.
type Outcome struct {
	Code       ledger.Code // CodeOK when committed, else why it failed
	Committed  bool
	CrossShard bool
}

// Coordinator routes accounts to shards and runs 2PC for cross-shard
// transfers. Safe for concurrent use.
//
// Protocol for transfer(key, A -> B) with A on shard S1 and B on shard S2:
//
//  1. log BEGIN                        (durable)
//  2. S1.PrepareDebit, S2.PrepareCredit  (both vote yes, or ...)
//  3. log DECISION commit|abort        (durable; the point of no return)
//  4. S1.Commit|Abort, S2.Commit|Abort (retried until acked; idempotent)
//  5. log DONE
//
// A crash anywhere is repaired by Recover: no DECISION means abort, a
// DECISION without DONE means re-send step 4.
type Coordinator struct {
	router Router
	shards []Applier
	dlog   DecisionLog

	// cut serialises "global snapshots" against shard writes: every command
	// takes RLock, CheckGlobal takes Lock, so the checker sees a state
	// between steps, with in-flight 2PC transactions visible. (A real
	// deployment would use a distributed snapshot; see docs.)
	cut sync.RWMutex

	mu    sync.Mutex // guards view and locks
	view  map[string]*txView
	locks map[string]*sync.Mutex

	// Hook, if set, is called at named steps; a non-nil return simulates a
	// coordinator crash at that point (Transfer returns the error at once).
	Hook func(step string) error
}

var ErrCrash = errors.New("simulated coordinator crash")

func NewCoordinator(shards []Applier, dlog DecisionLog) (*Coordinator, error) {
	es, err := dlog.Entries()
	if err != nil {
		return nil, err
	}
	view, err := fold(es)
	if err != nil {
		return nil, err
	}
	return &Coordinator{
		router: NewRouter(len(shards)), shards: shards, dlog: dlog,
		view: view, locks: map[string]*sync.Mutex{},
	}, nil
}

func (c *Coordinator) Router() Router { return c.router }

func (c *Coordinator) hook(step string) error {
	if c.Hook != nil {
		return c.Hook(step)
	}
	return nil
}

func (c *Coordinator) apply(shard int, cmd ledger.Command) (ledger.Result, error) {
	c.cut.RLock()
	defer c.cut.RUnlock()
	return c.shards[shard].Apply(cmd)
}

// CreateAccount and Deposit go to the account's shard.
func (c *Coordinator) CreateAccount(key, account string) (ledger.Result, error) {
	return c.apply(c.router.ShardOf(account), ledger.Command{Key: key, Op: ledger.OpCreateAccount, From: account})
}

func (c *Coordinator) Deposit(key, account string, amount int64) (ledger.Result, error) {
	return c.apply(c.router.ShardOf(account), ledger.Command{Key: key, Op: ledger.OpDeposit, From: account, Amount: amount})
}

func (c *Coordinator) Balance(account string) (int64, bool, error) {
	return c.shards[c.router.ShardOf(account)].Balance(account)
}

func (c *Coordinator) txLock(id string) *sync.Mutex {
	c.mu.Lock()
	defer c.mu.Unlock()
	l := c.locks[id]
	if l == nil {
		l = &sync.Mutex{}
		c.locks[id] = l
	}
	return l
}

func (c *Coordinator) record(e Entry) error {
	if err := c.dlog.Append(e); err != nil {
		return err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	v := c.view[e.TxID]
	if v == nil {
		v = &txView{}
		c.view[e.TxID] = v
	}
	switch e.Phase {
	case PhaseBegin:
		if !v.hasBegin {
			v.Begin, v.hasBegin = e, true
		}
	case PhaseDecision:
		// First decision wins, same as in a replicated log.
		if !v.Decided {
			v.Decided, v.Commit, v.Code = true, e.Commit, e.Code
		}
	case PhaseDone:
		v.Done = true
	}
	v.touched = time.Now()
	return nil
}

// touch marks a transaction as being worked on right now.
func (c *Coordinator) touch(id string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if v := c.view[id]; v != nil {
		v.touched = time.Now()
	}
}

func (c *Coordinator) lookup(id string) (txView, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	v := c.view[id]
	if v == nil {
		return txView{}, false
	}
	return *v, true
}

// Transfer moves amount from -> to exactly once per key. Same-shard transfers
// are a single atomic ledger command; cross-shard ones run 2PC.
func (c *Coordinator) Transfer(key, from, to string, amount int64) (Outcome, error) {
	if key == "" || amount <= 0 || from == "" || to == "" || from == to {
		return Outcome{Code: ledger.CodeInvalid}, nil
	}
	s1, s2 := c.router.ShardOf(from), c.router.ShardOf(to)
	if s1 == s2 {
		r, err := c.apply(s1, ledger.Command{Key: key, Op: ledger.OpTransfer, From: from, To: to, Amount: amount})
		if err != nil {
			return Outcome{}, err
		}
		return Outcome{Code: r.Code, Committed: r.Code == ledger.CodeOK}, nil
	}

	l := c.txLock(key)
	l.Lock()
	defer l.Unlock()
	c.touch(key)

	begin := Entry{TxID: key, Phase: PhaseBegin, From: from, To: to, Amount: amount}
	if v, ok := c.lookup(key); ok && v.hasBegin {
		if v.Begin.From != from || v.Begin.To != to || v.Begin.Amount != amount {
			return Outcome{Code: ledger.CodeKeyReuse}, nil
		}
		if v.Done {
			return Outcome{Code: v.Code, Committed: v.Commit, CrossShard: true}, nil
		}
	} else {
		if err := c.record(begin); err != nil {
			return Outcome{}, err
		}
	}
	if err := c.hook("after-begin"); err != nil {
		return Outcome{}, err
	}
	return c.drive(key)
}

// drive advances a logged transaction to completion from wherever it is.
// Caller holds the tx lock.
func (c *Coordinator) drive(id string) (Outcome, error) {
	v, _ := c.lookup(id)
	b := v.Begin
	s1, s2 := c.router.ShardOf(b.From), c.router.ShardOf(b.To)

	if !v.Decided {
		// Phase 1: collect votes. Prepares are idempotent, so retrying after
		// a crash is safe; a vote "no" is remembered by the shard's key table.
		code := ledger.CodeOK
		r, err := c.apply(s1, ledger.Command{Key: id + "/prepare-debit", Op: ledger.OpPrepareDebit, TxID: id, From: b.From, Amount: b.Amount})
		if err != nil {
			return Outcome{}, err
		}
		if r.Code != ledger.CodeOK {
			code = r.Code
		}
		if err := c.hook("after-prepare-debit"); err != nil {
			return Outcome{}, err
		}
		// Even if the debit voted no we skip the credit prepare: abort below
		// also tombstones the destination.
		if code == ledger.CodeOK {
			r, err = c.apply(s2, ledger.Command{Key: id + "/prepare-credit", Op: ledger.OpPrepareCredit, TxID: id, From: b.To, Amount: b.Amount})
			if err != nil {
				return Outcome{}, err
			}
			if r.Code != ledger.CodeOK {
				code = r.Code
			}
		}
		if err := c.hook("after-prepare"); err != nil {
			return Outcome{}, err
		}
		if err := c.record(Entry{TxID: id, Phase: PhaseDecision, Commit: code == ledger.CodeOK, Code: code}); err != nil {
			return Outcome{}, err
		}
		v, _ = c.lookup(id)
		if err := c.hook("after-decision"); err != nil {
			return Outcome{}, err
		}
	}

	// Phase 2: deliver the decision to both shards. Debit first, so that
	// money never exists on the destination before it has left the source.
	op := ledger.OpAbort
	name := "abort"
	if v.Commit {
		op, name = ledger.OpCommit, "commit"
	}
	for i, sh := range []int{s1, s2} {
		side := []string{"debit", "credit"}[i]
		r, err := c.apply(sh, ledger.Command{Key: id + "/" + name + "-" + side, Op: op, TxID: id})
		if err != nil {
			return Outcome{}, err
		}
		if r.Code != ledger.CodeOK {
			// The decision is final, so a shard refusing it means a bug.
			return Outcome{}, fmt.Errorf("shard %d refused %s of tx %q: %s", sh, name, id, r.Code)
		}
		if err := c.hook("after-" + name + "-" + side); err != nil {
			return Outcome{}, err
		}
	}
	if err := c.record(Entry{TxID: id, Phase: PhaseDone}); err != nil {
		return Outcome{}, err
	}
	return Outcome{Code: v.Code, Committed: v.Commit, CrossShard: true}, nil
}

// Recover finishes every unfinished transaction found in the decision log:
// no decision means abort (nobody can have committed), a decision is re-sent.
// Call it on startup, and again after a failed Transfer once shards are back.
func (c *Coordinator) Recover() (n int, err error) {
	c.mu.Lock()
	var ids []string
	for id, v := range c.view {
		if v.hasBegin && !v.Done {
			ids = append(ids, id)
		}
	}
	c.mu.Unlock()
	sort.Strings(ids)
	for _, id := range ids {
		if err := c.recoverOne(id); err != nil {
			return n, err
		}
		n++
	}
	return n, nil
}

func (c *Coordinator) recoverOne(id string) error {
	l := c.txLock(id)
	l.Lock()
	defer l.Unlock()
	return c.recoverLocked(id)
}

// RecoverIdle is Recover for a running coordinator: it only touches
// transactions that made no progress for at least idle and that no live
// Transfer call is working on. This is how a transaction abandoned by its
// client (or stranded by a shard outage) still gets resolved.
func (c *Coordinator) RecoverIdle(idle time.Duration) (n int, err error) {
	c.mu.Lock()
	var ids []string
	now := time.Now()
	for id, v := range c.view {
		if v.hasBegin && !v.Done && now.Sub(v.touched) >= idle {
			ids = append(ids, id)
		}
	}
	c.mu.Unlock()
	sort.Strings(ids)
	for _, id := range ids {
		l := c.txLock(id)
		if !l.TryLock() {
			continue
		}
		err := c.recoverLocked(id)
		l.Unlock()
		if err != nil {
			return n, err
		}
		n++
	}
	return n, nil
}

func (c *Coordinator) recoverLocked(id string) error {
	v, _ := c.lookup(id)
	if v.Done {
		return nil
	}
	if !v.Decided {
		if err := c.record(Entry{TxID: id, Phase: PhaseDecision, Commit: false, Code: ledger.CodeTxAborted}); err != nil {
			return err
		}
	}
	_, err := c.drive(id)
	return err
}

// Unfinished lists transactions with no DONE record, with their amounts.
func (c *Coordinator) unfinished() (count int, total, committed int64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, v := range c.view {
		if v.hasBegin && !v.Done {
			count++
			total += v.Begin.Amount
			if v.Decided && v.Commit {
				committed += v.Begin.Amount
			}
		}
	}
	return
}

// GlobalReport is the cross-shard view of money.
type GlobalReport struct {
	Balances   int64 // sum of account balances over all shards
	Held       int64 // reserved by prepared debits
	InTransit  int64 // committed-out but not yet credited (out - in)
	Minted     int64
	Shards     int
	Unfinished int // 2PC transactions without a DONE record
}

// CheckGlobal verifies, at a consistent cut across all shards (including
// while 2PC transactions are in flight):
//
//   - every shard's own invariants hold;
//   - balances + held + in-transit == total minted (no money created or lost);
//   - in-transit is >= 0 and no more than the committed-but-unfinished
//     transactions can explain, and held funds are no more than unfinished
//     transactions can explain;
//   - with no unfinished transactions, nothing is held, in transit or pending.
func (c *Coordinator) CheckGlobal() (GlobalReport, error) {
	c.cut.Lock()
	defer c.cut.Unlock()
	var g GlobalReport
	var out, in int64
	pending := 0
	g.Shards = len(c.shards)
	for i, sh := range c.shards {
		r, err := sh.Report()
		if err != nil {
			return g, fmt.Errorf("shard %d: %w", i, err)
		}
		g.Balances += r.Total
		g.Held += r.Held
		g.Minted += r.Minted
		out += r.Out
		in += r.In
		pending += r.Pending
	}
	g.InTransit = out - in
	count, total, committed := c.unfinished()
	g.Unfinished = count
	if g.Balances+g.Held+g.InTransit != g.Minted {
		return g, fmt.Errorf("global money not conserved: balances %d + held %d + in-transit %d != minted %d",
			g.Balances, g.Held, g.InTransit, g.Minted)
	}
	if g.InTransit < 0 {
		return g, fmt.Errorf("credited %d more than was debited", -g.InTransit)
	}
	if g.InTransit > committed {
		return g, fmt.Errorf("%d in transit but only %d belongs to committed unfinished transactions", g.InTransit, committed)
	}
	if g.Held > total {
		return g, fmt.Errorf("%d held but unfinished transactions only account for %d", g.Held, total)
	}
	if count == 0 && (g.Held != 0 || g.InTransit != 0 || pending != 0) {
		return g, fmt.Errorf("no unfinished transactions but held=%d in-transit=%d pending=%d", g.Held, g.InTransit, pending)
	}
	return g, nil
}

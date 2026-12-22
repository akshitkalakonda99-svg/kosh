# `internal/shard/coordinator.go`

The **coordinator** runs two-phase commit across shards. It is the referee: it asks both shards "can you?", writes down the verdict, then tells both. The verdict is written *before* anyone is told, so a crash never leaves the question open.

## Lines 1–11

```go
package shard

import (
	"errors"
	"fmt"
	"sort"
	"sync"
	"time"

	"github.com/akshitkalakonda99-svg/kosh/internal/ledger"
)
```

Package `shard` and its imports: `errors` (make error values), `fmt`, `sort`, `sync` (locks), `time`, and our `ledger` package.

## Lines 12–19

```go

// Outcome of a transfer. Err (returned separately) means "unknown, retry with
// the same key"; Outcome is only meaningful when err == nil.
type Outcome struct {
	Code       ledger.Code // CodeOK when committed, else why it failed
	Committed  bool
	CrossShard bool
}
```

`Outcome` is the answer to a transfer: the code, whether money moved, and whether it needed 2PC. The comment states the contract used everywhere: a returned `error` means **unknown** ("I cannot tell you if it happened; retry with the same key"), while an `Outcome` is definite.

## Lines 20–33

```go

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
```

The protocol in five steps. Memorise this for interviews. "Durable" means it survives a crash. "Point of no return" means that after the decision is logged, it will be carried out however many crashes happen.

## Lines 34–52

```go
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
```

- `router` picks a shard for an account. `shards` is a slice of `Applier` (an interface), so a shard can be in-memory, a Raft group, or a network client, and this code does not care. `dlog` likewise is an interface.
- `cut` is a **read/write lock**: many holders of `RLock` at once (normal writes), or exactly one holder of `Lock` (the global checker). The checker therefore never sees a command half-applied.
- `mu` guards the two maps. `view` is the coordinator's in-memory summary of each transaction. `locks` holds one mutex per transaction id.
- `Hook` is a function field, used only by tests to inject a crash at a named step.

## Lines 53–55

```go

var ErrCrash = errors.New("simulated coordinator crash")

```

A predeclared error value for simulated crashes. Callers could compare with `errors.Is`.

## Lines 56–69

```go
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
```

The constructor reads the whole decision log, `fold`s it into the view, and builds the coordinator. So a coordinator that starts after a crash already knows every unfinished transaction. `len(shards)` sets the number of shards for the router.

## Lines 70–78

```go

func (c *Coordinator) Router() Router { return c.router }

func (c *Coordinator) hook(step string) error {
	if c.Hook != nil {
		return c.Hook(step)
	}
	return nil
}
```

`Router()` exposes the router (tests use it to pick accounts on particular shards). `hook` calls the test hook if one is set; a nil function field is checked first because calling it would panic.

## Lines 79–84

```go

func (c *Coordinator) apply(shard int, cmd ledger.Command) (ledger.Result, error) {
	c.cut.RLock()
	defer c.cut.RUnlock()
	return c.shards[shard].Apply(cmd)
}
```

Every shard write goes through here holding the read side of `cut`. `defer` runs `RUnlock` when the function returns, whichever way it returns.

## Lines 85–97

```go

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
```

Single-shard operations: hash the account to find its shard and send one ledger command. `Balance` is a read, so it takes no `cut` lock.

## Lines 98–108

```go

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
```

`txLock` returns the mutex for one transaction id, creating it on first use. `mu` protects the map itself. This stops two goroutines (a client retry and the recovery sweeper, say) driving the same transaction at once, while different transactions run in parallel.

## Lines 109–136

```go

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
```

`record` first appends to the durable log and only if that succeeds updates memory. The order matters: memory must never claim something the disk does not.
- Lines 116–120: find or create the view for this transaction.
- Lines 121–133: apply the entry. First `BEGIN` wins, first `DECISION` wins (the same rule the replicated log enforces), `DONE` sets a flag.
- Line 134: remember when it last made progress, for the idle sweeper.

## Lines 137–155

```go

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
```

`touch` refreshes that timestamp. `lookup` returns a **copy** of the view (`*v`), so the caller can read it without holding the lock.

## Lines 156–171

```go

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

```

`Transfer`, the public entry point.
- Lines 160–162: basic validation.
- Lines 163–170: if both accounts hash to the same shard, one `OpTransfer` command does it atomically. No 2PC, no decision log. This is the fast path.

## Lines 172–189

```go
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
```

Cross-shard.
- Lines 172–175: lock this key and mark it busy.
- Line 177: the `BEGIN` entry. The client's key *is* the transaction id.
- Lines 178–184: a known key. Different arguments → `CodeKeyReuse`. Already `DONE` → return the same answer as before without touching the shards. That is idempotency at coordinator level.
- Lines 185–189: a new key → log `BEGIN`. If logging fails, nothing has happened to any money.

## Lines 190–195

```go
	if err := c.hook("after-begin"); err != nil {
		return Outcome{}, err
	}
	return c.drive(key)
}

```

The test hook, then `drive` does the rest. If the key was known but unfinished, `drive` resumes from wherever it stopped.

## Lines 196–216

```go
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
```

`drive` moves a logged transaction forward. If no decision exists, run **phase 1 (prepare)**. `code` starts OK and becomes the first "no".
- The command key `id/prepare-debit` is derived from the transaction id, so a repeated attempt is recognised by the shard and not applied twice.
- An `err` here (shard unreachable) returns at once with the outcome unknown. No decision has been made yet.

## Lines 217–230

```go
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
```

Prepare the credit only if the debit voted yes. If it voted no there is nothing to ask; the abort in phase 2 will leave a tombstone on the destination.

## Lines 231–238

```go
		if err := c.record(Entry{TxID: id, Phase: PhaseDecision, Commit: code == ledger.CodeOK, Code: code}); err != nil {
			return Outcome{}, err
		}
		v, _ = c.lookup(id)
		if err := c.hook("after-decision"); err != nil {
			return Outcome{}, err
		}
	}
```

Write the **decision**: commit only if every vote was OK, and keep the failing code so retries report the same reason. Then re-read the view: line 234 takes what the log actually holds, which under the first-decision-wins rule is the authoritative value.

## Lines 239–246

```go

	// Phase 2: deliver the decision to both shards. Debit first, so that
	// money never exists on the destination before it has left the source.
	op := ledger.OpAbort
	name := "abort"
	if v.Commit {
		op, name = ledger.OpCommit, "commit"
	}
```

**Phase 2**: choose commit or abort from the logged decision.

## Lines 247–260

```go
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
```

Send it to the debit shard first, then the credit shard. `[]string{"debit","credit"}[i]` picks the label. Debit first means money is never visible on the destination while still held at the source. A shard *refusing* a decided outcome is impossible in correct code, so it is reported loudly. An unreachable shard returns an error, and recovery re-sends later; commit and abort are idempotent.

## Lines 261–265

```go
	if err := c.record(Entry{TxID: id, Phase: PhaseDone}); err != nil {
		return Outcome{}, err
	}
	return Outcome{Code: v.Code, Committed: v.Commit, CrossShard: true}, nil
}
```

Only when both shards have acknowledged is `DONE` logged, which means "nothing left to do". Then report the outcome.

## Lines 266–288

```go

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

```

`Recover` finds every transaction with `BEGIN` but no `DONE`. It collects ids while holding the lock, releases it (never hold a lock across network calls), sorts them so the order is predictable, and finishes each. Named return values `(n int, err error)` let it report how many were fixed before any failure.

## Lines 289–295

```go
func (c *Coordinator) recoverOne(id string) error {
	l := c.txLock(id)
	l.Lock()
	defer l.Unlock()
	return c.recoverLocked(id)
}

```

Lock the transaction, then run the shared recovery logic.

## Lines 296–325

```go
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

```

`RecoverIdle` is the background **sweeper**. Only transactions idle for at least `idle` qualify. `TryLock` skips a transaction that a live request is working on, instead of waiting for it.

## Lines 326–339

```go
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

```

The recovery rule, called **presumed abort**: if no decision was logged, log "abort" (nobody can have committed, because commits are only sent after the decision is logged). Then `drive` delivers whatever the decision is.

## Lines 340–355

```go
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

```

Sums the amounts of unfinished transactions, and the part of them already decided as commit. The checker uses these as upper bounds. A bare `return` returns the named result variables.

## Lines 356–365

```go
// GlobalReport is the cross-shard view of money.
type GlobalReport struct {
	Balances   int64 // sum of account balances over all shards
	Held       int64 // reserved by prepared debits
	InTransit  int64 // committed-out but not yet credited (out - in)
	Minted     int64
	Shards     int
	Unfinished int // 2PC transactions without a DONE record
}

```

`GlobalReport`: money totals across all shards. `InTransit` is money that has left the source but not yet arrived.

## Lines 366–375

```go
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
```

What the global check proves.

## Lines 376–394

```go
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
```

Take the write side of `cut` to freeze writes, then ask each shard for its report (which also runs that shard's own invariant check) and add them up. `out - in` across all shards is exactly the money in transit.

## Lines 395–414

```go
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
```

The assertions:
1. balances + held + in transit == minted (**conservation**);
2. never more arrived than left;
3. money in transit must belong to committed, unfinished transactions;
4. held money must belong to unfinished transactions;
5. if nothing is unfinished, nothing may be held, in transit or pending.

Together these catch lost money, duplicated money and stuck money.

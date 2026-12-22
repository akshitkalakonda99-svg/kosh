# `internal/ledger/twopc.go`

The **participant** side of two-phase commit (2PC). A transfer between two shards cannot be one command, because each shard has its own log. So it becomes: *prepare* both sides (can this happen? reserve it), then *commit* or *abort* both.

## Lines 1–7

```go
package ledger

import (
	"fmt"
	"math"
)

```

Same package as `ledger.go`, so it can use `State`'s private fields.

## Lines 8–19

```go
// Participant side of two-phase commit. A cross-shard transfer is split into
// a debit on the source shard and a credit on the destination shard:
//
//	PrepareDebit  moves Amount out of the balance into "held" (funds reserved)
//	PrepareCredit checks the account exists and reserves headroom (no balance change)
//	Commit        debit: held is released (money leaves, out += Amount)
//	              credit: balance += Amount (money arrives, in += Amount)
//	Abort         debit: held returns to the balance; credit: reservation dropped
//
// Everything here stays deterministic and goes through Apply, so each phase is
// idempotent by key, and Raft can replicate it on Day 3.

```

The comment is the table of what each step does. The key idea: after `PrepareDebit` the money is out of the spendable balance but has not left the shard, so it cannot be spent twice and can still be given back.

## Lines 20–35

```go
type txState uint8

const (
	txPrepared txState = iota + 1
	txCommitted
	txAborted
)

type txKind uint8

const (
	kindDebit txKind = iota + 1
	kindCredit
	kindTombstone // abort arrived before (or without) prepare: blocks a late prepare
)

```

Two small enumerations.
- `txState`: prepared → committed, or prepared → aborted. These are the only moves.
- `txKind`: is this shard the debit side, the credit side, or neither (a **tombstone**: a marker that says "this transaction was aborted, refuse anything that arrives later").

## Lines 36–42

```go
type txRecord struct {
	Kind    txKind  `json:"kind"`
	Account string  `json:"account,omitempty"`
	Amount  int64   `json:"amount,omitempty"`
	State   txState `json:"state"`
}

```

`txRecord` is what the shard remembers about one transaction.

## Lines 43–54

```go
func (s *State) execTx(c Command) Result {
	switch c.Op {
	case OpPrepareDebit, OpPrepareCredit:
		return s.prepare(c)
	case OpCommit:
		return s.commit(c)
	case OpAbort:
		return s.abort(c)
	}
	return Result{Code: CodeInvalid}
}

```

`execTx` routes the four ops to their functions. Anything else, including `Op` 0, is invalid.

## Lines 55–63

```go
func (s *State) prepare(c Command) Result {
	if c.TxID == "" || c.Amount <= 0 || c.From == "" || c.To != "" {
		return Result{Code: CodeInvalid} // the single account goes in From
	}
	kind := kindDebit
	if c.Op == OpPrepareCredit {
		kind = kindCredit
	}
	if t, ok := s.txs[c.TxID]; ok {
```

`prepare` serves both prepares. Line 56 validates: a transaction id, a positive amount, the one account in `From`, and nothing in `To`. `kind` defaults to debit and flips for a credit.

## Lines 64–74

```go
		switch {
		case t.State == txAborted && t.Kind == kindTombstone:
			return Result{Code: CodeTxAborted}
		case t.Kind != kind || t.Account != c.From || t.Amount != c.Amount:
			return Result{Code: CodeTxMismatch}
		case t.State == txAborted:
			return Result{Code: CodeTxAborted}
		}
		return Result{Code: CodeOK, Balance: s.balances[c.From]} // already prepared/committed
	}
	bal, ok := s.balances[c.From]
```

If this shard already knows the transaction id:
- tombstone → the abort got here first (a delayed prepare after a timeout). Refuse.
- same id but different kind, account or amount → `CodeTxMismatch`, a bug or misuse.
- previously aborted → still aborted.
- otherwise it is already prepared or committed → say OK again. This makes prepare idempotent even under a different command key.
The order of `case`s matters: a tombstone has no account or amount, so it must be tested before the mismatch case.

## Lines 75–93

```go
	if !ok {
		return Result{Code: CodeNotFound}
	}
	if kind == kindDebit {
		if bal < c.Amount {
			return Result{Code: CodeInsufficient, Balance: bal}
		}
		s.balances[c.From] = bal - c.Amount
		s.held += c.Amount
	} else {
		if p := s.pendingIn[c.From]; p > math.MaxInt64-c.Amount || bal > math.MaxInt64-c.Amount-p {
			return Result{Code: CodeOverflow}
		}
		s.pendingIn[c.From] += c.Amount
	}
	s.txs[c.TxID] = txRecord{Kind: kind, Account: c.From, Amount: c.Amount, State: txPrepared}
	return Result{Code: CodeOK, Balance: s.balances[c.From]}
}

```

First-time prepare. The account must exist.
- **Debit:** refuse if the balance is too small; otherwise move the amount from the balance into `held`. A refusal here is a "no" vote.
- **Credit:** no balance change. Check that balance + already promised credits + this one still fits in `int64`, then record the promise. This guarantees a later commit can never fail, which 2PC requires: once you vote yes, you must be able to commit.
- Line 90 stores the record; line 91 votes yes.

## Lines 94–123

```go
func (s *State) commit(c Command) Result {
	if c.TxID == "" {
		return Result{Code: CodeInvalid}
	}
	t, ok := s.txs[c.TxID]
	if !ok {
		return Result{Code: CodeNoTx}
	}
	switch t.State {
	case txCommitted:
		return Result{Code: CodeOK, Balance: s.balances[t.Account]}
	case txAborted:
		return Result{Code: CodeTxAborted}
	}
	if t.Kind == kindDebit {
		s.held -= t.Amount
		s.out += t.Amount
	} else {
		s.pendingIn[t.Account] -= t.Amount
		if s.pendingIn[t.Account] == 0 {
			delete(s.pendingIn, t.Account)
		}
		s.balances[t.Account] += t.Amount
		s.in += t.Amount
	}
	t.State = txCommitted
	s.txs[c.TxID] = t
	return Result{Code: CodeOK, Balance: s.balances[t.Account]}
}

```

`commit`:
- unknown transaction → `CodeNoTx` (commit without prepare is a protocol bug);
- already committed → OK (idempotent); aborted → refuse;
- **debit:** the held money leaves: `held -=`, `out +=`;
- **credit:** drop the promise (deleting the map entry at zero keeps the map tidy and comparable), add to the balance, `in +=`;
- mark committed. `t` is a *copy* of the map value, so line 120 writes it back.

## Lines 124–154

```go
func (s *State) abort(c Command) Result {
	if c.TxID == "" {
		return Result{Code: CodeInvalid}
	}
	t, ok := s.txs[c.TxID]
	if !ok {
		// Never prepared here (the vote may still be in flight): leave a
		// tombstone so a late PrepareDebit/Credit is refused.
		s.txs[c.TxID] = txRecord{Kind: kindTombstone, State: txAborted}
		return Result{Code: CodeOK}
	}
	switch t.State {
	case txAborted:
		return Result{Code: CodeOK}
	case txCommitted:
		return Result{Code: CodeTxCommitted}
	}
	if t.Kind == kindDebit {
		s.held -= t.Amount
		s.balances[t.Account] += t.Amount
	} else {
		s.pendingIn[t.Account] -= t.Amount
		if s.pendingIn[t.Account] == 0 {
			delete(s.pendingIn, t.Account)
		}
	}
	t.State = txAborted
	s.txs[c.TxID] = t
	return Result{Code: CodeOK, Balance: s.balances[t.Account]}
}

```

`abort`:
- **never prepared:** write a tombstone and say OK. Networks can reorder messages; without this, a late prepare would hold money forever.
- already aborted → OK. Already committed → refuse; a commit can never be undone by an abort.
- **debit:** give the held money back to the balance. **credit:** just drop the promise.
- mark aborted and write back.

## Lines 155–164

```go
func (s *State) pendingCount() int {
	n := 0
	for _, t := range s.txs {
		if t.State == txPrepared {
			n++
		}
	}
	return n
}

```

Counts undecided transactions for the report. `for _, t := range` ignores the key (`_`).

## Lines 165–180

```go
// rebuildTxIndexes recomputes held/pendingIn from the tx table (after Restore).
func (s *State) rebuildTxIndexes() {
	s.held = 0
	s.pendingIn = map[string]int64{}
	for _, t := range s.txs {
		if t.State != txPrepared {
			continue
		}
		if t.Kind == kindDebit {
			s.held += t.Amount
		} else {
			s.pendingIn[t.Account] += t.Amount
		}
	}
}

```

After restoring a snapshot, rebuild the two derived totals by looking only at transactions still prepared. `continue` skips to the next loop item.

## Lines 181–211

```go
// checkTxBookkeeping verifies the cached held/pendingIn totals agree with the
// transaction table, and that out/in are never negative.
func (s *State) checkTxBookkeeping() error {
	var held int64
	pend := map[string]int64{}
	for _, t := range s.txs {
		if t.State != txPrepared {
			continue
		}
		if t.Kind == kindDebit {
			held += t.Amount
		} else {
			pend[t.Account] += t.Amount
		}
	}
	if held != s.held {
		return fmt.Errorf("held funds %d disagree with prepared debits %d", s.held, held)
	}
	for a, v := range pend {
		if s.pendingIn[a] != v {
			return fmt.Errorf("pending credit for %q is %d, expected %d", a, s.pendingIn[a], v)
		}
	}
	if len(pend) != len(s.pendingIn) {
		return fmt.Errorf("stale pending-credit entries")
	}
	if s.out < 0 || s.in < 0 || s.held < 0 {
		return fmt.Errorf("negative 2PC counter (out=%d in=%d held=%d)", s.out, s.in, s.held)
	}
	return nil
}
```

Self-check: recompute `held` and `pendingIn` from scratch and compare with the running counters. Also: no stale entries (`len` comparison) and no negative counters. If this ever fails, the code has a bug, and the chaos tests would catch it.

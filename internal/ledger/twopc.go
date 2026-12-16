package ledger

import (
	"fmt"
	"math"
)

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

type txRecord struct {
	Kind    txKind  `json:"kind"`
	Account string  `json:"account,omitempty"`
	Amount  int64   `json:"amount,omitempty"`
	State   txState `json:"state"`
}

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

func (s *State) prepare(c Command) Result {
	if c.TxID == "" || c.Amount <= 0 || c.From == "" || c.To != "" {
		return Result{Code: CodeInvalid} // the single account goes in From
	}
	kind := kindDebit
	if c.Op == OpPrepareCredit {
		kind = kindCredit
	}
	if t, ok := s.txs[c.TxID]; ok {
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

func (s *State) pendingCount() int {
	n := 0
	for _, t := range s.txs {
		if t.State == txPrepared {
			n++
		}
	}
	return n
}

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

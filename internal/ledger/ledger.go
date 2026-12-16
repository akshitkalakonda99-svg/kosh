// Package ledger is a deterministic, single-threaded state machine.
//
// It has no clocks, no randomness, no I/O and no goroutines: the same
// sequence of Commands always produces the same state and the same Results.
// That is what lets us replicate it with Raft later (Apply becomes the FSM
// Apply, Snapshot/Restore become the FSM snapshot hooks).
//
// Rules: money is int64 paise; every write carries an idempotency key.
package ledger

import (
	"encoding/json"
	"fmt"
	"math"
)

type Op uint8

const (
	OpCreateAccount Op = iota + 1
	OpDeposit          // mints money: the only way total money grows
	OpTransfer
)

// Command is one write. It is JSON-serialisable so it can live in a Raft log.
type Command struct {
	Key    string `json:"key"`
	Op     Op     `json:"op"`
	From   string `json:"from,omitempty"` // account for create/deposit, source for transfer
	To     string `json:"to,omitempty"`
	Amount int64  `json:"amount,omitempty"` // paise
}

type Code uint8

const (
	CodeOK Code = iota
	CodeInvalid
	CodeNotFound
	CodeExists
	CodeInsufficient
	CodeKeyReuse // same key, different request
	CodeOverflow
)

func (c Code) String() string {
	switch c {
	case CodeOK:
		return "OK"
	case CodeInvalid:
		return "INVALID"
	case CodeNotFound:
		return "NOT_FOUND"
	case CodeExists:
		return "ALREADY_EXISTS"
	case CodeInsufficient:
		return "INSUFFICIENT_FUNDS"
	case CodeKeyReuse:
		return "IDEMPOTENCY_KEY_REUSED"
	case CodeOverflow:
		return "OVERFLOW"
	}
	return fmt.Sprintf("CODE(%d)", uint8(c))
}

// Result is the outcome of a Command. Failures are results too, so a replay of
// a failed command returns the same failure.
type Result struct {
	Code      Code  `json:"code"`
	Balance   int64 `json:"balance"`    // account (or source) balance after the command
	ToBalance int64 `json:"to_balance"` // destination balance after a transfer
	Replayed  bool  `json:"replayed"`   // true when served from the idempotency table
}

type record struct {
	Cmd Command `json:"cmd"`
	Res Result  `json:"res"`
}

// State is the whole ledger. Not safe for concurrent use: callers serialise
// Apply (a mutex today, the Raft log tomorrow).
type State struct {
	balances map[string]int64
	minted   int64 // total ever deposited; the conserved quantity
	seen     map[string]record
}

func New() *State {
	return &State{balances: map[string]int64{}, seen: map[string]record{}}
}

// Apply executes a command exactly once per idempotency key.
func (s *State) Apply(c Command) Result {
	if c.Key == "" {
		return Result{Code: CodeInvalid}
	}
	if prev, ok := s.seen[c.Key]; ok {
		if prev.Cmd != c {
			return Result{Code: CodeKeyReuse}
		}
		r := prev.Res
		r.Replayed = true
		return r
	}
	r := s.exec(c)
	s.seen[c.Key] = record{Cmd: c, Res: r}
	return r
}

func (s *State) exec(c Command) Result {
	switch c.Op {
	case OpCreateAccount:
		if c.From == "" {
			return Result{Code: CodeInvalid}
		}
		if _, ok := s.balances[c.From]; ok {
			return Result{Code: CodeExists}
		}
		s.balances[c.From] = 0
		return Result{Code: CodeOK}

	case OpDeposit:
		if c.Amount <= 0 {
			return Result{Code: CodeInvalid}
		}
		bal, ok := s.balances[c.From]
		if !ok {
			return Result{Code: CodeNotFound}
		}
		if bal > math.MaxInt64-c.Amount || s.minted > math.MaxInt64-c.Amount {
			return Result{Code: CodeOverflow}
		}
		s.balances[c.From] = bal + c.Amount
		s.minted += c.Amount
		return Result{Code: CodeOK, Balance: bal + c.Amount}

	case OpTransfer:
		if c.Amount <= 0 || c.From == "" || c.To == "" || c.From == c.To {
			return Result{Code: CodeInvalid}
		}
		from, ok1 := s.balances[c.From]
		to, ok2 := s.balances[c.To]
		if !ok1 || !ok2 {
			return Result{Code: CodeNotFound}
		}
		if from < c.Amount {
			return Result{Code: CodeInsufficient, Balance: from}
		}
		if to > math.MaxInt64-c.Amount {
			return Result{Code: CodeOverflow}
		}
		s.balances[c.From] = from - c.Amount
		s.balances[c.To] = to + c.Amount
		return Result{Code: CodeOK, Balance: from - c.Amount, ToBalance: to + c.Amount}
	}
	return Result{Code: CodeInvalid}
}

// Balance is a read; it does not go through Apply.
func (s *State) Balance(id string) (int64, bool) {
	b, ok := s.balances[id]
	return b, ok
}

// Report is what the invariant checker found.
type Report struct {
	Total    int64
	Minted   int64
	Accounts int64
}

// CheckInvariants verifies: no negative balance, and the sum of all balances
// equals the total ever minted (i.e. transfers neither create nor destroy money).
func (s *State) CheckInvariants() (Report, error) {
	var total int64
	for id, b := range s.balances {
		if b < 0 {
			return Report{}, fmt.Errorf("account %q has negative balance %d", id, b)
		}
		if total > math.MaxInt64-b {
			return Report{}, fmt.Errorf("total overflows int64")
		}
		total += b
	}
	rep := Report{Total: total, Minted: s.minted, Accounts: int64(len(s.balances))}
	if total != s.minted {
		return rep, fmt.Errorf("money not conserved: balances sum to %d but %d was minted", total, s.minted)
	}
	return rep, nil
}

type snapshot struct {
	Balances map[string]int64  `json:"balances"`
	Minted   int64             `json:"minted"`
	Seen     map[string]record `json:"seen"`
}

// Snapshot serialises the state deterministically (encoding/json sorts map keys).
func (s *State) Snapshot() ([]byte, error) {
	return json.Marshal(snapshot{s.balances, s.minted, s.seen})
}

// Restore replaces the state from a Snapshot.
func Restore(b []byte) (*State, error) {
	var sn snapshot
	if err := json.Unmarshal(b, &sn); err != nil {
		return nil, err
	}
	st := New()
	if sn.Balances != nil {
		st.balances = sn.Balances
	}
	if sn.Seen != nil {
		st.seen = sn.Seen
	}
	st.minted = sn.Minted
	if _, err := st.CheckInvariants(); err != nil {
		return nil, fmt.Errorf("restored snapshot violates invariants: %w", err)
	}
	return st, nil
}

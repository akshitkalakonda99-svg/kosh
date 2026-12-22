# `internal/ledger/ledger.go`

The heart of Kosh: one shard's ledger as a **state machine**. A state machine is "current state + a command → new state + an answer". Everything else in the project exists to deliver commands to this code reliably.

## Lines 1–9

```go
// Package ledger is a deterministic, single-threaded state machine.
//
// It has no clocks, no randomness, no I/O and no goroutines: the same
// sequence of Commands always produces the same state and the same Results.
// That is what lets us replicate it with Raft later (Apply becomes the FSM
// Apply, Snapshot/Restore become the FSM snapshot hooks).
//
// Rules: money is int64 paise; every write carries an idempotency key.
package ledger
```

- Lines starting `//` are comments. A comment block directly above `package` documents the package.
- "Deterministic" means the same commands in the same order always give the same result. No clock, randomness, disk, network or goroutines. Raft copies the *commands* to three machines, not the state, so this property is what keeps the copies identical.
- `package ledger` (line 9): every file in this folder belongs to package `ledger`. Other code imports it by folder path.

## Lines 10–15

```go

import (
	"encoding/json"
	"fmt"
	"math"
)
```

`import` lists other packages used here: `encoding/json` (struct ↔ JSON text), `fmt` (formatted strings and errors), `math` (for `math.MaxInt64`, the biggest 64-bit integer). All are in Go's standard library.

## Lines 16–29

```go

type Op uint8

const (
	OpCreateAccount Op = iota + 1
	OpDeposit          // mints money: the only way total money grows
	OpTransfer
	// Two-phase-commit participant ops (see twopc.go).
	OpPrepareDebit
	OpPrepareCredit
	OpCommit
	OpAbort
)

```

- `type Op uint8` creates a new type `Op` stored as an unsigned 8-bit number. A separate type stops you passing a random number where an operation is expected.
- `const ( ... )` declares constants. `iota` is a counter that starts at 0 on the first line and grows by 1 per line, so `iota + 1` gives 1, 2, 3 … The repeated expression is implied on later lines.
- Starting at 1 means the zero value (0) is *not* a valid operation: a command with a forgotten `Op` is rejected.
- The seven ops: create account, deposit (the only way money enters), transfer within a shard, and the four two-phase-commit steps.

## Lines 30–39

```go
// Command is one write. It is JSON-serialisable so it can live in a Raft log.
type Command struct {
	Key    string `json:"key"`
	Op     Op     `json:"op"`
	From   string `json:"from,omitempty"` // account for create/deposit, source for transfer
	To     string `json:"to,omitempty"`
	Amount int64  `json:"amount,omitempty"` // paise
	TxID   string `json:"tx,omitempty"`     // cross-shard transaction id (2PC ops only)
}

```

`struct` groups fields. `Command` is one write request.
- `Key`: the **idempotency key**, a unique id the client picks. Sending the same key again must not apply twice.
- `Op`: which operation. `From`/`To`: account ids. `Amount`: money in **paise** as `int64`. Floats are never used because `0.1 + 0.2 != 0.3` in binary floating point.
- `TxID`: links the steps of one cross-shard transfer.
- The backtick text is a **struct tag**: `json:"key"` names the JSON field, `omitempty` leaves it out when it is zero or empty.
- Capitalised names (`Key`) are exported (visible to other packages). `encoding/json` can only see exported fields.
- `Command` contains only comparable types, so two commands can be compared with `==` (used in `Apply`).

## Lines 40–55

```go
type Code uint8

const (
	CodeOK Code = iota
	CodeInvalid
	CodeNotFound
	CodeExists
	CodeInsufficient
	CodeKeyReuse // same key, different request
	CodeOverflow
	CodeNoTx        // commit for a transaction this shard never prepared
	CodeTxAborted   // transaction was aborted (prepare or commit refused)
	CodeTxCommitted // abort refused: transaction already committed
	CodeTxMismatch  // same txid reused with different parameters
)

```

`Code` is the outcome type. Here `iota` starts at 0, so `CodeOK` is 0. Each constant is one way a command can end. Business failures ("not enough money") are codes, not Go errors: they are a normal, final, recorded answer.

## Lines 56–83

```go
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
	case CodeNoTx:
		return "NO_SUCH_TX"
	case CodeTxAborted:
		return "TX_ABORTED"
	case CodeTxCommitted:
		return "TX_COMMITTED"
	case CodeTxMismatch:
		return "TX_MISMATCH"
	}
	return fmt.Sprintf("CODE(%d)", uint8(c))
}

```

`func (c Code) String() string` is a **method**: `(c Code)` is the receiver, the value it is called on. A type with `String() string` satisfies the `fmt.Stringer` interface, so `fmt` prints the name instead of the number. The `switch` returns a name per code; Go cases do not fall through, so no `break` is needed. The final line handles an unknown number as `CODE(42)`. `uint8(c)` converts first, otherwise `%d` formatting would be fine but `%s` could call `String` recursively.

## Lines 84–92

```go
// Result is the outcome of a Command. Failures are results too, so a replay of
// a failed command returns the same failure.
type Result struct {
	Code      Code  `json:"code"`
	Balance   int64 `json:"balance"`    // account (or source) balance after the command
	ToBalance int64 `json:"to_balance"` // destination balance after a transfer
	Replayed  bool  `json:"replayed"`   // true when served from the idempotency table
}

```

`Result` is what comes back: the code, the balance(s) after the command, and `Replayed`, which tells the caller "this is the saved answer to an earlier identical request".

## Lines 93–97

```go
type record struct {
	Cmd Command `json:"cmd"`
	Res Result  `json:"res"`
}

```

`record` (lower case, so private) is what the idempotency table stores per key: the command that was sent and the answer it got. Both are needed: the answer to replay it, the command to detect misuse of the key.

## Lines 98–113

```go
// State is the whole ledger. Not safe for concurrent use: callers serialise
// Apply (a mutex today, the Raft log tomorrow).
type State struct {
	balances map[string]int64
	minted   int64 // total ever deposited; the conserved quantity
	seen     map[string]record

	// 2PC bookkeeping (twopc.go). out/in count money that left/arrived via
	// committed cross-shard transfers. Money held for a prepared debit is
	// not in balances but is still counted by the invariant.
	txs       map[string]txRecord
	held      int64            // sum of prepared-debit amounts
	pendingIn map[string]int64 // account -> sum of prepared-credit amounts
	out, in   int64
}

```

`State` is all the data of one shard.
- `map[string]int64` is a hash map from account id to balance.
- `minted`: total ever deposited. Money is conserved relative to this number.
- `seen`: idempotency table.
- `txs`: every two-phase-commit transaction this shard has heard of.
- `held`: money taken out of a balance by a prepared debit but not yet gone. `pendingIn`: credits promised but not yet added.
- `out`/`in`: totals of committed cross-shard money leaving and arriving. They let one shard prove its own books even though money moved elsewhere.
- The comment says "not safe for concurrent use": two goroutines writing a map at once crashes a Go program, so the caller must serialise calls.

## Lines 114–122

```go
func New() *State {
	return &State{
		balances:  map[string]int64{},
		seen:      map[string]record{},
		txs:       map[string]txRecord{},
		pendingIn: map[string]int64{},
	}
}

```

`New` is a constructor (a naming convention, not a language feature). `&State{...}` builds a struct and returns a pointer to it. Maps must be created (`map[string]int64{}`) before writing; writing to a nil map panics.

## Lines 123–140

```go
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

```

The most important function in the project: **exactly-once application**.
- Lines 125–127: a write without a key is refused and not recorded.
- Line 128: `prev, ok := s.seen[c.Key]` is the "comma ok" map lookup; `ok` says whether the key existed. `if x := ...; ok {` declares and tests in one line.
- Lines 129–131: same key but a different command is a client bug → `CodeKeyReuse`, nothing happens.
- Lines 132–134: same key, same command is a retry → return the saved result, marked `Replayed`. `r := prev.Res` copies the struct, so changing `r` does not change the table.
- Lines 136–138: new key → execute, remember, return. Failures are remembered too: a transfer refused for lack of funds stays refused even if money arrives later, so the client gets one consistent answer.

## Lines 141–152

```go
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

```

`exec` performs a new command. `switch c.Op` picks the branch.
`OpCreateAccount`: an empty id is invalid; an existing account is `CodeExists`; otherwise set its balance to 0.

## Lines 153–167

```go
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

```

`OpDeposit`:
- amount must be positive (a negative deposit would be a secret withdrawal);
- account must exist;
- overflow guard: `bal + amount` could wrap around to a negative number, so test `bal > MaxInt64 - amount` *before* adding. The same test protects `minted`;
- then update both the balance and `minted` together, keeping the invariant true.

## Lines 168–189

```go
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
	return s.execTx(c)
}

```

`OpTransfer` (both accounts on this shard):
- lines 169–171: reject non-positive amounts, empty ids and self-transfers;
- lines 172–176: both accounts must exist (`ok1`, `ok2`);
- lines 177–179: no overdraft;
- lines 180–182: destination must not overflow;
- lines 183–185: subtract and add. Because one goroutine runs this, no one can observe the halfway state: a same-shard transfer is atomic for free.
- Line 187: any other op is a 2PC step, handled in `twopc.go`. `}` on 188 closes `exec`.

## Lines 190–195

```go
// Balance is a read; it does not go through Apply.
func (s *State) Balance(id string) (int64, bool) {
	b, ok := s.balances[id]
	return b, ok
}

```

`Balance` is read-only. It returns the balance and whether the account exists, so a caller can tell "zero" from "missing".

## Lines 196–205

```go
// Report is what the invariant checker found.
type Report struct {
	Total    int64 // sum of account balances
	Minted   int64
	Accounts int64
	Held     int64 // money reserved by prepared cross-shard debits
	Out, In  int64 // committed cross-shard debits / credits on this shard
	Pending  int   // prepared-but-undecided transactions
}

```

`Report` is the output of the checker: total of balances, minted, account count, held money, committed money out and in, and the number of transactions still undecided.

## Lines 206–218

```go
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
```

`CheckInvariants` first walks every account (`for id, b := range map`). A negative balance is impossible in correct code, so finding one is an error. It adds balances with an overflow check. `fmt.Errorf` builds an `error` value with a formatted message; `%q` quotes the string.

## Lines 219–232

```go
	rep := Report{Total: total, Minted: s.minted, Accounts: int64(len(s.balances)),
		Held: s.held, Out: s.out, In: s.in, Pending: s.pendingCount()}
	if err := s.checkTxBookkeeping(); err != nil {
		return rep, err
	}
	// Local conservation: balances + held == minted - out + in. With no
	// cross-shard activity this is exactly balances == minted.
	if total+s.held != s.minted-s.out+s.in {
		return rep, fmt.Errorf("money not conserved: balances %d + held %d != minted %d - out %d + in %d",
			total, s.held, s.minted, s.out, s.in)
	}
	return rep, nil
}

```

- Builds the report.
- Checks that the cached counters agree with the transaction table.
- The **conservation law**: `balances + held == minted − out + in`. Every paisa deposited here, minus what left for other shards, plus what arrived, is either in an account or on hold.
- `return rep, nil`: Go returns multiple values; `nil` error means success.

## Lines 233–241

```go
type snapshot struct {
	Balances map[string]int64    `json:"balances"`
	Minted   int64               `json:"minted"`
	Seen     map[string]record   `json:"seen"`
	Txs      map[string]txRecord `json:"txs,omitempty"`
	Out      int64               `json:"out,omitempty"`
	In       int64               `json:"in,omitempty"`
}

```

`snapshot` is the on-disk shape of the state. Fields must be exported for JSON, hence a separate struct from `State`. `held` and `pendingIn` are not saved because they can be recomputed from `txs`.

## Lines 242–246

```go
// Snapshot serialises the state deterministically (encoding/json sorts map keys).
func (s *State) Snapshot() ([]byte, error) {
	return json.Marshal(snapshot{Balances: s.balances, Minted: s.minted, Seen: s.seen, Txs: s.txs, Out: s.out, In: s.in})
}

```

`Snapshot` turns the state into bytes. Go's JSON encoder writes map keys in sorted order, so two replicas with equal state produce byte-identical snapshots. Tests use that to compare replicas. Raft uses snapshots so it can delete old log entries.

## Lines 247–270

```go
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
	st.out, st.in = sn.Out, sn.In
	if sn.Txs != nil {
		st.txs = sn.Txs
	}
	st.rebuildTxIndexes()
	if _, err := st.CheckInvariants(); err != nil {
		return nil, fmt.Errorf("restored snapshot violates invariants: %w", err)
	}
	return st, nil
}
```

`Restore` is the reverse, used when a node starts from a snapshot.
- Parse JSON (`&sn` passes a pointer so `Unmarshal` can fill it in).
- Start from `New()` so maps are never nil, then copy what the snapshot has.
- Recompute `held`/`pendingIn`.
- Re-check the invariants and refuse a corrupt snapshot. `%w` wraps the original error so callers can still inspect it.

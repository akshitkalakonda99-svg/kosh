# `internal/shard/local.go`

The simplest shard: a ledger in this process, behind a lock. Tests use it so the coordinator can be tested without any network or Raft.

## Lines 1–13

```go
package shard

import (
	"sync"

	"github.com/akshitkalakonda99-svg/kosh/internal/ledger"
)

// Local is an in-process shard: a ledger State behind a mutex.
type Local struct {
	mu sync.Mutex
	st *ledger.State
}
```

`Local` pairs a ledger `State` with a `Mutex`, because `State` is not safe for concurrent use.

## Lines 14–22

```go

func NewLocal() *Local { return &Local{st: ledger.New()} }

func (l *Local) Apply(c ledger.Command) (ledger.Result, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.st.Apply(c), nil
}

```

Constructor, and `Apply`: lock, apply, unlock (via `defer`). The error is always nil: a local call cannot have an unknown outcome.

## Lines 23–34

```go
func (l *Local) Balance(a string) (int64, bool, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	b, ok := l.st.Balance(a)
	return b, ok, nil
}

func (l *Local) Report() (ledger.Report, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.st.CheckInvariants()
}
```

`Balance` and `Report` are the other two methods of the `Applier` interface, both locked the same way. Because `Local` has all three methods, it can be used wherever an `Applier` is expected.
